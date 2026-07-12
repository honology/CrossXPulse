//! OTLP/gRPC metrics receiver with the scoped v1 ingest semantics: gauges +
//! monotonic cumulative sums only; anything else rejects the whole request.

pub mod map;
pub mod map_logs;
mod tenancy;

pub use map::{MapError, map_request};
pub use map_logs::{LogMapError, map_logs_request};
pub use tenancy::{IngestError, QuotaConfig, QuotaError, QuotaGate, TenantContext};

use std::sync::Arc;

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse, logs_service_server::LogsService,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    metrics_service_server::MetricsService,
};
use pulse_storage::{Storage, StorageError};
use tonic::{Request, Response, Status};

/// OTLP `MetricsService` implementation over the storage engine.
pub struct OtlpMetricsService<S: Storage> {
    pub storage: Arc<S>,
}

/// OTLP `LogsService` implementation over the storage engine.
pub struct OtlpLogsService<S: Storage> {
    pub storage: Arc<S>,
}

#[tonic::async_trait]
impl<S: Storage> MetricsService for OtlpMetricsService<S> {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let tenant = request.extensions().get::<TenantContext<S>>().cloned();
        let batch = map_request(request.get_ref()).map_err(|e| {
            tracing::warn!(error = %e, "rejecting OTLP export request");
            Status::invalid_argument(e.to_string())
        })?;
        let storage = tenant.as_ref().map_or_else(
            || Arc::clone(&self.storage),
            |tenant| Arc::clone(&tenant.storage),
        );
        // Storage is synchronous (SQLite behind a mutex); keep it off the
        // async worker threads.
        let written = tokio::task::spawn_blocking(move || match tenant {
            Some(tenant) => tenant.quota.write_metrics(storage.as_ref(), batch),
            None => storage.write(batch).map_err(Into::into),
        })
        .await
        .map_err(|e| Status::internal(format!("storage write task failed: {e}")))?;
        match written {
            Ok(()) => Ok(Response::new(ExportMetricsServiceResponse::default())),
            Err(tenancy::IngestError::Quota(error)) => {
                Err(Status::resource_exhausted(error.to_string()))
            }
            Err(tenancy::IngestError::Storage(StorageError::InvalidParams(msg))) => {
                Err(Status::invalid_argument(msg))
            }
            Err(e) => {
                tracing::error!(error = %e, "storage write failed");
                Err(Status::internal(e.to_string()))
            }
        }
    }
}

#[tonic::async_trait]
impl<S: Storage> LogsService for OtlpLogsService<S> {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let tenant = request.extensions().get::<TenantContext<S>>().cloned();
        // Map and validate the complete request before starting any writes.
        let batches = map_logs_request(request.get_ref()).map_err(|error| {
            tracing::warn!(%error, "rejecting OTLP logs export request");
            Status::invalid_argument(error.to_string())
        })?;
        let storage = tenant.as_ref().map_or_else(
            || Arc::clone(&self.storage),
            |tenant| Arc::clone(&tenant.storage),
        );
        // One storage call for the whole request: it commits or rejects
        // atomically, never partial-writes earlier nodes (spec section 8).
        let written = tokio::task::spawn_blocking(move || match tenant {
            Some(tenant) => tenant.quota.write_logs(storage.as_ref(), batches),
            None => storage.write_logs_multi(batches).map_err(Into::into),
        })
        .await
        .map_err(|error| Status::internal(format!("storage write task failed: {error}")))?;
        match written {
            Ok(()) => Ok(Response::new(ExportLogsServiceResponse::default())),
            Err(tenancy::IngestError::Quota(error)) => {
                Err(Status::resource_exhausted(error.to_string()))
            }
            Err(tenancy::IngestError::Storage(StorageError::InvalidParams(message))) => {
                Err(Status::invalid_argument(message))
            }
            Err(error) => {
                tracing::error!(%error, "log storage write failed");
                Err(Status::internal(error.to_string()))
            }
        }
    }
}
