//! OTLP/gRPC metrics receiver with the scoped v1 ingest semantics: gauges +
//! monotonic cumulative sums only; anything else rejects the whole request.

pub mod map;

pub use map::{MapError, map_request};

use std::sync::Arc;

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

#[tonic::async_trait]
impl<S: Storage> MetricsService for OtlpMetricsService<S> {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let batch = map_request(request.get_ref()).map_err(|e| {
            tracing::warn!(error = %e, "rejecting OTLP export request");
            Status::invalid_argument(e.to_string())
        })?;
        let storage = Arc::clone(&self.storage);
        // Storage is synchronous (SQLite behind a mutex); keep it off the
        // async worker threads.
        let written = tokio::task::spawn_blocking(move || storage.write(batch))
            .await
            .map_err(|e| Status::internal(format!("storage write task failed: {e}")))?;
        match written {
            Ok(()) => Ok(Response::new(ExportMetricsServiceResponse::default())),
            Err(StorageError::InvalidParams(msg)) => Err(Status::invalid_argument(msg)),
            Err(e) => {
                tracing::error!(error = %e, "storage write failed");
                Err(Status::internal(e.to_string()))
            }
        }
    }
}
