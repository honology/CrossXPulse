//! OTLP/HTTP ingest (locked decision 5): protobuf POST bodies only (415
//! otherwise), reusing pulse-ingest's request mapping verbatim — same
//! scoping, same whole-request rejections, no OTLP partial-success.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::{HeaderMap, header};
use axum::response::{IntoResponse, Response};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use prost::Message;
use pulse_ingest::{IngestError, TenantContext};
use pulse_storage::Storage;

use crate::error::ApiError;
use crate::{AppState, request_storage, run_ingest_blocking};

const PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";

pub async fn export_metrics<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    require_protobuf(&headers)?;
    let request = ExportMetricsServiceRequest::decode(body.as_ref())
        .map_err(|e| ApiError::BadData(format!("invalid OTLP metrics protobuf: {e}")))?;
    let batch = pulse_ingest::map_request(&request).map_err(|e| {
        tracing::warn!(error = %e, "rejecting OTLP/HTTP metrics export");
        ApiError::BadData(e.to_string())
    })?;
    let tenant = tenant.map(|value| value.0);
    let storage = request_storage(&state, tenant.as_ref())?;
    run_ingest_blocking(move || match tenant {
        Some(tenant) => tenant.quota.write_metrics(storage.as_ref(), batch),
        None => storage.write(batch).map_err(IngestError::from),
    })
    .await?;
    Ok(protobuf_response(
        ExportMetricsServiceResponse::default().encode_to_vec(),
    ))
}

pub async fn export_logs<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    require_protobuf(&headers)?;
    let request = ExportLogsServiceRequest::decode(body.as_ref())
        .map_err(|e| ApiError::BadData(format!("invalid OTLP logs protobuf: {e}")))?;
    let batches = pulse_ingest::map_logs_request(&request).map_err(|e| {
        tracing::warn!(error = %e, "rejecting OTLP/HTTP logs export");
        ApiError::BadData(e.to_string())
    })?;
    let tenant = tenant.map(|value| value.0);
    let storage = request_storage(&state, tenant.as_ref())?;
    // One storage call for the whole request: it commits or rejects
    // atomically, never partial-writes earlier nodes (spec section 8).
    run_ingest_blocking(move || match tenant {
        Some(tenant) => tenant.quota.write_logs(storage.as_ref(), batches),
        None => storage.write_logs_multi(batches).map_err(IngestError::from),
    })
    .await?;
    Ok(protobuf_response(
        ExportLogsServiceResponse::default().encode_to_vec(),
    ))
}

/// OTLP/HTTP and remote-write both speak `application/x-protobuf` only;
/// JSON encoding is out of scope in v1 (415, locked decision 5).
pub fn require_protobuf(headers: &HeaderMap) -> Result<(), ApiError> {
    let essence = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .unwrap_or_default();
    if essence.eq_ignore_ascii_case(PROTOBUF_CONTENT_TYPE) {
        Ok(())
    } else {
        Err(ApiError::UnsupportedMediaType(format!(
            "unsupported content type '{essence}': only {PROTOBUF_CONTENT_TYPE} is accepted"
        )))
    }
}

fn protobuf_response(payload: Vec<u8>) -> Response {
    ([(header::CONTENT_TYPE, PROTOBUF_CONTENT_TYPE)], payload).into_response()
}
