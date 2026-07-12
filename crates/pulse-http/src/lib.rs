//! HTTP surface of the collector (plan M4): OTLP/HTTP ingest (`/v1/metrics`,
//! `/v1/logs`), Prometheus remote-write ingest (`/api/v1/write`), and the
//! Prometheus HTTP API v1 subset (`/api/v1/query` family).
//!
//! All Prometheus JSON contract quirks (timestamps as float seconds, values
//! as strings, `{status,data}` envelopes) live in this crate only.

mod error;
mod otlp;
mod params;
mod prom;
mod remote_write;

pub use error::ApiError;
pub use remote_write::{REMOTE_NODE_ID_LABEL, map_write_request};

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use pulse_ingest::IngestError;
use pulse_ingest::TenantContext;
use pulse_query::promql::PromqlEngine;
use pulse_storage::{Storage, StorageError};

/// Shared state behind every HTTP route.
pub struct AppState<S: Storage> {
    storage: Option<Arc<S>>,
    /// Pre-formatted `Bearer <token>` header value when auth is configured.
    expected_auth: Option<String>,
    resolver: Option<Arc<TenantResolver<S>>>,
}

pub type TenantResolver<S> =
    dyn Fn(Option<&str>) -> Result<Option<TenantContext<S>>, String> + Send + Sync;

/// Build the collector's HTTP router. When `auth_token` is set, every route
/// requires `Authorization: Bearer <token>`.
pub fn router<S: Storage>(storage: Arc<S>, auth_token: Option<String>) -> Router {
    let state = Arc::new(AppState {
        storage: Some(storage),
        expected_auth: auth_token.map(|token| format!("Bearer {token}")),
        resolver: None,
    });
    routes(state)
}

/// Build a managed-home router. Every route resolves a tenant solely from
/// the Authorization header and receives the resolved context as an extension.
pub fn tenant_router<S: Storage>(resolver: Arc<TenantResolver<S>>) -> Router {
    let state = Arc::new(AppState {
        storage: None,
        expected_auth: None,
        resolver: Some(resolver),
    });
    routes(state)
}

fn routes<S: Storage>(state: Arc<AppState<S>>) -> Router {
    Router::new()
        .route("/v1/metrics", post(otlp::export_metrics::<S>))
        .route("/v1/logs", post(otlp::export_logs::<S>))
        .route("/api/v1/write", post(remote_write::write::<S>))
        .route(
            "/api/v1/query",
            get(prom::query::<S>).post(prom::query::<S>),
        )
        .route(
            "/api/v1/query_range",
            get(prom::query_range::<S>).post(prom::query_range::<S>),
        )
        .route(
            "/api/v1/series",
            get(prom::series::<S>).post(prom::series::<S>),
        )
        .route(
            "/api/v1/labels",
            get(prom::labels::<S>).post(prom::labels::<S>),
        )
        .route(
            "/api/v1/label/{name}/values",
            get(prom::label_values::<S>).post(prom::label_values::<S>),
        )
        .route("/api/v1/metadata", get(prom::metadata).post(prom::metadata))
        .route("/api/v1/status/buildinfo", get(prom::buildinfo))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            bearer_auth::<S>,
        ))
        .with_state(state)
}

/// Bearer auth across the whole HTTP surface (locked decision 1: the same
/// token guards all routes when configured).
async fn bearer_auth<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    mut request: axum::extract::Request,
    next: Next,
) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    if let Some(resolver) = &state.resolver {
        match resolver(presented) {
            Ok(Some(tenant)) => {
                request.extensions_mut().insert(tenant);
            }
            Ok(None) => return ApiError::Unauthorized.into_response(),
            Err(error) => {
                tracing::error!(%error, "HTTP tenant resolution failed");
                return ApiError::Internal("tenant resolution failed".into()).into_response();
            }
        }
    } else if let Some(expected) = &state.expected_auth
        && presented != Some(expected.as_str())
    {
        return ApiError::Unauthorized.into_response();
    }
    next.run(request).await
}

fn request_storage<S: Storage>(
    state: &AppState<S>,
    tenant: Option<&TenantContext<S>>,
) -> Result<Arc<S>, ApiError> {
    tenant
        .map(|tenant| Arc::clone(&tenant.storage))
        .or_else(|| state.storage.as_ref().map(Arc::clone))
        .ok_or_else(|| ApiError::Internal("resolved tenant context is missing".into()))
}

fn request_engine<S: Storage>(
    state: &AppState<S>,
    tenant: Option<&TenantContext<S>>,
) -> Result<PromqlEngine<S>, ApiError> {
    Ok(PromqlEngine::new(request_storage(state, tenant)?))
}

/// Run a synchronous storage call off the async workers and translate
/// errors (`InvalidParams` -> 400 bad_data, everything else -> 500).
async fn run_blocking<T, F>(f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StorageError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::Internal(format!("storage task failed: {e}")))?
        .map_err(|e| match e {
            StorageError::InvalidParams(message) => ApiError::BadData(message),
            other => {
                tracing::error!(error = %other, "storage operation failed");
                ApiError::Internal(other.to_string())
            }
        })
}

async fn run_ingest_blocking(
    job: impl FnOnce() -> Result<(), IngestError> + Send + 'static,
) -> Result<(), ApiError> {
    tokio::task::spawn_blocking(job)
        .await
        .map_err(|error| ApiError::Internal(format!("storage task failed: {error}")))?
        .map_err(|error| match error {
            IngestError::Quota(error) => ApiError::Quota(error.to_string()),
            IngestError::Storage(StorageError::InvalidParams(message)) => {
                ApiError::BadData(message)
            }
            IngestError::Storage(other) => {
                tracing::error!(error = %other, "storage operation failed");
                ApiError::Internal(other.to_string())
            }
        })
}
