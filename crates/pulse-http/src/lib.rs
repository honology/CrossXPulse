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
use pulse_query::promql::PromqlEngine;
use pulse_storage::{Storage, StorageError};

/// Shared state behind every HTTP route.
pub struct AppState<S: Storage> {
    storage: Arc<S>,
    engine: PromqlEngine<S>,
    /// Pre-formatted `Bearer <token>` header value when auth is configured.
    expected_auth: Option<String>,
}

/// Build the collector's HTTP router. When `auth_token` is set, every route
/// requires `Authorization: Bearer <token>`.
pub fn router<S: Storage>(storage: Arc<S>, auth_token: Option<String>) -> Router {
    let state = Arc::new(AppState {
        engine: PromqlEngine::new(Arc::clone(&storage)),
        storage,
        expected_auth: auth_token.map(|token| format!("Bearer {token}")),
    });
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
    request: axum::extract::Request,
    next: Next,
) -> Response {
    if let Some(expected) = &state.expected_auth {
        let presented = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok());
        if presented != Some(expected.as_str()) {
            return ApiError::Unauthorized.into_response();
        }
    }
    next.run(request).await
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
