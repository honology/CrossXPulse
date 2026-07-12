//! Prometheus-style error envelope: `{"status":"error","errorType":...,
//! "error":...}` with the HTTP codes locked in the M4 plan (400 bad_data,
//! 422 unsupported, 415 wrong content type).

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use pulse_query::promql::PromqlError;
use pulse_storage::StorageError;
use serde_json::json;

/// API-level errors; every variant renders the Prometheus error envelope.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("{0}")]
    BadData(String),
    #[error("{0}")]
    Unsupported(String),
    #[error("missing or invalid bearer token in authorization header")]
    Unauthorized,
    #[error("{0}")]
    Quota(String),
    #[error("{0}")]
    UnsupportedMediaType(String),
    #[error("{0}")]
    Internal(String),
}

impl From<PromqlError> for ApiError {
    fn from(error: PromqlError) -> Self {
        match error {
            // Display already carries the "unsupported expression:" prefix.
            PromqlError::Unsupported(_) => Self::Unsupported(error.to_string()),
            PromqlError::Parse(message) => Self::BadData(message),
            PromqlError::Storage(StorageError::InvalidParams(message)) => Self::BadData(message),
            PromqlError::Storage(other) => {
                tracing::error!(error = %other, "storage failure during PromQL evaluation");
                Self::Internal(other.to_string())
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, error_type) = match &self {
            Self::BadData(_) => (StatusCode::BAD_REQUEST, "bad_data"),
            Self::Unsupported(_) => (StatusCode::UNPROCESSABLE_ENTITY, "unsupported"),
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
            Self::Quota(_) => (StatusCode::TOO_MANY_REQUESTS, "quota_exceeded"),
            Self::UnsupportedMediaType(_) => {
                (StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type")
            }
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        let body = json!({
            "status": "error",
            "errorType": error_type,
            "error": self.to_string(),
        });
        (status, Json(body)).into_response()
    }
}
