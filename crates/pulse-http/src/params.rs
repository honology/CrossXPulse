//! Query/form parameter extraction. Prometheus endpoints accept both GET
//! (URL query) and POST (`application/x-www-form-urlencoded` body, merged
//! with any URL parameters), including repeated keys like `match[]`.

use axum::body::Bytes;
use axum::extract::{FromRequest, Request};
use axum::http::{Method, header};

use crate::error::ApiError;

/// Flat multimap of request parameters from the URL query string plus, for
/// form POSTs, the request body.
pub struct Params(Vec<(String, String)>);

impl Params {
    /// First value for `key`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// First value for `key`, or a `bad_data` error naming the parameter.
    pub fn require(&self, key: &str) -> Result<&str, ApiError> {
        self.get(key)
            .ok_or_else(|| ApiError::BadData(format!("missing required parameter '{key}'")))
    }

    /// All values for `key`, in request order.
    pub fn all<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a str> {
        self.0
            .iter()
            .filter(move |(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

impl<St: Send + Sync> FromRequest<St> for Params {
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &St) -> Result<Self, Self::Rejection> {
        let mut pairs = match req.uri().query() {
            Some(query) => parse_pairs(query)?,
            None => Vec::new(),
        };
        if req.method() == Method::POST && has_form_content_type(&req) {
            let body = Bytes::from_request(req, state)
                .await
                .map_err(|e| ApiError::BadData(format!("failed to read request body: {e}")))?;
            let text = std::str::from_utf8(&body)
                .map_err(|_| ApiError::BadData("form body is not valid UTF-8".into()))?;
            pairs.extend(parse_pairs(text)?);
        }
        Ok(Self(pairs))
    }
}

fn has_form_content_type(req: &Request) -> bool {
    req.headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|essence| {
            essence
                .trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
}

fn parse_pairs(input: &str) -> Result<Vec<(String, String)>, ApiError> {
    serde_urlencoded::from_str::<Vec<(String, String)>>(input)
        .map_err(|e| ApiError::BadData(format!("invalid parameter encoding: {e}")))
}
