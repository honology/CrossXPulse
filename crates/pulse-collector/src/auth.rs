//! Optional bearer-token auth interceptor, applied to BOTH the OTLP ingest
//! server and the query server when `auth_token` is configured.

use tonic::service::Interceptor;
use tonic::{Request, Status};

use std::sync::Arc;

use crate::tenants::TenantRegistry;

/// Interceptor that requires `authorization: Bearer <token>` metadata when a
/// token is configured, and passes everything through when it is not.
#[derive(Debug, Clone)]
pub struct BearerAuth {
    expected: Option<String>,
}

impl BearerAuth {
    pub fn new(token: Option<String>) -> Self {
        Self {
            expected: token.map(|t| format!("Bearer {t}")),
        }
    }
}

impl Interceptor for BearerAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let Some(expected) = &self.expected else {
            return Ok(request);
        };
        let presented = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        match presented {
            Some(header) if header == expected => Ok(request),
            _ => Err(Status::unauthenticated(
                "missing or invalid bearer token in authorization metadata",
            )),
        }
    }
}

/// Managed-home auth: resolve the bearer token to a server-owned tenant
/// context and attach it to the request. Request payloads are never consulted.
#[derive(Clone)]
pub struct TenantAuth {
    registry: Arc<TenantRegistry>,
}

impl TenantAuth {
    pub fn new(registry: Arc<TenantRegistry>) -> Self {
        Self { registry }
    }
}

impl Interceptor for TenantAuth {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        let tenant = self
            .registry
            .resolve_bearer(authorization)
            .map_err(|error| {
                tracing::error!(%error, "tenant resolution failed");
                Status::internal("tenant resolution failed")
            })?
            .ok_or_else(|| Status::unauthenticated("missing or invalid tenant bearer token"))?;
        request.extensions_mut().insert(tenant);
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(auth: &mut BearerAuth, header: Option<&str>) -> Result<Request<()>, Status> {
        let mut request = Request::new(());
        if let Some(value) = header {
            request
                .metadata_mut()
                .insert("authorization", value.parse().unwrap());
        }
        auth.call(request)
    }

    #[test]
    fn missing_header_is_unauthenticated_when_token_configured() {
        let mut auth = BearerAuth::new(Some("secret".into()));
        let err = call(&mut auth, None).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn wrong_token_is_unauthenticated() {
        let mut auth = BearerAuth::new(Some("secret".into()));
        let err = call(&mut auth, Some("Bearer wrong")).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn correct_bearer_token_passes() {
        let mut auth = BearerAuth::new(Some("secret".into()));
        assert!(call(&mut auth, Some("Bearer secret")).is_ok());
    }

    #[test]
    fn no_configured_token_allows_all_requests() {
        let mut auth = BearerAuth::new(None);
        assert!(call(&mut auth, None).is_ok());
    }
}
