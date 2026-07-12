//! Managed-home provisioning API and mandatory admin bearer auth.

use std::sync::Arc;

use pulse_ingest::QuotaConfig;
use pulse_proto::pulse::v1::pulse_admin_server::PulseAdmin;
use pulse_proto::pulse::v1::{
    CreateTenantRequest, DeleteTenantRequest, DeleteTenantResponse, ListTenantsRequest,
    ListTenantsResponse, RotateTokenRequest, SetQuotasRequest, TenantInfo as ProtoTenantInfo,
    TenantQuotas, TenantTokenResponse,
};
use tonic::service::Interceptor;
use tonic::{Request, Response, Status};

use crate::tenants::{TenantError, TenantInfo, TenantRegistry};

#[derive(Clone)]
pub struct AdminAuth {
    expected: String,
}

impl AdminAuth {
    pub fn new(token: String) -> Self {
        Self {
            expected: format!("Bearer {token}"),
        }
    }
}

impl Interceptor for AdminAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let presented = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        if presented == Some(self.expected.as_str()) {
            Ok(request)
        } else {
            Err(Status::unauthenticated(
                "missing or invalid admin bearer token",
            ))
        }
    }
}

pub struct PulseAdminService {
    pub registry: Arc<TenantRegistry>,
}

#[tonic::async_trait]
impl PulseAdmin for PulseAdminService {
    async fn create_tenant(
        &self,
        request: Request<CreateTenantRequest>,
    ) -> Result<Response<TenantTokenResponse>, Status> {
        let id = request.into_inner().id;
        let token = self.registry.create(&id).map_err(status_from_tenant)?;
        Ok(Response::new(TenantTokenResponse { id, token }))
    }

    async fn rotate_token(
        &self,
        request: Request<RotateTokenRequest>,
    ) -> Result<Response<TenantTokenResponse>, Status> {
        let id = request.into_inner().id;
        let token = self
            .registry
            .rotate_token(&id)
            .map_err(status_from_tenant)?;
        Ok(Response::new(TenantTokenResponse { id, token }))
    }

    async fn delete_tenant(
        &self,
        request: Request<DeleteTenantRequest>,
    ) -> Result<Response<DeleteTenantResponse>, Status> {
        let request = request.into_inner();
        self.registry
            .delete(&request.id, request.purge)
            .map_err(status_from_tenant)?;
        Ok(Response::new(DeleteTenantResponse {}))
    }

    async fn list_tenants(
        &self,
        _request: Request<ListTenantsRequest>,
    ) -> Result<Response<ListTenantsResponse>, Status> {
        let tenants = self
            .registry
            .list()
            .map_err(status_from_tenant)?
            .into_iter()
            .map(proto_info)
            .collect();
        Ok(Response::new(ListTenantsResponse { tenants }))
    }

    async fn set_quotas(
        &self,
        request: Request<SetQuotasRequest>,
    ) -> Result<Response<ProtoTenantInfo>, Status> {
        let request = request.into_inner();
        let quotas = request
            .quotas
            .ok_or_else(|| Status::invalid_argument("quotas are required"))?;
        let info = self
            .registry
            .set_quotas(&request.id, quota_config(quotas))
            .map_err(status_from_tenant)?;
        Ok(Response::new(proto_info(info)))
    }
}

pub fn proto_quotas(quotas: QuotaConfig) -> TenantQuotas {
    TenantQuotas {
        max_series: quotas.max_series,
        points_per_sec: quotas.points_per_sec,
        log_bytes_per_sec: quotas.log_bytes_per_sec,
    }
}

pub fn quota_config(quotas: TenantQuotas) -> QuotaConfig {
    QuotaConfig {
        max_series: quotas.max_series,
        points_per_sec: quotas.points_per_sec,
        log_bytes_per_sec: quotas.log_bytes_per_sec,
    }
}

fn proto_info(info: TenantInfo) -> ProtoTenantInfo {
    ProtoTenantInfo {
        id: info.id,
        quotas: Some(proto_quotas(info.quotas)),
    }
}

fn status_from_tenant(error: TenantError) -> Status {
    match error {
        TenantError::InvalidId(message) => Status::invalid_argument(message),
        TenantError::AlreadyExists(message) => Status::already_exists(message),
        TenantError::NotFound(message) => Status::not_found(message),
        other => {
            tracing::error!(error = %other, "tenant administration failed");
            Status::internal("tenant administration failed")
        }
    }
}
