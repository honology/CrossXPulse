//! PulseQuery gRPC service: translates the `pulse.v1` API onto the storage
//! trait (the query contract CrossXClient consumes). Also hosts the scoped
//! PromQL executor ([`promql`]) behind the Prometheus HTTP API.

pub mod promql;

use std::sync::Arc;

use pulse_ingest::TenantContext;
use pulse_model::{Labels, SeriesType};
use pulse_proto::pulse::v1::pulse_query_server::PulseQuery;
use pulse_proto::pulse::v1::{
    Aggregation, ListSeriesRequest, ListSeriesResponse, LogQueryRequest, LogQueryResponse,
    LogRecord, RangeQueryRequest, RangeQueryResponse, Sample, SeriesFrame, SeriesInfo,
};
use pulse_storage::{Agg, RangeParams, Storage, StorageError};
use tonic::{Request, Response, Status};

/// `pulse.v1.PulseQuery` implementation over the storage engine.
pub struct PulseQueryService<S: Storage> {
    pub storage: Arc<S>,
}

#[tonic::async_trait]
impl<S: Storage> PulseQuery for PulseQueryService<S> {
    async fn range_query(
        &self,
        request: Request<RangeQueryRequest>,
    ) -> Result<Response<RangeQueryResponse>, Status> {
        let storage = request.extensions().get::<TenantContext<S>>().map_or_else(
            || Arc::clone(&self.storage),
            |tenant| Arc::clone(&tenant.storage),
        );
        let req = request.into_inner();
        if req.end_ms <= req.start_ms {
            return Err(Status::invalid_argument(
                "end_ms must be greater than start_ms",
            ));
        }
        let params = RangeParams {
            metric: req.metric,
            label_matchers: req.label_matchers.into_iter().collect(),
            start_ms: req.start_ms,
            end_ms: req.end_ms,
            step_ms: req.step_ms,
            agg: translate_agg(req.agg, req.step_ms)?,
        };

        let frames = run_blocking(move || storage.range_query(&params)).await?;
        Ok(Response::new(RangeQueryResponse {
            frames: frames
                .into_iter()
                .map(|sd| SeriesFrame {
                    metric: sd.key.metric,
                    labels: sd.key.labels.into_iter().collect(),
                    samples: sd
                        .points
                        .into_iter()
                        .map(|p| Sample {
                            ts_ms: p.ts_ms,
                            value: p.value,
                        })
                        .collect(),
                })
                .collect(),
        }))
    }

    async fn list_series(
        &self,
        request: Request<ListSeriesRequest>,
    ) -> Result<Response<ListSeriesResponse>, Status> {
        let storage = request.extensions().get::<TenantContext<S>>().map_or_else(
            || Arc::clone(&self.storage),
            |tenant| Arc::clone(&tenant.storage),
        );
        let matchers: Labels = request.into_inner().label_matchers.into_iter().collect();
        let infos = run_blocking(move || storage.list_series_info(&matchers)).await?;
        Ok(Response::new(ListSeriesResponse {
            series: infos
                .into_iter()
                .map(|(key, kind)| SeriesInfo {
                    metric: key.metric,
                    labels: key.labels.into_iter().collect(),
                    r#type: match kind {
                        SeriesType::Gauge => "gauge".to_owned(),
                        SeriesType::CumulativeSum => "cumulative".to_owned(),
                    },
                })
                .collect(),
        }))
    }

    async fn log_query(
        &self,
        request: Request<LogQueryRequest>,
    ) -> Result<Response<LogQueryResponse>, Status> {
        let storage = request.extensions().get::<TenantContext<S>>().map_or_else(
            || Arc::clone(&self.storage),
            |tenant| Arc::clone(&tenant.storage),
        );
        let request = request.into_inner();
        if request.end_ms <= request.start_ms {
            return Err(Status::invalid_argument(
                "end_ms must be greater than start_ms",
            ));
        }
        let limit = normalize_log_limit(request.limit);
        let rows = run_blocking(move || {
            storage.query_logs(
                &request.node_id,
                request.start_ms,
                request.end_ms,
                request.min_severity,
                &request.contains,
                limit,
            )
        })
        .await?;
        let records = rows
            .into_iter()
            .map(|row| {
                let attrs = serde_json::from_str(&row.attrs_json).map_err(|error| {
                    tracing::error!(%error, "stored log attributes are corrupt");
                    Status::internal("stored log attributes are corrupt")
                })?;
                Ok(LogRecord {
                    ts_ms: row.ts_ms,
                    severity: row.severity,
                    body: row.body,
                    attrs,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        Ok(Response::new(LogQueryResponse { records }))
    }
}

fn normalize_log_limit(limit: u32) -> usize {
    match limit {
        0 => 500,
        limit => limit.min(5_000) as usize,
    }
}

/// Proto `Aggregation` -> storage `Agg`, per the task contract:
/// `UNSPECIFIED` means raw and is only valid without a step.
fn translate_agg(agg: i32, step_ms: i64) -> Result<Agg, Status> {
    match Aggregation::try_from(agg) {
        Ok(Aggregation::Unspecified) if step_ms == 0 => Ok(Agg::Raw),
        Ok(Aggregation::Unspecified) => Err(Status::invalid_argument(
            "aggregation is required when step_ms > 0",
        )),
        Ok(Aggregation::Avg) => Ok(Agg::Avg),
        Ok(Aggregation::Min) => Ok(Agg::Min),
        Ok(Aggregation::Max) => Ok(Agg::Max),
        Ok(Aggregation::Sum) => Ok(Agg::Sum),
        Ok(Aggregation::Rate) => Ok(Agg::Rate),
        Err(_) => Err(Status::invalid_argument(format!(
            "unknown aggregation value {agg}"
        ))),
    }
}

/// Run a synchronous storage call off the async workers and translate errors
/// (`InvalidParams` -> invalid_argument, everything else -> internal).
async fn run_blocking<T, F>(f: F) -> Result<T, Status>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StorageError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Status::internal(format!("storage task failed: {e}")))?
        .map_err(|e| match e {
            StorageError::InvalidParams(msg) => Status::invalid_argument(msg),
            other => {
                tracing::error!(error = %other, "storage query failed");
                Status::internal(other.to_string())
            }
        })
}

#[cfg(test)]
mod tests {
    use super::normalize_log_limit;

    #[test]
    fn zero_log_limit_defaults_to_five_hundred() {
        assert_eq!(normalize_log_limit(0), 500);
    }

    #[test]
    fn log_limit_is_capped_at_five_thousand() {
        assert_eq!(normalize_log_limit(u32::MAX), 5_000);
    }
}
