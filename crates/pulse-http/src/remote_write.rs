//! Prometheus remote-write 1.0 receiver (locked decision 4): snappy
//! block-compressed protobuf `prometheus.WriteRequest` on `/api/v1/write`.
//!
//! Label mapping: `__name__` becomes the metric name; `crossx_node_id`
//! (Prometheus label charset has no dots) is REQUIRED and maps to the
//! internal `crossx.node.id`; every other label passes through unchanged.
//! Kind heuristic (remote-write 1.0 carries no type): names ending in
//! `_total`, `_sum`, or `_count` are cumulative sums, everything else is a
//! gauge. Any rejection drops the whole request — never a partial write.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::{HeaderMap, StatusCode};
use prost::Message;
use pulse_ingest::{IngestError, TenantContext};
use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_proto::prometheus::WriteRequest;
use pulse_storage::Storage;

use crate::error::ApiError;
use crate::otlp::require_protobuf;
use crate::{AppState, request_storage, run_ingest_blocking};

/// The remote-write spelling of the mandatory node join key.
pub const REMOTE_NODE_ID_LABEL: &str = "crossx_node_id";

/// Internal spelling (dots), shared with the OTLP path.
const NODE_ID_LABEL: &str = "crossx.node.id";

const NAME_LABEL: &str = "__name__";

pub async fn write<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    require_protobuf(&headers)?;
    let raw = snap::raw::Decoder::new()
        .decompress_vec(&body)
        .map_err(|e| ApiError::BadData(format!("snappy decompression failed: {e}")))?;
    let request = WriteRequest::decode(raw.as_slice())
        .map_err(|e| ApiError::BadData(format!("invalid remote-write protobuf: {e}")))?;
    let batch = map_write_request(&request)?;
    let tenant = tenant.map(|value| value.0);
    let storage = request_storage(&state, tenant.as_ref())?;
    // A kind conflict against an already-registered series surfaces as
    // InvalidParams -> 400, and the storage write validates every series
    // before buffering anything (never partial-write).
    run_ingest_blocking(move || match tenant {
        Some(tenant) => tenant.quota.write_metrics(storage.as_ref(), batch),
        None => storage.write(batch).map_err(IngestError::from),
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Map a whole remote-write request into model series, or reject it.
pub fn map_write_request(request: &WriteRequest) -> Result<Vec<SeriesPoints>, ApiError> {
    let mut out: Vec<SeriesPoints> = Vec::new();
    // Merges duplicate series identities while keeping insertion order.
    let mut index: HashMap<u64, usize> = HashMap::new();

    for timeseries in &request.timeseries {
        let mut metric: Option<&str> = None;
        let mut labels = Labels::new();
        for label in &timeseries.labels {
            match label.name.as_str() {
                NAME_LABEL => metric = Some(&label.value),
                REMOTE_NODE_ID_LABEL => {
                    labels.insert(NODE_ID_LABEL.to_owned(), label.value.clone());
                }
                _ => {
                    labels.insert(label.name.clone(), label.value.clone());
                }
            }
        }
        let metric = metric
            .filter(|name| !name.is_empty())
            .ok_or_else(|| ApiError::BadData("time series is missing the __name__ label".into()))?;
        if !labels.contains_key(NODE_ID_LABEL) {
            return Err(ApiError::BadData(format!(
                "time series '{metric}' is missing the required '{REMOTE_NODE_ID_LABEL}' label"
            )));
        }

        let key = SeriesKey {
            metric: metric.to_owned(),
            labels,
        };
        let points: Vec<Point> = timeseries
            .samples
            .iter()
            .map(|sample| Point {
                ts_ms: sample.timestamp,
                value: sample.value,
            })
            .collect();
        match index.get(&key.id()) {
            Some(&i) => out[i].points.extend(points),
            None => {
                index.insert(key.id(), out.len());
                out.push(SeriesPoints {
                    r#type: kind_for_metric(metric),
                    key,
                    points,
                });
            }
        }
    }
    Ok(out)
}

/// Remote-write 1.0 carries no metric type; Prometheus counter naming
/// conventions decide (documented in the README).
fn kind_for_metric(name: &str) -> SeriesType {
    if name.ends_with("_total") || name.ends_with("_sum") || name.ends_with("_count") {
        SeriesType::CumulativeSum
    } else {
        SeriesType::Gauge
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulse_proto::prometheus::{Label, Sample, TimeSeries};

    fn label(name: &str, value: &str) -> Label {
        Label {
            name: name.into(),
            value: value.into(),
        }
    }

    fn series(labels: Vec<Label>) -> TimeSeries {
        TimeSeries {
            labels,
            samples: vec![Sample {
                value: 1.0,
                timestamp: 1_000,
            }],
        }
    }

    #[test]
    fn crossx_node_id_label_maps_to_internal_dotted_name() {
        let request = WriteRequest {
            timeseries: vec![series(vec![
                label("__name__", "node_load1"),
                label("crossx_node_id", "n1"),
                label("job", "node"),
            ])],
        };
        let batch = map_write_request(&request).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].key.metric, "node_load1");
        assert_eq!(batch[0].r#type, SeriesType::Gauge);
        assert_eq!(
            batch[0]
                .key
                .labels
                .get("crossx.node.id")
                .map(String::as_str),
            Some("n1")
        );
        assert!(!batch[0].key.labels.contains_key("crossx_node_id"));
        assert_eq!(
            batch[0].key.labels.get("job").map(String::as_str),
            Some("node")
        );
    }

    #[test]
    fn counter_suffixes_map_to_cumulative_sum() {
        for name in [
            "http_requests_total",
            "latency_seconds_sum",
            "latency_seconds_count",
        ] {
            let request = WriteRequest {
                timeseries: vec![series(vec![
                    label("__name__", name),
                    label("crossx_node_id", "n1"),
                ])],
            };
            let batch = map_write_request(&request).unwrap();
            assert_eq!(batch[0].r#type, SeriesType::CumulativeSum, "{name}");
        }
    }

    #[test]
    fn missing_node_id_rejects_the_whole_request() {
        let request = WriteRequest {
            timeseries: vec![
                series(vec![
                    label("__name__", "ok_metric"),
                    label("crossx_node_id", "n1"),
                ]),
                series(vec![label("__name__", "bad_metric")]),
            ],
        };
        let err = map_write_request(&request).unwrap_err();
        assert!(matches!(err, ApiError::BadData(ref m) if m.contains("crossx_node_id")));
    }

    #[test]
    fn missing_metric_name_rejects_the_whole_request() {
        let request = WriteRequest {
            timeseries: vec![series(vec![label("crossx_node_id", "n1")])],
        };
        let err = map_write_request(&request).unwrap_err();
        assert!(matches!(err, ApiError::BadData(ref m) if m.contains("__name__")));
    }
}
