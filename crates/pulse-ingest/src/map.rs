//! Pure OTLP -> model mapping with the scoped v1 semantics (spec section 4):
//! gauges + monotonic cumulative sums only; anything else rejects the whole
//! request so we never partial-write (spec section 8).

use std::collections::HashMap;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Metric, NumberDataPoint, metric::Data, number_data_point,
};
use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};

/// The mandatory join key between provisioned agents and canvas nodes
/// (spec section 6).
pub const NODE_ID_LABEL: &str = "crossx.node.id";

/// Errors mapping an OTLP export request into model series. Every variant
/// maps to gRPC `INVALID_ARGUMENT` at the service layer.
#[derive(Debug, thiserror::Error)]
pub enum MapError {
    #[error("unsupported metric '{metric}': {reason}")]
    Unsupported { metric: String, reason: String },
    #[error("metric '{metric}': missing required label 'crossx.node.id'")]
    MissingNodeId { metric: String },
    #[error("metric '{metric}': unsupported attribute value kind for key '{key}'")]
    BadAttribute { metric: String, key: String },
}

/// Map a whole OTLP export request into model series points, or reject it.
pub fn map_request(req: &ExportMetricsServiceRequest) -> Result<Vec<SeriesPoints>, MapError> {
    let mut out: Vec<SeriesPoints> = Vec::new();
    // Keeps insertion order stable while merging data points that share a
    // label set into one SeriesPoints.
    let mut index: HashMap<u64, usize> = HashMap::new();

    for rm in &req.resource_metrics {
        let resource_attrs = rm
            .resource
            .as_ref()
            .map(|r| r.attributes.as_slice())
            .unwrap_or(&[]);
        let resource_labels = attrs_to_labels(resource_attrs, "<resource>")?;
        for sm in &rm.scope_metrics {
            for metric in &sm.metrics {
                let (kind, data_points) = classify_metric(metric)?;
                for dp in data_points {
                    let mut labels = resource_labels.clone();
                    // Point attributes come second: insertion overwrites, so
                    // the point wins on key clashes (contract).
                    labels.append(&mut attrs_to_labels(&dp.attributes, &metric.name)?);
                    if !labels.contains_key(NODE_ID_LABEL) {
                        return Err(MapError::MissingNodeId {
                            metric: metric.name.clone(),
                        });
                    }
                    let point = Point {
                        ts_ms: (dp.time_unix_nano / 1_000_000) as i64,
                        value: point_value(dp, &metric.name)?,
                    };
                    let key = SeriesKey {
                        metric: metric.name.clone(),
                        labels,
                    };
                    match index.get(&key.id()) {
                        Some(&i) => {
                            // The same series identity arriving under two
                            // kinds would silently store one kind's points
                            // as the other; reject the whole request instead
                            // (spec section 8: never partial-write).
                            if out[i].r#type != kind {
                                return Err(MapError::Unsupported {
                                    metric: metric.name.clone(),
                                    reason:
                                        "series appears with conflicting data types in one request"
                                            .to_owned(),
                                });
                            }
                            out[i].points.push(point);
                        }
                        None => {
                            index.insert(key.id(), out.len());
                            out.push(SeriesPoints {
                                key,
                                r#type: kind,
                                points: vec![point],
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(out)
}

fn classify_metric(metric: &Metric) -> Result<(SeriesType, &[NumberDataPoint]), MapError> {
    let unsupported = |reason: &str| MapError::Unsupported {
        metric: metric.name.clone(),
        reason: reason.to_owned(),
    };
    match &metric.data {
        Some(Data::Gauge(g)) => Ok((SeriesType::Gauge, &g.data_points)),
        Some(Data::Sum(s)) => {
            if !s.is_monotonic {
                return Err(unsupported("non-monotonic sums are out of ingest scope"));
            }
            if s.aggregation_temporality != AggregationTemporality::Cumulative as i32 {
                return Err(unsupported(
                    "only cumulative aggregation temporality is accepted",
                ));
            }
            Ok((SeriesType::CumulativeSum, &s.data_points))
        }
        Some(Data::Histogram(_)) => Err(unsupported("histograms are out of ingest scope")),
        Some(Data::ExponentialHistogram(_)) => Err(unsupported(
            "exponential histograms are out of ingest scope",
        )),
        Some(Data::Summary(_)) => Err(unsupported("summaries are out of ingest scope")),
        None => Err(unsupported("metric carries no data")),
    }
}

fn point_value(dp: &NumberDataPoint, metric: &str) -> Result<f64, MapError> {
    match dp.value {
        Some(number_data_point::Value::AsDouble(d)) => Ok(d),
        Some(number_data_point::Value::AsInt(i)) => Ok(i as f64),
        None => Err(MapError::Unsupported {
            metric: metric.to_owned(),
            reason: "data point carries no value".to_owned(),
        }),
    }
}

fn attrs_to_labels(attrs: &[KeyValue], metric: &str) -> Result<Labels, MapError> {
    let mut labels = Labels::new();
    for kv in attrs {
        let value = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(any_value::Value::StringValue(s)) => s.clone(),
            Some(any_value::Value::IntValue(i)) => i.to_string(),
            Some(any_value::Value::DoubleValue(d)) => d.to_string(),
            Some(any_value::Value::BoolValue(b)) => b.to_string(),
            // Arrays, kvlists, bytes, or empty values: reject the request.
            _ => {
                return Err(MapError::BadAttribute {
                    metric: metric.to_owned(),
                    key: kv.key.clone(),
                });
            }
        };
        labels.insert(kv.key.clone(), value);
    }
    Ok(labels)
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint,
        ResourceMetrics, ScopeMetrics, Sum, metric::Data, number_data_point,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use pulse_model::SeriesType;

    fn kv(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        }
    }

    fn str_val(s: &str) -> any_value::Value {
        any_value::Value::StringValue(s.into())
    }

    fn request_with(resource_attrs: Vec<KeyValue>, metric: Metric) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: resource_attrs,
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![metric],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    fn number_point(
        attrs: Vec<KeyValue>,
        time_unix_nano: u64,
        value: number_data_point::Value,
    ) -> NumberDataPoint {
        NumberDataPoint {
            attributes: attrs,
            time_unix_nano,
            value: Some(value),
            ..Default::default()
        }
    }

    fn gauge_metric(name: &str, points: Vec<NumberDataPoint>) -> Metric {
        Metric {
            name: name.into(),
            data: Some(Data::Gauge(Gauge {
                data_points: points,
            })),
            ..Default::default()
        }
    }

    fn sum_metric(
        name: &str,
        is_monotonic: bool,
        temporality: AggregationTemporality,
        points: Vec<NumberDataPoint>,
    ) -> Metric {
        Metric {
            name: name.into(),
            data: Some(Data::Sum(Sum {
                data_points: points,
                aggregation_temporality: temporality as i32,
                is_monotonic,
            })),
            ..Default::default()
        }
    }

    #[test]
    fn gauge_maps_with_resource_and_point_labels_merged_point_wins() {
        let req = request_with(
            vec![
                kv("crossx.node.id", str_val("n1")),
                kv("shared", str_val("from-resource")),
            ],
            gauge_metric(
                "system.cpu.utilization",
                vec![number_point(
                    vec![kv("shared", str_val("from-point"))],
                    2_000_000_000,
                    number_data_point::Value::AsDouble(0.5),
                )],
            ),
        );

        let series = map_request(&req).unwrap();
        assert_eq!(series.len(), 1);
        let sp = &series[0];
        assert_eq!(sp.key.metric, "system.cpu.utilization");
        assert_eq!(sp.r#type, SeriesType::Gauge);
        assert_eq!(
            sp.key.labels.get("crossx.node.id").map(String::as_str),
            Some("n1")
        );
        assert_eq!(
            sp.key.labels.get("shared").map(String::as_str),
            Some("from-point"),
            "point attribute must win on key clash"
        );
        assert_eq!(sp.points.len(), 1);
        assert_eq!(sp.points[0].ts_ms, 2_000, "nanos must convert to millis");
        assert_eq!(sp.points[0].value, 0.5);
    }

    #[test]
    fn cumulative_monotonic_sum_maps_to_cumulative_series() {
        let req = request_with(
            vec![kv("crossx.node.id", str_val("n1"))],
            sum_metric(
                "system.network.io",
                true,
                AggregationTemporality::Cumulative,
                vec![number_point(
                    vec![kv("direction", str_val("transmit"))],
                    5_000_000_000,
                    number_data_point::Value::AsDouble(1024.0),
                )],
            ),
        );

        let series = map_request(&req).unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].r#type, SeriesType::CumulativeSum);
        assert_eq!(
            series[0].key.labels.get("direction").map(String::as_str),
            Some("transmit")
        );
    }

    #[test]
    fn delta_sum_rejects_whole_request() {
        let req = request_with(
            vec![kv("crossx.node.id", str_val("n1"))],
            sum_metric(
                "system.network.io",
                true,
                AggregationTemporality::Delta,
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsDouble(1.0),
                )],
            ),
        );

        let err = map_request(&req).unwrap_err();
        assert!(
            matches!(err, MapError::Unsupported { ref metric, .. } if metric == "system.network.io")
        );
    }

    #[test]
    fn histogram_rejects_whole_request() {
        let req = request_with(
            vec![kv("crossx.node.id", str_val("n1"))],
            Metric {
                name: "http.latency".into(),
                data: Some(Data::Histogram(Histogram {
                    data_points: vec![HistogramDataPoint::default()],
                    aggregation_temporality: AggregationTemporality::Cumulative as i32,
                })),
                ..Default::default()
            },
        );

        let err = map_request(&req).unwrap_err();
        assert!(
            matches!(err, MapError::Unsupported { ref metric, .. } if metric == "http.latency")
        );
    }

    #[test]
    fn conflicting_kinds_for_same_series_reject_whole_request() {
        // One request carrying the same metric name + labels as both a gauge
        // and a cumulative sum must be rejected, not merged under the first
        // kind (spec section 4 scoped semantics / section 8 never-partial-write).
        let mut req = request_with(
            vec![kv("crossx.node.id", str_val("n1"))],
            gauge_metric(
                "custom.metric",
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsDouble(1.0),
                )],
            ),
        );
        req.resource_metrics[0].scope_metrics[0]
            .metrics
            .push(sum_metric(
                "custom.metric",
                true,
                AggregationTemporality::Cumulative,
                vec![number_point(
                    vec![],
                    2_000_000_000,
                    number_data_point::Value::AsDouble(100.0),
                )],
            ));

        let err = map_request(&req).unwrap_err();
        assert!(
            matches!(err, MapError::Unsupported { ref metric, .. } if metric == "custom.metric"),
            "expected kind-conflict rejection, got {err:?}"
        );
    }

    #[test]
    fn missing_node_id_label_rejects_request() {
        let req = request_with(
            vec![kv("host.name", str_val("box"))],
            gauge_metric(
                "system.cpu.utilization",
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsDouble(0.1),
                )],
            ),
        );

        let err = map_request(&req).unwrap_err();
        assert!(matches!(err, MapError::MissingNodeId { .. }));
    }

    #[test]
    fn int_data_point_value_converts_to_f64() {
        let req = request_with(
            vec![kv("crossx.node.id", str_val("n1"))],
            gauge_metric(
                "system.memory.usage",
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsInt(4096),
                )],
            ),
        );

        let series = map_request(&req).unwrap();
        assert_eq!(series[0].points[0].value, 4096.0);
    }

    #[test]
    fn non_scalar_attribute_value_rejects_request() {
        let req = request_with(
            vec![
                kv("crossx.node.id", str_val("n1")),
                kv("bad", any_value::Value::ArrayValue(Default::default())),
            ],
            gauge_metric(
                "system.cpu.utilization",
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsDouble(0.1),
                )],
            ),
        );

        let err = map_request(&req).unwrap_err();
        assert!(matches!(err, MapError::BadAttribute { ref key, .. } if key == "bad"));
    }

    #[test]
    fn int_and_bool_attributes_are_stringified() {
        let req = request_with(
            vec![
                kv("crossx.node.id", str_val("n1")),
                kv("cpu", any_value::Value::IntValue(3)),
                kv("hyperthreaded", any_value::Value::BoolValue(true)),
            ],
            gauge_metric(
                "system.cpu.utilization",
                vec![number_point(
                    vec![],
                    1_000_000_000,
                    number_data_point::Value::AsDouble(0.1),
                )],
            ),
        );

        let series = map_request(&req).unwrap();
        assert_eq!(
            series[0].key.labels.get("cpu").map(String::as_str),
            Some("3")
        );
        assert_eq!(
            series[0]
                .key
                .labels
                .get("hyperthreaded")
                .map(String::as_str),
            Some("true")
        );
    }
}
