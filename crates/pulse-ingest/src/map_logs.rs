//! Pure OTLP logs mapping. The whole request is validated before the service
//! writes any rows, preserving the ingest path's never-partial-write rule for
//! invalid input.

use std::collections::{BTreeMap, HashMap};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use pulse_storage::LogRow;

use crate::map::NODE_ID_LABEL;

/// Errors mapping an OTLP logs request. Every variant maps to gRPC
/// `INVALID_ARGUMENT` at the service layer.
#[derive(Debug, thiserror::Error)]
pub enum LogMapError {
    #[error("resource logs are missing required attribute 'crossx.node.id'")]
    MissingNodeId,
    #[error("resource attribute 'crossx.node.id' must not be empty")]
    EmptyNodeId,
    #[error("log record carries neither time_unix_nano nor observed_time_unix_nano")]
    MissingTimestamp,
    #[error("unsupported attribute value kind for key '{key}'")]
    BadAttribute { key: String },
    #[error("unsupported log body value kind")]
    BadBody,
    #[error("failed to encode log attributes: {0}")]
    Json(#[from] serde_json::Error),
}

/// Map a complete OTLP logs export into per-node storage batches.
pub fn map_logs_request(
    request: &ExportLogsServiceRequest,
) -> Result<Vec<(String, Vec<LogRow>)>, LogMapError> {
    let mut batches = Vec::<(String, Vec<LogRow>)>::new();
    let mut node_indexes = HashMap::<String, usize>::new();

    for resource_logs in &request.resource_logs {
        let resource_attrs = resource_logs
            .resource
            .as_ref()
            .map(|resource| resource.attributes.as_slice())
            .unwrap_or_default();
        let resource_values = attrs_to_strings(resource_attrs)?;
        let node_id = resource_values
            .get(NODE_ID_LABEL)
            .cloned()
            .ok_or(LogMapError::MissingNodeId)?;
        if node_id.is_empty() {
            // Storage rejects "" as a node id; catching it here keeps the
            // never-partial-write promise cheap to uphold downstream.
            return Err(LogMapError::EmptyNodeId);
        }
        let batch_index = match node_indexes.get(&node_id) {
            Some(index) => *index,
            None => {
                let index = batches.len();
                node_indexes.insert(node_id.clone(), index);
                batches.push((node_id, Vec::new()));
                index
            }
        };

        for scope_logs in &resource_logs.scope_logs {
            for record in &scope_logs.log_records {
                let mut attrs = resource_values.clone();
                attrs.extend(attrs_to_strings(&record.attributes)?);
                // OTLP: time_unix_nano == 0 means "unknown"; fall back to
                // the observed time, and reject records with neither — a
                // ts of 0 would be unqueryable and purged on the next
                // retention pass despite being acked.
                let time_unix_nano = match record.time_unix_nano {
                    0 => match record.observed_time_unix_nano {
                        0 => return Err(LogMapError::MissingTimestamp),
                        observed => observed,
                    },
                    time => time,
                };
                batches[batch_index].1.push(LogRow {
                    ts_ms: (time_unix_nano / 1_000_000) as i64,
                    severity: record.severity_number,
                    body: record
                        .body
                        .as_ref()
                        .map(|value| scalar_to_string(value).ok_or(LogMapError::BadBody))
                        .transpose()?
                        .unwrap_or_default(),
                    attrs_json: serde_json::to_string(&attrs)?,
                });
            }
        }
    }
    Ok(batches)
}

fn attrs_to_strings(attrs: &[KeyValue]) -> Result<BTreeMap<String, String>, LogMapError> {
    attrs
        .iter()
        .map(|attribute| {
            let value = attribute
                .value
                .as_ref()
                .and_then(scalar_to_string)
                .ok_or_else(|| LogMapError::BadAttribute {
                    key: attribute.key.clone(),
                })?;
            Ok((attribute.key.clone(), value))
        })
        .collect()
}

fn scalar_to_string(value: &AnyValue) -> Option<String> {
    match value.value.as_ref() {
        Some(any_value::Value::StringValue(value)) => Some(value.clone()),
        Some(any_value::Value::IntValue(value)) => Some(value.to_string()),
        Some(any_value::Value::DoubleValue(value)) => Some(value.to_string()),
        Some(any_value::Value::BoolValue(value)) => Some(value.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    fn value(value: any_value::Value) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    fn attr(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(self::value(value)),
            ..Default::default()
        }
    }

    fn request(resource_attrs: Vec<KeyValue>, record: LogRecord) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: resource_attrs,
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![record],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn maps_scalar_body_and_merged_attributes() {
        let mapped = map_logs_request(&request(
            vec![
                attr(NODE_ID_LABEL, any_value::Value::StringValue("n1".into())),
                attr("host.name", any_value::Value::StringValue("box".into())),
            ],
            LogRecord {
                time_unix_nano: 2_500_000_000,
                severity_number: 13,
                body: Some(value(any_value::Value::IntValue(42))),
                attributes: vec![attr("attempt", any_value::Value::IntValue(3))],
                ..Default::default()
            },
        ))
        .unwrap();

        assert_eq!(mapped[0].0, "n1");
        assert_eq!(mapped[0].1[0].ts_ms, 2_500);
        assert_eq!(mapped[0].1[0].severity, 13);
        assert_eq!(mapped[0].1[0].body, "42");
        assert_eq!(
            mapped[0].1[0].attrs_json,
            r#"{"attempt":"3","crossx.node.id":"n1","host.name":"box"}"#
        );
    }

    #[test]
    fn missing_resource_node_id_rejects_complete_request() {
        let error = map_logs_request(&request(
            vec![attr(
                "host.name",
                any_value::Value::StringValue("box".into()),
            )],
            LogRecord::default(),
        ))
        .unwrap_err();

        assert!(matches!(error, LogMapError::MissingNodeId));
    }

    // A misprovisioned agent can expand its node id env var to "": such a
    // batch must reject at mapping time, before any node's rows are written,
    // instead of failing inside storage after earlier nodes committed.
    #[test]
    fn empty_resource_node_id_rejects_complete_request() {
        let error = map_logs_request(&request(
            vec![attr(
                NODE_ID_LABEL,
                any_value::Value::StringValue("".into()),
            )],
            LogRecord {
                time_unix_nano: 2_500_000_000,
                ..Default::default()
            },
        ))
        .unwrap_err();

        assert!(matches!(error, LogMapError::EmptyNodeId));
    }

    // OTLP defines time_unix_nano == 0 as "unknown"; sources like a filelog
    // receiver without a timestamp parser then carry the observed time.
    #[test]
    fn zero_record_time_falls_back_to_observed_time() {
        let mapped = map_logs_request(&request(
            vec![attr(
                NODE_ID_LABEL,
                any_value::Value::StringValue("n1".into()),
            )],
            LogRecord {
                time_unix_nano: 0,
                observed_time_unix_nano: 3_000_000_000,
                ..Default::default()
            },
        ))
        .unwrap();

        assert_eq!(mapped[0].1[0].ts_ms, 3_000);
    }

    // With both timestamps unknown the row would be stored at ts 0: never
    // matched by realistic query windows and purged by the next retention
    // pass — reject instead of mis-storing acknowledged data.
    #[test]
    fn record_without_any_timestamp_rejects_complete_request() {
        let error = map_logs_request(&request(
            vec![attr(
                NODE_ID_LABEL,
                any_value::Value::StringValue("n1".into()),
            )],
            LogRecord::default(),
        ))
        .unwrap_err();

        assert!(matches!(error, LogMapError::MissingTimestamp));
    }
}
