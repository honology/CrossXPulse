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
                batches[batch_index].1.push(LogRow {
                    ts_ms: (record.time_unix_nano / 1_000_000) as i64,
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
}
