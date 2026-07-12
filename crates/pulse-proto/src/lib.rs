//! Generated gRPC stubs for the `pulse.v1` query API, plus the vendored
//! Prometheus remote-write message types.
//!
//! The sources of truth are `proto/pulse/v1/query.proto` (also feeds the Go
//! stub generation for CrossXClient) and `proto/prometheus/remote.proto`
//! (minimal remote-write 1.0 subset) at the workspace root. Never edit
//! generated code; edit the protos.

pub mod pulse {
    pub mod v1 {
        tonic::include_proto!("pulse.v1");
    }
}

/// Prometheus remote-write 1.0 wire types (`WriteRequest` family only).
pub mod prometheus {
    tonic::include_proto!("prometheus");
}

#[cfg(test)]
mod tests {
    use super::pulse::v1::Aggregation;
    use prost::Message;

    #[test]
    fn aggregation_enum_values_match_proto() {
        // prost strips the AGGREGATION_ prefix from generated variant names.
        assert_eq!(Aggregation::Rate as i32, 5);
        assert_eq!(Aggregation::Unspecified as i32, 0);
    }

    #[test]
    fn prometheus_write_request_roundtrips_through_prost() {
        let request = super::prometheus::WriteRequest {
            timeseries: vec![super::prometheus::TimeSeries {
                labels: vec![super::prometheus::Label {
                    name: "__name__".into(),
                    value: "node_cpu_seconds_total".into(),
                }],
                samples: vec![super::prometheus::Sample {
                    value: 1.5,
                    timestamp: 1_700_000_000_000,
                }],
            }],
        };
        let decoded =
            super::prometheus::WriteRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, request);
    }
}
