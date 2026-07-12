//! Generated gRPC stubs for the `pulse.v1` query API.
//!
//! The source of truth is `proto/pulse/v1/query.proto` at the workspace
//! root — it also feeds the Go stub generation for CrossXClient. Never edit
//! generated code; edit the proto.

pub mod pulse {
    pub mod v1 {
        tonic::include_proto!("pulse.v1");
    }
}

#[cfg(test)]
mod tests {
    use super::pulse::v1::Aggregation;

    #[test]
    fn aggregation_enum_values_match_proto() {
        // prost strips the AGGREGATION_ prefix from generated variant names.
        assert_eq!(Aggregation::Rate as i32, 5);
        assert_eq!(Aggregation::Unspecified as i32, 0);
    }
}
