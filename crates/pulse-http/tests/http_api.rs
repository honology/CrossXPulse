//! Integration tests for the collector HTTP surface: Prometheus query API
//! JSON conformance (seconds-as-float, values-as-strings, envelopes),
//! remote-write and OTLP/HTTP ingest against a real SqliteStorage, and the
//! 400/415/422/401 error paths.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    metric::Data, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_proto::prometheus::{Label, Sample, TimeSeries, WriteRequest};
use pulse_storage::{Agg, RangeParams, SqliteStorage, Storage};
use serde_json::Value;
use tower::ServiceExt;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn seeded_router() -> (tempfile::TempDir, Arc<SqliteStorage>, Router) {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).expect("open"));
    storage
        .write(vec![SeriesPoints {
            key: SeriesKey {
                metric: "system.cpu.utilization".into(),
                labels: labels(&[("crossx.node.id", "n1")]),
            },
            r#type: SeriesType::Gauge,
            points: vec![
                Point {
                    ts_ms: 55_000,
                    value: 0.65,
                },
                Point {
                    ts_ms: 115_000,
                    value: 0.65,
                },
            ],
        }])
        .expect("seed write");
    let router = pulse_http::router(Arc::clone(&storage), None);
    (dir, storage, router)
}

async fn send(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = router
        .clone()
        .oneshot(request)
        .await
        .expect("infallible service");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes()
        .to_vec();
    (status, body)
}

async fn get_json(router: &Router, path_and_query: &str) -> (StatusCode, Value) {
    let (status, body) = send(
        router,
        Request::builder()
            .uri(path_and_query)
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    let json = serde_json::from_slice(&body).unwrap_or(Value::Null);
    (status, json)
}

fn encode_params(pairs: &[(&str, &str)]) -> String {
    serde_urlencoded::to_string(pairs).expect("encode params")
}

#[tokio::test]
async fn query_range_json_has_seconds_floats_string_values_and_matrix_envelope() {
    let (_dir, _storage, router) = seeded_router();
    let qs = encode_params(&[
        ("query", r#"{"system.cpu.utilization"}"#),
        ("start", "60"),
        ("end", "120"),
        ("step", "30"),
    ]);
    let (status, body) = send(
        &router,
        Request::builder()
            .uri(format!("/api/v1/query_range?{qs}"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let text = String::from_utf8(body).expect("utf8 body");
    // Byte-shape contract: timestamps are float seconds, values are strings.
    assert!(
        text.contains(r#""values":[[60.0,"0.65"],[90.0,"0.65"],[120.0,"0.65"]]"#),
        "body: {text}"
    );
    assert!(text.contains(r#""status":"success""#), "body: {text}");
    assert!(text.contains(r#""resultType":"matrix""#), "body: {text}");

    let json: Value = serde_json::from_str(&text).expect("valid json");
    let result = &json["data"]["result"];
    assert_eq!(result.as_array().map(Vec::len), Some(1));
    assert_eq!(
        result[0]["metric"]["__name__"],
        Value::String("system.cpu.utilization".into())
    );
    assert_eq!(
        result[0]["metric"]["crossx.node.id"],
        Value::String("n1".into())
    );
}

#[tokio::test]
async fn instant_query_returns_vector_stamped_at_eval_time() {
    let (_dir, _storage, router) = seeded_router();
    let qs = encode_params(&[
        (
            "query",
            r#"{"system.cpu.utilization","crossx.node.id"="n1"}"#,
        ),
        ("time", "60"),
    ]);
    let (status, json) = get_json(&router, &format!("/api/v1/query?{qs}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"]["resultType"], "vector");
    let result = json["data"]["result"].as_array().expect("result array");
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["value"][0], 60.0);
    assert_eq!(result[0]["value"][1], "0.65");
}

#[tokio::test]
async fn instant_scalar_query_returns_scalar_result_type() {
    let (_dir, _storage, router) = seeded_router();
    let qs = encode_params(&[("query", "2.5"), ("time", "10")]);
    let (status, json) = get_json(&router, &format!("/api/v1/query?{qs}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"]["resultType"], "scalar");
    assert_eq!(json["data"]["result"][0], 10.0);
    assert_eq!(json["data"]["result"][1], "2.5");
}

#[tokio::test]
async fn post_form_parameters_are_accepted_like_get() {
    let (_dir, _storage, router) = seeded_router();
    let body = encode_params(&[
        ("query", r#"{"system.cpu.utilization"}"#),
        ("start", "60"),
        ("end", "120"),
        ("step", "30s"),
    ]);
    let (status, body) = send(
        &router,
        Request::builder()
            .method("POST")
            .uri("/api/v1/query_range")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(body))
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(json["data"]["resultType"], "matrix");
    assert_eq!(json["data"]["result"].as_array().map(Vec::len), Some(1));
}

#[tokio::test]
async fn series_labels_and_label_values_answer_from_the_series_table() {
    let (_dir, _storage, router) = seeded_router();

    let qs = encode_params(&[("match[]", r#"{"system.cpu.utilization"}"#)]);
    let (status, json) = get_json(&router, &format!("/api/v1/series?{qs}")).await;
    assert_eq!(status, StatusCode::OK);
    let data = json["data"].as_array().expect("series array");
    assert_eq!(data.len(), 1);
    assert_eq!(data[0]["__name__"], "system.cpu.utilization");
    assert_eq!(data[0]["crossx.node.id"], "n1");

    let (status, json) = get_json(&router, "/api/v1/labels").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json["data"],
        serde_json::json!(["__name__", "crossx.node.id"])
    );

    let (status, json) = get_json(&router, "/api/v1/label/__name__/values").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"], serde_json::json!(["system.cpu.utilization"]));

    let (status, json) = get_json(&router, "/api/v1/label/crossx.node.id/values").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"], serde_json::json!(["n1"]));

    let (status, json) = get_json(&router, "/api/v1/label/nonexistent/values").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"], serde_json::json!([]));
}

#[tokio::test]
async fn series_without_match_parameter_is_bad_data() {
    let (_dir, _storage, router) = seeded_router();
    let (status, json) = get_json(&router, "/api/v1/series").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["status"], "error");
    assert_eq!(json["errorType"], "bad_data");
}

#[tokio::test]
async fn buildinfo_reports_prometheus_3_shape_for_grafana() {
    let (_dir, _storage, router) = seeded_router();
    let (status, json) = get_json(&router, "/api/v1/status/buildinfo").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["status"], "success");
    assert_eq!(json["data"]["version"], "3.0.0");
    assert_eq!(json["data"]["application"], "pulse-collector");
}

#[tokio::test]
async fn metadata_returns_an_empty_object() {
    let (_dir, _storage, router) = seeded_router();
    let (status, json) = get_json(&router, "/api/v1/metadata").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["data"], serde_json::json!({}));
}

#[tokio::test]
async fn missing_query_parameter_is_400_bad_data() {
    let (_dir, _storage, router) = seeded_router();
    let (status, json) = get_json(&router, "/api/v1/query").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["status"], "error");
    assert_eq!(json["errorType"], "bad_data");
    assert!(json["error"].as_str().is_some_and(|m| m.contains("query")));
}

#[tokio::test]
async fn malformed_promql_is_400_bad_data() {
    let (_dir, _storage, router) = seeded_router();
    let qs = encode_params(&[("query", "rate("), ("time", "60")]);
    let (status, json) = get_json(&router, &format!("/api/v1/query?{qs}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["errorType"], "bad_data");
}

#[tokio::test]
async fn end_before_start_is_400_bad_data() {
    let (_dir, _storage, router) = seeded_router();
    let qs = encode_params(&[
        ("query", "up"),
        ("start", "120"),
        ("end", "60"),
        ("step", "15"),
    ]);
    let (status, json) = get_json(&router, &format!("/api/v1/query_range?{qs}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["errorType"], "bad_data");
}

#[tokio::test]
async fn unsupported_expression_is_422_with_unsupported_error_type() {
    let (_dir, _storage, router) = seeded_router();
    for query in ["up + up", "up[5m:1m]", "up offset 5m", "up @ 1609746000"] {
        let qs = encode_params(&[("query", query), ("time", "60")]);
        let (status, json) = get_json(&router, &format!("/api/v1/query?{qs}")).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "query '{query}': {json}"
        );
        assert_eq!(json["status"], "error");
        assert_eq!(json["errorType"], "unsupported");
        assert!(
            json["error"]
                .as_str()
                .is_some_and(|m| m.contains("unsupported expression")),
            "query '{query}': {json}"
        );
    }
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
        ..Default::default()
    }
}

fn otlp_metrics_request(temporality: AggregationTemporality) -> ExportMetricsServiceRequest {
    let point = NumberDataPoint {
        time_unix_nano: 30_000_000_000,
        value: Some(number_data_point::Value::AsDouble(1024.0)),
        ..Default::default()
    };
    let data = if temporality == AggregationTemporality::Unspecified {
        Data::Gauge(Gauge {
            data_points: vec![point],
        })
    } else {
        Data::Sum(Sum {
            data_points: vec![point],
            aggregation_temporality: temporality as i32,
            is_monotonic: true,
        })
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![kv("crossx.node.id", "n9")],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "system.network.io".into(),
                    data: Some(data),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

async fn post_protobuf(router: &Router, uri: &str, payload: Vec<u8>) -> (StatusCode, Vec<u8>) {
    send(
        router,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/x-protobuf")
            .body(Body::from(payload))
            .expect("request"),
    )
    .await
}

#[tokio::test]
async fn otlp_http_metrics_ingest_stores_points_like_the_grpc_path() {
    let (_dir, storage, router) = seeded_router();
    let request = otlp_metrics_request(AggregationTemporality::Cumulative);
    let (status, _body) = post_protobuf(&router, "/v1/metrics", request.encode_to_vec()).await;
    assert_eq!(status, StatusCode::OK);

    let frames = storage
        .range_query(&RangeParams {
            metric: "system.network.io".into(),
            label_matchers: labels(&[("crossx.node.id", "n9")]),
            start_ms: 0,
            end_ms: 60_000,
            step_ms: 0,
            agg: Agg::Raw,
        })
        .expect("range query");
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].points,
        vec![Point {
            ts_ms: 30_000,
            value: 1024.0
        }]
    );
}

#[tokio::test]
async fn otlp_http_delta_sum_is_400_and_storage_stays_unchanged() {
    let (_dir, storage, router) = seeded_router();
    let request = otlp_metrics_request(AggregationTemporality::Delta);
    let (status, body) = post_protobuf(&router, "/v1/metrics", request.encode_to_vec()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: Value = serde_json::from_slice(&body).expect("error envelope");
    assert_eq!(json["errorType"], "bad_data");

    let series = storage
        .list_series(&labels(&[("crossx.node.id", "n9")]))
        .expect("list series");
    assert!(series.is_empty(), "rejected request must not partial-write");
}

#[tokio::test]
async fn otlp_http_logs_ingest_round_trips_to_log_storage() {
    let (_dir, storage, router) = seeded_router();
    let request = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("crossx.node.id", "n1")],
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: 5_000_000_000,
                    severity_number: 9,
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue("hello logs".into())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let (status, _body) = post_protobuf(&router, "/v1/logs", request.encode_to_vec()).await;
    assert_eq!(status, StatusCode::OK);

    let rows = storage
        .query_logs("n1", 0, 60_000, 0, "", 100)
        .expect("query logs");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].body, "hello logs");
    assert_eq!(rows[0].severity, 9);
}

#[tokio::test]
async fn otlp_http_wrong_content_type_is_415() {
    let (_dir, _storage, router) = seeded_router();
    for uri in ["/v1/metrics", "/v1/logs", "/api/v1/write"] {
        let (status, body) = send(
            &router,
            Request::builder()
                .method("POST")
                .uri(uri)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .expect("request"),
        )
        .await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "uri {uri}");
        let json: Value = serde_json::from_slice(&body).expect("error envelope");
        assert_eq!(json["status"], "error");
    }
}

fn remote_write_payload(series: Vec<TimeSeries>) -> Vec<u8> {
    let request = WriteRequest { timeseries: series };
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("snappy compress")
}

fn rw_label(name: &str, value: &str) -> Label {
    Label {
        name: name.into(),
        value: value.into(),
    }
}

#[tokio::test]
async fn remote_write_stores_points_and_total_suffix_is_rateable_via_promql() {
    let (_dir, storage, router) = seeded_router();
    let samples: Vec<Sample> = (0..10)
        .map(|i| Sample {
            value: i as f64 * 50.0,
            timestamp: 1_000 + i * 5_000,
        })
        .collect();
    let payload = remote_write_payload(vec![TimeSeries {
        labels: vec![
            rw_label("__name__", "node_cpu_seconds_total"),
            rw_label("crossx_node_id", "n1"),
            rw_label("mode", "user"),
        ],
        samples,
    }]);
    let (status, _body) = post_protobuf(&router, "/api/v1/write", payload).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Stored under the internal dotted node label, as a cumulative sum.
    let infos = storage
        .list_series_info(&labels(&[("crossx.node.id", "n1"), ("mode", "user")]))
        .expect("list series");
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].0.metric, "node_cpu_seconds_total");
    assert_eq!(infos[0].1, SeriesType::CumulativeSum);

    // The _total heuristic makes the series RATE-able through PromQL.
    let qs = encode_params(&[
        ("query", "rate(node_cpu_seconds_total[30s])"),
        ("time", "46"),
    ]);
    let (status, json) = get_json(&router, &format!("/api/v1/query?{qs}")).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    let result = json["data"]["result"].as_array().expect("vector");
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["value"][1], "10", "50 counted per 5s = 10/s");
}

#[tokio::test]
async fn remote_write_missing_node_id_is_400_and_storage_unchanged() {
    let (_dir, storage, router) = seeded_router();
    let payload = remote_write_payload(vec![TimeSeries {
        labels: vec![rw_label("__name__", "node_load1")],
        samples: vec![Sample {
            value: 0.5,
            timestamp: 1_000,
        }],
    }]);
    let (status, body) = post_protobuf(&router, "/api/v1/write", payload).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: Value = serde_json::from_slice(&body).expect("error envelope");
    assert_eq!(json["errorType"], "bad_data");

    let series = storage.list_series(&Labels::new()).expect("list series");
    assert_eq!(series.len(), 1, "only the seeded series may exist");
}

#[tokio::test]
async fn remote_write_kind_conflict_with_existing_series_is_400() {
    let (_dir, storage, router) = seeded_router();
    // Pre-register the identity as a gauge via the native path.
    storage
        .write(vec![SeriesPoints {
            key: SeriesKey {
                metric: "conflict_total".into(),
                labels: labels(&[("crossx.node.id", "n1")]),
            },
            r#type: SeriesType::Gauge,
            points: vec![Point {
                ts_ms: 1_000,
                value: 1.0,
            }],
        }])
        .expect("seed conflict series");

    // The _total heuristic maps this to CumulativeSum -> whole-request 400.
    let payload = remote_write_payload(vec![TimeSeries {
        labels: vec![
            rw_label("__name__", "conflict_total"),
            rw_label("crossx_node_id", "n1"),
        ],
        samples: vec![Sample {
            value: 2.0,
            timestamp: 2_000,
        }],
    }]);
    let (status, body) = post_protobuf(&router, "/api/v1/write", payload).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: Value = serde_json::from_slice(&body).expect("error envelope");
    assert_eq!(json["errorType"], "bad_data");
}

#[tokio::test]
async fn corrupt_snappy_body_is_400() {
    let (_dir, _storage, router) = seeded_router();
    let (status, json_body) =
        post_protobuf(&router, "/api/v1/write", b"not snappy at all".to_vec()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let json: Value = serde_json::from_slice(&json_body).expect("error envelope");
    assert_eq!(json["errorType"], "bad_data");
}

#[tokio::test]
async fn bearer_auth_guards_every_route_family_with_401() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).expect("open"));
    let router = pulse_http::router(storage, Some("sekrit".into()));

    let unauthed: Vec<Request<Body>> = vec![
        Request::builder()
            .uri("/api/v1/query?query=up&time=1")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .uri("/api/v1/query_range?query=up&start=0&end=60&step=15")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .uri("/api/v1/series?match%5B%5D=up")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .uri("/api/v1/labels")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .uri("/api/v1/status/buildinfo")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .method("POST")
            .uri("/v1/metrics")
            .header(header::CONTENT_TYPE, "application/x-protobuf")
            .body(Body::empty())
            .expect("request"),
        Request::builder()
            .method("POST")
            .uri("/api/v1/write")
            .header(header::CONTENT_TYPE, "application/x-protobuf")
            .body(Body::empty())
            .expect("request"),
    ];
    for request in unauthed {
        let uri = request.uri().clone();
        let (status, _body) = send(&router, request).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "uri {uri}");
    }

    // With the right token the request passes auth (whatever the handler
    // then decides).
    let (status, _body) = send(
        &router,
        Request::builder()
            .uri("/api/v1/status/buildinfo")
            .header(header::AUTHORIZATION, "Bearer sekrit")
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _body) = send(
        &router,
        Request::builder()
            .uri("/api/v1/status/buildinfo")
            .header(header::AUTHORIZATION, "Bearer wrong")
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
