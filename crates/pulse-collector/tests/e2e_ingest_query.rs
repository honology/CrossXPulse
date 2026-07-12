//! M0 acceptance test for the collector half: OTLP metrics in over gRPC,
//! frames out over the PulseQuery API, including whole-request rejection and
//! bearer-auth paths.

use std::sync::Arc;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsServiceServer;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    metric::Data, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use pulse_collector::auth::BearerAuth;
use pulse_ingest::OtlpMetricsService;
use pulse_proto::pulse::v1::pulse_query_client::PulseQueryClient;
use pulse_proto::pulse::v1::pulse_query_server::PulseQueryServer;
use pulse_proto::pulse::v1::{Aggregation, ListSeriesRequest, RangeQueryRequest};
use pulse_query::PulseQueryService;
use pulse_storage::SqliteStorage;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::service::interceptor::InterceptedService;

const BASE_MS: i64 = 1_700_000_000_000;

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
        ..Default::default()
    }
}

fn number_point(attrs: Vec<KeyValue>, ts_ms: i64, value: f64) -> NumberDataPoint {
    NumberDataPoint {
        attributes: attrs,
        time_unix_nano: ts_ms as u64 * 1_000_000,
        value: Some(number_data_point::Value::AsDouble(value)),
        ..Default::default()
    }
}

fn export_request(node: &str, metric: Metric) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![kv("crossx.node.id", node), kv("host.name", "e2e-host")],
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
    temporality: AggregationTemporality,
    points: Vec<NumberDataPoint>,
) -> Metric {
    Metric {
        name: name.into(),
        data: Some(Data::Sum(Sum {
            data_points: points,
            aggregation_temporality: temporality as i32,
            is_monotonic: true,
        })),
        ..Default::default()
    }
}

/// Serve OTLP ingest + PulseQuery over one storage on ephemeral ports.
/// Returns (otlp_port, query_port).
async fn serve_pair(storage: Arc<SqliteStorage>, auth_token: Option<String>) -> (u16, u16) {
    let otlp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let query_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let otlp_port = otlp_listener.local_addr().unwrap().port();
    let query_port = query_listener.local_addr().unwrap().port();

    let auth = BearerAuth::new(auth_token);
    let otlp_storage = Arc::clone(&storage);
    let otlp_auth = auth.clone();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(InterceptedService::new(
                MetricsServiceServer::new(OtlpMetricsService {
                    storage: otlp_storage,
                }),
                otlp_auth,
            ))
            .serve_with_incoming(TcpListenerStream::new(otlp_listener))
            .await
            .unwrap();
    });
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(InterceptedService::new(
                PulseQueryServer::new(PulseQueryService { storage }),
                auth,
            ))
            .serve_with_incoming(TcpListenerStream::new(query_listener))
            .await
            .unwrap();
    });
    (otlp_port, query_port)
}

#[tokio::test]
async fn otlp_ingest_to_query_roundtrip_with_rejection_path() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    let (otlp_port, query_port) = serve_pair(storage, None).await;

    let mut ingest = MetricsServiceClient::connect(format!("http://127.0.0.1:{otlp_port}"))
        .await
        .unwrap();

    // Push 1: gauge, 3 points.
    ingest
        .export(export_request(
            "n1",
            gauge_metric(
                "system.cpu.utilization",
                vec![
                    number_point(vec![], BASE_MS, 0.1),
                    number_point(vec![], BASE_MS + 5_000, 0.2),
                    number_point(vec![], BASE_MS + 10_000, 0.3),
                ],
            ),
        ))
        .await
        .unwrap();

    // Push 2: cumulative sum, 4 increasing points.
    ingest
        .export(export_request(
            "n1",
            sum_metric(
                "system.network.io",
                AggregationTemporality::Cumulative,
                vec![
                    number_point(vec![kv("direction", "transmit")], BASE_MS, 1_000.0),
                    number_point(vec![kv("direction", "transmit")], BASE_MS + 5_000, 2_000.0),
                    number_point(vec![kv("direction", "transmit")], BASE_MS + 10_000, 3_500.0),
                    number_point(vec![kv("direction", "transmit")], BASE_MS + 15_000, 5_000.0),
                ],
            ),
        ))
        .await
        .unwrap();

    let mut query = PulseQueryClient::connect(format!("http://127.0.0.1:{query_port}"))
        .await
        .unwrap();

    // Raw cpu query: 3 exact samples.
    let cpu = query
        .range_query(RangeQueryRequest {
            metric: "system.cpu.utilization".into(),
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
            start_ms: BASE_MS,
            end_ms: BASE_MS + 60_000,
            step_ms: 0,
            agg: Aggregation::Unspecified as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(cpu.frames.len(), 1);
    let samples: Vec<(i64, f64)> = cpu.frames[0]
        .samples
        .iter()
        .map(|s| (s.ts_ms, s.value))
        .collect();
    assert_eq!(
        samples,
        vec![
            (BASE_MS, 0.1),
            (BASE_MS + 5_000, 0.2),
            (BASE_MS + 10_000, 0.3)
        ]
    );

    // Rate over the cumulative network counter, one 20s bucket:
    // deltas 1000 + 1500 + 1500 = 4000 bytes / 20s = 200 bytes/s.
    let rate = query
        .range_query(RangeQueryRequest {
            metric: "system.network.io".into(),
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
            start_ms: BASE_MS,
            end_ms: BASE_MS + 20_000,
            step_ms: 20_000,
            agg: Aggregation::Rate as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rate.frames.len(), 1);
    assert_eq!(rate.frames[0].samples.len(), 1);
    assert_eq!(rate.frames[0].samples[0].ts_ms, BASE_MS);
    assert_eq!(rate.frames[0].samples[0].value, 200.0);
    assert!(rate.frames[0].samples[0].value > 0.0);

    // ListSeries for the node: exactly the two ingested series.
    let listed = query
        .list_series(ListSeriesRequest {
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.series.len(), 2);

    // Delta-temporality sum: whole request rejected, storage unchanged.
    let status = ingest
        .export(export_request(
            "n1",
            sum_metric(
                "system.network.io",
                AggregationTemporality::Delta,
                vec![number_point(
                    vec![kv("direction", "transmit")],
                    BASE_MS + 20_000,
                    100.0,
                )],
            ),
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    let listed_after = query
        .list_series(ListSeriesRequest {
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed_after.series.len(), 2, "rejected push must not write");
}

#[tokio::test]
async fn auth_token_gates_both_servers() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    let (otlp_port, query_port) = serve_pair(storage, Some("sekrit".into())).await;

    // No token: both servers reject with UNAUTHENTICATED.
    let mut ingest = MetricsServiceClient::connect(format!("http://127.0.0.1:{otlp_port}"))
        .await
        .unwrap();
    let ingest_status = ingest
        .export(export_request(
            "n1",
            gauge_metric(
                "system.cpu.utilization",
                vec![number_point(vec![], BASE_MS, 0.5)],
            ),
        ))
        .await
        .unwrap_err();
    assert_eq!(ingest_status.code(), tonic::Code::Unauthenticated);

    let mut query = PulseQueryClient::connect(format!("http://127.0.0.1:{query_port}"))
        .await
        .unwrap();
    let query_status = query
        .list_series(ListSeriesRequest {
            label_matchers: Default::default(),
        })
        .await
        .unwrap_err();
    assert_eq!(query_status.code(), tonic::Code::Unauthenticated);

    // Correct bearer token passes.
    let mut authed = tonic::Request::new(ListSeriesRequest {
        label_matchers: Default::default(),
    });
    authed
        .metadata_mut()
        .insert("authorization", "Bearer sekrit".parse().unwrap());
    assert!(query.list_series(authed).await.is_ok());
}
