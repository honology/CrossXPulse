//! Integration test: PulseQuery gRPC service over a real SqliteStorage,
//! served on an ephemeral port and queried with the generated client.

use std::sync::Arc;

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_proto::pulse::v1::pulse_query_client::PulseQueryClient;
use pulse_proto::pulse::v1::pulse_query_server::PulseQueryServer;
use pulse_proto::pulse::v1::{Aggregation, ListSeriesRequest, LogQueryRequest, RangeQueryRequest};
use pulse_query::PulseQueryService;
use pulse_storage::{LogRow, SqliteStorage, Storage};
use tokio_stream::wrappers::TcpListenerStream;

fn node_labels(node: &str) -> Labels {
    let mut labels = Labels::new();
    labels.insert("crossx.node.id".into(), node.into());
    labels
}

async fn serve_storage(storage: Arc<SqliteStorage>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(PulseQueryServer::new(PulseQueryService { storage }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (port, handle)
}

#[tokio::test]
async fn range_query_raw_and_list_series_roundtrip_over_grpc() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());

    let points: Vec<Point> = (0..3)
        .map(|i| Point {
            ts_ms: 1_000 + i * 5_000,
            value: i as f64 * 0.25,
        })
        .collect();
    storage
        .write(vec![SeriesPoints {
            key: SeriesKey {
                metric: "system.cpu.utilization".into(),
                labels: node_labels("n1"),
            },
            r#type: SeriesType::Gauge,
            points: points.clone(),
        }])
        .unwrap();

    let (port, _server) = serve_storage(Arc::clone(&storage)).await;
    let mut client = PulseQueryClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();

    let response = client
        .range_query(RangeQueryRequest {
            metric: "system.cpu.utilization".into(),
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
            start_ms: 0,
            end_ms: 60_000,
            step_ms: 0,
            agg: Aggregation::Unspecified as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.frames.len(), 1);
    let frame = &response.frames[0];
    assert_eq!(frame.metric, "system.cpu.utilization");
    assert_eq!(
        frame.labels.get("crossx.node.id").map(String::as_str),
        Some("n1")
    );
    let samples: Vec<(i64, f64)> = frame.samples.iter().map(|s| (s.ts_ms, s.value)).collect();
    let expected: Vec<(i64, f64)> = points.iter().map(|p| (p.ts_ms, p.value)).collect();
    assert_eq!(samples, expected);

    let listed = client
        .list_series(ListSeriesRequest {
            label_matchers: [("crossx.node.id".to_string(), "n1".to_string())].into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.series.len(), 1);
    assert_eq!(listed.series[0].metric, "system.cpu.utilization");
    assert_eq!(listed.series[0].r#type, "gauge");
}

#[tokio::test]
async fn range_query_rejects_step_without_aggregation() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    let (port, _server) = serve_storage(storage).await;
    let mut client = PulseQueryClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();

    let status = client
        .range_query(RangeQueryRequest {
            metric: "m".into(),
            label_matchers: Default::default(),
            start_ms: 0,
            end_ms: 60_000,
            step_ms: 5_000,
            agg: Aggregation::Unspecified as i32,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn range_query_rejects_inverted_window() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    let (port, _server) = serve_storage(storage).await;
    let mut client = PulseQueryClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();

    let status = client
        .range_query(RangeQueryRequest {
            metric: "m".into(),
            label_matchers: Default::default(),
            start_ms: 60_000,
            end_ms: 60_000,
            step_ms: 0,
            agg: Aggregation::Unspecified as i32,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn log_query_returns_newest_first_with_filters_and_limit() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    storage
        .write_logs(
            "n1",
            vec![
                LogRow {
                    ts_ms: 1_000,
                    severity: 9,
                    body: "disk error one".into(),
                    attrs_json: r#"{"source":"file"}"#.into(),
                },
                LogRow {
                    ts_ms: 2_000,
                    severity: 13,
                    body: "DISK ERROR two".into(),
                    attrs_json: r#"{"source":"journald"}"#.into(),
                },
                LogRow {
                    ts_ms: 3_000,
                    severity: 17,
                    body: "unrelated fatal".into(),
                    attrs_json: "{}".into(),
                },
            ],
        )
        .unwrap();
    let (port, _server) = serve_storage(storage).await;
    let mut client = PulseQueryClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();

    let response = client
        .log_query(LogQueryRequest {
            node_id: "n1".into(),
            start_ms: 0,
            end_ms: 4_000,
            min_severity: 9,
            contains: "error".into(),
            limit: 1,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.records.len(), 1);
    assert_eq!(response.records[0].ts_ms, 2_000);
    assert_eq!(response.records[0].attrs.get("source").unwrap(), "journald");
}

// Severity filtering must hold with no contains filter to lean on:
// identical bodies mean only the severity predicate can produce this result.
#[tokio::test]
async fn log_query_min_severity_alone_filters_lower_severities() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap());
    storage
        .write_logs(
            "n1",
            (0..3)
                .map(|index| LogRow {
                    ts_ms: 1_000 + index * 1_000,
                    severity: 5 + (index as i32) * 4,
                    body: "same body".into(),
                    attrs_json: "{}".into(),
                })
                .collect(),
        )
        .unwrap();
    let (port, _server) = serve_storage(storage).await;
    let mut client = PulseQueryClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();

    let response = client
        .log_query(LogQueryRequest {
            node_id: "n1".into(),
            start_ms: 0,
            end_ms: 10_000,
            min_severity: 13,
            contains: String::new(),
            limit: 0,
        })
        .await
        .unwrap()
        .into_inner();

    let matched: Vec<(i64, i32)> = response
        .records
        .iter()
        .map(|record| (record.ts_ms, record.severity))
        .collect();
    assert_eq!(matched, vec![(3_000, 13)]);
}
