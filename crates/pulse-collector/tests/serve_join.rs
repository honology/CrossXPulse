//! Regression test (review finding, plan line "joined with tokio::try_join!"):
//! a fatal error in one server must abort the other — not leave the process
//! half-alive with ingestion silently dead — and buffered tail points must
//! still be flushed before the error propagates.

use std::time::Duration;

use pulse_collector::serve::join_servers_and_flush;
use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_storage::{Agg, RangeParams, SqliteStorage, Storage};

#[tokio::test]
async fn join_should_abort_survivor_and_flush_when_one_server_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pulse.sqlite");
    let storage = SqliteStorage::open(&path).expect("open storage");
    let mut labels = Labels::new();
    labels.insert("crossx.node.id".into(), "n1".into());
    storage
        .write(vec![SeriesPoints {
            key: SeriesKey {
                metric: "m".into(),
                labels: labels.clone(),
            },
            r#type: SeriesType::Gauge,
            points: vec![Point {
                ts_ms: 1_000,
                value: 1.0,
            }],
        }])
        .expect("write point");

    let failing_otlp = async { anyhow::bail!("accept loop died") };
    let hanging_query = async {
        std::future::pending::<()>().await;
        Ok(())
    };
    let hanging_http = async {
        std::future::pending::<()>().await;
        Ok(())
    };

    let joined = tokio::time::timeout(
        Duration::from_secs(5),
        join_servers_and_flush(failing_otlp, hanging_query, hanging_http, &storage),
    )
    .await
    .expect("join must return promptly when one server fails");
    assert!(joined.is_err(), "server failure must propagate");

    // The buffered tail point lives only in memory unless flushed; a fresh
    // handle on the same file sees it only if flush sealed it to a chunk.
    drop(storage);
    let reopened = SqliteStorage::open(&path).expect("reopen storage");
    let frames = reopened
        .range_query(&RangeParams {
            metric: "m".into(),
            label_matchers: labels,
            start_ms: 0,
            end_ms: 10_000,
            step_ms: 0,
            agg: Agg::Raw,
        })
        .expect("raw range query");
    assert_eq!(
        frames.len(),
        1,
        "tail point must be flushed before the server error propagates"
    );
    assert_eq!(frames[0].points.len(), 1);
}
