//! Integration tests for the SQLite storage engine — the correctness core
//! for tail/chunk merging, bucket aggregation, and rate semantics.

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_storage::{Agg, RangeParams, SqliteStorage, Storage, StorageError};

fn key(node: &str, metric: &str) -> SeriesKey {
    let mut labels = Labels::new();
    labels.insert("crossx.node.id".into(), node.into());
    SeriesKey {
        metric: metric.into(),
        labels,
    }
}

fn write_series(s: &SqliteStorage, node: &str, metric: &str, ty: SeriesType, pts: &[(i64, f64)]) {
    let points: Vec<Point> = pts
        .iter()
        .map(|&(ts_ms, value)| Point { ts_ms, value })
        .collect();
    s.write(vec![SeriesPoints {
        key: key(node, metric),
        r#type: ty,
        points,
    }])
    .unwrap();
}

fn params(
    metric: &str,
    node: &str,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    agg: Agg,
) -> RangeParams {
    let mut label_matchers = Labels::new();
    label_matchers.insert("crossx.node.id".into(), node.into());
    RangeParams {
        metric: metric.into(),
        label_matchers,
        start_ms,
        end_ms,
        step_ms,
        agg,
    }
}

fn open_tmp() -> (tempfile::TempDir, SqliteStorage) {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorage::open(&dir.path().join("pulse.sqlite")).unwrap();
    (dir, storage)
}

#[test]
fn write_then_raw_query_roundtrips_across_tail_and_sealed_chunks() {
    let (_dir, s) = open_tmp();
    let base = 1_700_000_000_000_i64;
    // 500 points at 5s cadence: forces 2 seals of 240 + 20 left in the tail.
    let pts: Vec<(i64, f64)> = (0..500).map(|i| (base + i * 5_000, i as f64)).collect();
    write_series(&s, "n1", "system.cpu.utilization", SeriesType::Gauge, &pts);

    let q = params(
        "system.cpu.utilization",
        "n1",
        base,
        base + 500 * 5_000,
        0,
        Agg::Raw,
    );
    let frames = s.range_query(&q).unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].points.len(), 500);
    assert!(
        frames[0].points.windows(2).all(|w| w[0].ts_ms < w[1].ts_ms),
        "points must be ascending"
    );
    let expected: Vec<Point> = pts
        .iter()
        .map(|&(ts_ms, value)| Point { ts_ms, value })
        .collect();
    assert_eq!(frames[0].points, expected);
}

#[test]
fn range_is_start_inclusive_end_exclusive() {
    let (_dir, s) = open_tmp();
    let (t1, t2, t3) = (1_000, 2_000, 3_000);
    write_series(
        &s,
        "n1",
        "m",
        SeriesType::Gauge,
        &[(t1, 1.0), (t2, 2.0), (t3, 3.0)],
    );

    let frames = s
        .range_query(&params("m", "n1", t1, t3, 0, Agg::Raw))
        .unwrap();
    assert_eq!(frames.len(), 1);
    let ts: Vec<i64> = frames[0].points.iter().map(|p| p.ts_ms).collect();
    assert_eq!(ts, vec![t1, t2]);
}

#[test]
fn label_matchers_filter_series() {
    let (_dir, s) = open_tmp();
    write_series(&s, "nodeA", "m", SeriesType::Gauge, &[(1_000, 1.0)]);
    write_series(&s, "nodeB", "m", SeriesType::Gauge, &[(1_000, 2.0)]);

    let frames = s
        .range_query(&params("m", "nodeA", 0, 10_000, 0, Agg::Raw))
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0]
            .key
            .labels
            .get("crossx.node.id")
            .map(String::as_str),
        Some("nodeA")
    );
}

#[test]
fn step_avg_buckets() {
    let (_dir, s) = open_tmp();
    write_series(
        &s,
        "n1",
        "m",
        SeriesType::Gauge,
        &[(0, 10.0), (5_000, 20.0), (10_000, 30.0), (15_000, 40.0)],
    );

    let frames = s
        .range_query(&params("m", "n1", 0, 20_000, 10_000, Agg::Avg))
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].points,
        vec![
            Point {
                ts_ms: 0,
                value: 15.0
            },
            Point {
                ts_ms: 10_000,
                value: 35.0
            }
        ]
    );
}

#[test]
fn rate_handles_counter_reset() {
    let (_dir, s) = open_tmp();
    write_series(
        &s,
        "n1",
        "net",
        SeriesType::CumulativeSum,
        &[(0, 100.0), (5_000, 150.0), (10_000, 30.0), (15_000, 90.0)],
    );

    let frames = s
        .range_query(&params("net", "n1", 0, 20_000, 20_000, Agg::Rate))
        .unwrap();
    assert_eq!(frames.len(), 1);
    // Deltas: +50, reset -> +30, +60 => 140 over a 20s bucket = 7.0/s.
    assert_eq!(
        frames[0].points,
        vec![Point {
            ts_ms: 0,
            value: 7.0
        }]
    );
}

#[test]
fn rate_on_gauge_is_invalid() {
    let (_dir, s) = open_tmp();
    write_series(&s, "n1", "m", SeriesType::Gauge, &[(0, 1.0), (5_000, 2.0)]);

    let err = s
        .range_query(&params("m", "n1", 0, 20_000, 20_000, Agg::Rate))
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidParams(_)));
}

#[test]
fn type_conflict_rejected() {
    let (_dir, s) = open_tmp();
    write_series(&s, "n1", "m", SeriesType::Gauge, &[(0, 1.0)]);

    let err = s
        .write(vec![SeriesPoints {
            key: key("n1", "m"),
            r#type: SeriesType::CumulativeSum,
            points: vec![Point {
                ts_ms: 5_000,
                value: 2.0,
            }],
        }])
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidParams(_)));
}

#[test]
fn flush_then_reopen_preserves_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    let pts: Vec<(i64, f64)> = (0..10).map(|i| (i * 5_000, i as f64)).collect();
    {
        let s = SqliteStorage::open(&path).unwrap();
        write_series(&s, "n1", "m", SeriesType::Gauge, &pts);
        s.flush().unwrap();
    }
    let s = SqliteStorage::open(&path).unwrap();
    let frames = s
        .range_query(&params("m", "n1", 0, 100_000, 0, Agg::Raw))
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].points.len(), 10);
}

#[test]
fn out_of_order_within_batch_sorted() {
    let (_dir, s) = open_tmp();
    write_series(
        &s,
        "n1",
        "m",
        SeriesType::Gauge,
        &[(10_000, 3.0), (0, 1.0), (5_000, 2.0)],
    );

    let frames = s
        .range_query(&params("m", "n1", 0, 20_000, 0, Agg::Raw))
        .unwrap();
    let ts: Vec<i64> = frames[0].points.iter().map(|p| p.ts_ms).collect();
    assert_eq!(ts, vec![0, 5_000, 10_000]);
}
