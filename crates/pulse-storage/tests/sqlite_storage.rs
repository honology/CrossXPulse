//! Integration tests for the SQLite storage engine — the correctness core
//! for tail/chunk merging, bucket aggregation, and rate semantics.

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_storage::{
    Agg, LogRow, RangeParams, RetentionPolicy, SqliteStorage, Storage, StorageError,
};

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

fn generated_gauge(seed: u64, end_ms: i64) -> Vec<(i64, f64)> {
    let mut state = seed;
    (0..=end_ms / 5_000)
        .map(|i| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (i * 5_000, ((state >> 32) % 10_000) as f64 / 100.0)
        })
        .collect()
}

fn generated_counter(seed: u64, end_ms: i64) -> Vec<(i64, f64)> {
    let mut state = seed;
    let mut value = 0.0;
    (0..=end_ms / 5_000)
        .map(|i| {
            state = state
                .wrapping_mul(2_862_933_555_777_941_757)
                .wrapping_add(3_037_000_493);
            if state.is_multiple_of(29) {
                value = ((state >> 24) % 20) as f64;
            } else {
                value += ((state >> 32) % 50 + 1) as f64;
            }
            (i * 5_000, value)
        })
        .collect()
}

fn assert_points_close(actual: &[Point], expected: &[Point]) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "actual={actual:?} expected={expected:?}"
    );
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.ts_ms, expected.ts_ms);
        let tolerance = 1e-9 * expected.value.abs().max(1.0);
        assert!(
            (actual.value - expected.value).abs() <= tolerance,
            "actual={actual:?} expected={expected:?} tolerance={tolerance}"
        );
    }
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
fn rate_with_step_equal_to_cadence_reports_true_per_second_rate() {
    let (_dir, s) = open_tmp();
    // The Monitor widget's exact query shape (plan D6): 5s agent cadence,
    // stepMs 5000, agg rate. Counter grows +1000 bytes per tick: 200 B/s.
    let pts: Vec<(i64, f64)> = (0..24)
        .map(|i| (i * 5_000, (i as f64 + 1.0) * 1_000.0))
        .collect();
    write_series(&s, "n1", "net", SeriesType::CumulativeSum, &pts);

    let frames = s
        .range_query(&params("net", "n1", 0, 120_000, 5_000, Agg::Rate))
        .unwrap();
    assert_eq!(frames.len(), 1);
    // The first bucket has no preceding sample anywhere, so it is omitted;
    // every following bucket must carry the true per-second rate.
    let points = &frames[0].points;
    assert_eq!(points.len(), 23, "got {points:?}");
    assert_eq!(points[0].ts_ms, 5_000);
    assert!(
        points.iter().all(|p| p.value == 200.0),
        "every bucket must report 200 B/s, got {points:?}"
    );
}

#[test]
fn rate_seeds_first_bucket_from_last_sample_before_window() {
    let (_dir, s) = open_tmp();
    let pts: Vec<(i64, f64)> = (0..24)
        .map(|i| (i * 5_000, (i as f64 + 1.0) * 1_000.0))
        .collect();
    write_series(&s, "n1", "net", SeriesType::CumulativeSum, &pts);

    // Window starts mid-series: the delta into the first bucket comes from
    // the last sample before the window (ts 5000), so no bucket is dropped.
    let frames = s
        .range_query(&params("net", "n1", 10_000, 30_000, 5_000, Agg::Rate))
        .unwrap();
    assert_eq!(frames.len(), 1);
    let points = &frames[0].points;
    let ts: Vec<i64> = points.iter().map(|p| p.ts_ms).collect();
    assert_eq!(ts, vec![10_000, 15_000, 20_000, 25_000]);
    assert!(
        points.iter().all(|p| p.value == 200.0),
        "seeded buckets must report 200 B/s, got {points:?}"
    );
}

#[test]
fn rate_seed_reads_sealed_chunk_when_no_loaded_point_precedes_window() {
    let (_dir, s) = open_tmp();
    // Seal everything before the window into a chunk that does NOT overlap
    // the query range, so the seed must come from a dedicated lookup.
    write_series(
        &s,
        "n1",
        "net",
        SeriesType::CumulativeSum,
        &[(0, 1_000.0), (5_000, 2_000.0), (10_000, 3_000.0)],
    );
    s.flush().unwrap();
    write_series(
        &s,
        "n1",
        "net",
        SeriesType::CumulativeSum,
        &[(15_000, 4_000.0), (20_000, 5_000.0)],
    );

    let frames = s
        .range_query(&params("net", "n1", 15_000, 25_000, 5_000, Agg::Rate))
        .unwrap();
    assert_eq!(frames.len(), 1);
    let points = &frames[0].points;
    let ts: Vec<i64> = points.iter().map(|p| p.ts_ms).collect();
    assert_eq!(ts, vec![15_000, 20_000]);
    assert!(
        points.iter().all(|p| p.value == 200.0),
        "buckets seeded from the sealed chunk must report 200 B/s, got {points:?}"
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

#[test]
fn rollup_answer_equals_raw_for_seeded_gauges_and_counters_with_resets() {
    const END_MS: i64 = 3_600_000;
    const STEP_MS: i64 = 300_000;

    for seed in [1, 7, 42, 0x5eed] {
        for (metric, kind, points, aggs) in [
            (
                "gauge",
                SeriesType::Gauge,
                generated_gauge(seed, END_MS),
                vec![Agg::Avg, Agg::Min, Agg::Max, Agg::Sum],
            ),
            (
                "counter",
                SeriesType::CumulativeSum,
                generated_counter(seed, END_MS),
                vec![Agg::Rate],
            ),
        ] {
            let (_raw_dir, raw) = open_tmp();
            let (_rollup_dir, rolled) = open_tmp();
            write_series(&raw, "n1", metric, kind, &points);
            write_series(&rolled, "n1", metric, kind, &points);
            raw.flush().unwrap();
            rolled.flush().unwrap();
            rolled.materialize_rollups(END_MS).unwrap();

            for agg in aggs {
                let query = params(metric, "n1", 0, END_MS, STEP_MS, agg);
                let raw_frames = raw.range_query(&query).unwrap();
                let rolled_frames = rolled.range_query(&query).unwrap();
                assert_eq!(raw_frames.len(), 1);
                assert_eq!(rolled_frames.len(), 1);
                assert_points_close(&rolled_frames[0].points, &raw_frames[0].points);
            }
        }
    }
}

// Deleting every raw chunk leaves rollups as the only possible answer, so
// this test fails if the planner ever stops reading the rollups table (a
// regression the rollup==raw equivalence test cannot see).
#[test]
fn range_query_answers_from_rollups_alone_after_raw_chunks_are_deleted() {
    const END_MS: i64 = 3_600_000;
    const STEP_MS: i64 = 300_000;

    for (metric, kind, points, agg) in [
        (
            "gauge",
            SeriesType::Gauge,
            generated_gauge(7, END_MS),
            Agg::Avg,
        ),
        (
            "counter",
            SeriesType::CumulativeSum,
            generated_counter(7, END_MS),
            Agg::Rate,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pulse.sqlite");
        let storage = SqliteStorage::open(&path).unwrap();
        write_series(&storage, "n1", metric, kind, &points);
        storage.flush().unwrap();
        storage.materialize_rollups(END_MS).unwrap();

        let query = params(metric, "n1", 0, END_MS, STEP_MS, agg);
        let before = storage.range_query(&query).unwrap();
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute("DELETE FROM chunks", []).unwrap();
        }
        let after = storage.range_query(&query).unwrap();

        assert_eq!(before.len(), 1);
        assert_eq!(after.len(), 1, "history vanished with the raw chunks");
        assert_points_close(&after[0].points, &before[0].points);
    }
}

// Real clients derive start_ms from "now", which is never tier-aligned; the
// planner must still answer from rollups once raw chunks are purged instead
// of silently returning nothing (the raw path has no data anymore).
#[test]
fn unaligned_start_query_returns_rollup_history_after_raw_chunks_are_deleted() {
    const END_MS: i64 = 3_600_000;
    const STEP_MS: i64 = 300_000;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    let storage = SqliteStorage::open(&path).unwrap();
    let points: Vec<(i64, f64)> = (0..=END_MS / 5_000).map(|i| (i * 5_000, 5.0)).collect();
    write_series(&storage, "n1", "m", SeriesType::Gauge, &points);
    storage.flush().unwrap();
    storage.materialize_rollups(END_MS).unwrap();
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("DELETE FROM chunks", []).unwrap();
    }

    let frames = storage
        .range_query(&params("m", "n1", 5_000, END_MS + 5_000, STEP_MS, Agg::Avg))
        .unwrap();

    // Rollup windows fully inside [5000, 3305000) answer buckets 0..=10; the
    // final ragged bucket would come from raw, which is gone.
    assert_eq!(frames.len(), 1, "history vanished for an unaligned start");
    let expected: Vec<Point> = (0..11)
        .map(|i| Point {
            ts_ms: 5_000 + i * STEP_MS,
            value: 5.0,
        })
        .collect();
    assert_points_close(&frames[0].points, &expected);
}

#[test]
fn materialize_rollups_is_idempotent_via_high_water_mark() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    let storage = SqliteStorage::open(&path).unwrap();
    let points = generated_gauge(11, 600_000);
    write_series(&storage, "n1", "m", SeriesType::Gauge, &points);
    storage.flush().unwrap();

    storage.materialize_rollups(600_000).unwrap();
    let before: (i64, f64) = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(sum), 0.0) FROM rollups",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    };
    storage.materialize_rollups(600_000).unwrap();
    let after: (i64, f64) = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(sum), 0.0) FROM rollups",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    };

    assert_eq!(after, before);
}

#[test]
fn hybrid_rollup_and_raw_rate_preserves_boundary_delta() {
    let (_dir, storage) = open_tmp();
    write_series(
        &storage,
        "n1",
        "counter",
        SeriesType::CumulativeSum,
        &[(0, 10.0), (60_000, 20.0), (120_000, 30.0)],
    );
    storage.flush().unwrap();
    storage.materialize_rollups(120_000).unwrap();
    write_series(
        &storage,
        "n1",
        "counter",
        SeriesType::CumulativeSum,
        &[(180_000, 50.0), (240_000, 80.0)],
    );

    let frames = storage
        .range_query(&params("counter", "n1", 0, 300_000, 120_000, Agg::Rate))
        .unwrap();

    assert_points_close(
        &frames[0].points,
        &[
            Point {
                ts_ms: 0,
                value: 10.0 / 120.0,
            },
            Point {
                ts_ms: 120_000,
                value: 30.0 / 120.0,
            },
            Point {
                ts_ms: 240_000,
                value: 30.0 / 120.0,
            },
        ],
    );
}

#[test]
fn purge_deletes_expired_raw_and_each_rollup_tier_but_keeps_newer_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    let storage = SqliteStorage::open(&path).unwrap();
    let points = generated_gauge(19, 14_400_000);
    write_series(&storage, "n1", "m", SeriesType::Gauge, &points);
    storage.flush().unwrap();
    storage.materialize_rollups(14_400_000).unwrap();

    let policy = RetentionPolicy {
        raw_ttl_ms: 7_200_000,
        tier1_ttl_ms: 10_800_000,
        tier2_ttl_ms: 7_200_000,
        tier3_ttl_ms: 3_600_000,
        logs_ttl_ms: 86_400_000,
    };
    let stats = storage.purge(14_400_000, &policy).unwrap();

    let conn = rusqlite::Connection::open(&path).unwrap();
    let expired: i64 = conn
        .query_row(
            "SELECT
               (SELECT COUNT(*) FROM chunks WHERE end_ms < 7200000) +
               (SELECT COUNT(*) FROM rollups WHERE tier = 1 AND start_ms + 60000 <= 3600000) +
               (SELECT COUNT(*) FROM rollups WHERE tier = 2 AND start_ms + 900000 <= 7200000) +
               (SELECT COUNT(*) FROM rollups WHERE tier = 3 AND start_ms + 3600000 <= 10800000)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let retained: i64 = conn
        .query_row("SELECT COUNT(*) FROM chunks", [], |row| row.get(0))
        .unwrap();
    // "Keeps newer rows" must hold for rollups too: an over-eager purge
    // (e.g. an always-true delete predicate) would zero these but still
    // satisfy every expired==0 and stats>0 assertion above/below.
    let retained_rollups: Vec<i64> = [(1, 60_000), (2, 900_000), (3, 3_600_000)]
        .into_iter()
        .map(|(tier, width): (i64, i64)| {
            conn.query_row(
                "SELECT COUNT(*) FROM rollups WHERE tier = ?1 AND start_ms + ?2 > 0",
                rusqlite::params![tier, width],
                |row| row.get(0),
            )
            .unwrap()
        })
        .collect();

    assert_eq!(expired, 0);
    assert!(retained > 0);
    // 4h of 5s data fills every bucket; TTLs of 3h/2h/1h leave exactly
    // 180 x 1m, 8 x 15m, and 1 x 1h unexpired rows.
    assert_eq!(retained_rollups, vec![180, 8, 1]);
    assert!(stats.raw_chunks > 0);
    assert!(stats.tier1_rollups > 0);
    assert!(stats.tier2_rollups > 0);
    assert!(stats.tier3_rollups > 0);
}

#[test]
fn tail_same_timestamp_dedup_keeps_last_written_value() {
    let (_dir, storage) = open_tmp();
    write_series(&storage, "n1", "m", SeriesType::Gauge, &[(1_000, 1.0)]);
    write_series(&storage, "n1", "m", SeriesType::Gauge, &[(1_000, 2.0)]);

    let frames = storage
        .range_query(&params("m", "n1", 0, 2_000, 0, Agg::Raw))
        .unwrap();

    assert_eq!(
        frames[0].points,
        vec![Point {
            ts_ms: 1_000,
            value: 2.0,
        }]
    );
}

fn log_row(ts_ms: i64, severity: i32, body: &str) -> LogRow {
    LogRow {
        ts_ms,
        severity,
        body: body.into(),
        attrs_json: r#"{"source":"test"}"#.into(),
    }
}

#[test]
fn query_logs_filters_severity_and_contains_case_insensitively() {
    let (_dir, storage) = open_tmp();
    storage
        .write_logs(
            "n1",
            vec![
                log_row(1_000, 5, "startup complete"),
                log_row(2_000, 9, "Disk ERROR detected"),
                log_row(3_000, 13, "unrelated failure"),
            ],
        )
        .unwrap();

    let rows = storage.query_logs("n1", 0, 4_000, 9, "error", 100).unwrap();

    assert_eq!(rows, vec![log_row(2_000, 9, "Disk ERROR detected")]);
}

// The agent's logs WAL replays batches at-least-once (plan M2.C); the
// Interaction contract relies on storage-side dedup so replay can't
// double-store.
#[test]
fn replaying_a_log_batch_into_the_tail_stores_and_returns_it_once() {
    let (_dir, storage) = open_tmp();
    let batch = vec![
        log_row(1_000, 9, "boot complete"),
        log_row(2_000, 13, "disk warning"),
    ];

    storage.write_logs("n1", batch.clone()).unwrap();
    storage.write_logs("n1", batch.clone()).unwrap();

    let rows = storage.query_logs("n1", 0, 10_000, 0, "", 100).unwrap();
    assert_eq!(
        rows,
        vec![
            log_row(2_000, 13, "disk warning"),
            log_row(1_000, 9, "boot complete"),
        ]
    );
}

#[test]
fn replaying_a_log_batch_that_already_sealed_into_a_chunk_does_not_duplicate() {
    let (_dir, storage) = open_tmp();
    let batch: Vec<LogRow> = (0..512)
        .map(|index| log_row(index, 9, &format!("record {index}")))
        .collect();

    // First write seals the whole batch into a chunk; the replay arrives
    // with an empty tail and must merge-dedup against that chunk.
    storage.write_logs("n1", batch.clone()).unwrap();
    storage.write_logs("n1", batch.clone()).unwrap();
    storage.flush().unwrap();

    let rows = storage.query_logs("n1", 0, 1_000, 0, "", 2_000).unwrap();
    assert_eq!(rows.len(), 512);
}

// Every other severity test pairs min_severity with a contains filter whose
// matches coincide with it; identical bodies isolate the severity predicate
// so an inverted/deleted comparison cannot hide behind contains.
#[test]
fn min_severity_alone_excludes_every_lower_severity_row() {
    let (_dir, storage) = open_tmp();
    storage
        .write_logs(
            "n1",
            vec![
                log_row(1_000, 5, "same body"),
                log_row(2_000, 9, "same body"),
                log_row(3_000, 13, "same body"),
            ],
        )
        .unwrap();

    let rows = storage.query_logs("n1", 0, 10_000, 13, "", 100).unwrap();

    assert_eq!(rows, vec![log_row(3_000, 13, "same body")]);
}

#[test]
fn write_logs_multi_stores_every_node_of_one_request() {
    let (_dir, storage) = open_tmp();

    storage
        .write_logs_multi(vec![
            ("n1".to_owned(), vec![log_row(1_000, 9, "from n1")]),
            ("n2".to_owned(), vec![log_row(2_000, 9, "from n2")]),
        ])
        .unwrap();

    assert_eq!(
        storage.query_logs("n1", 0, 10_000, 0, "", 10).unwrap(),
        vec![log_row(1_000, 9, "from n1")]
    );
    assert_eq!(
        storage.query_logs("n2", 0, 10_000, 0, "", 10).unwrap(),
        vec![log_row(2_000, 9, "from n2")]
    );
}

// Spec section 8: a rejected request must never partial-write. A bad node id
// anywhere in the request must leave every other node's rows unstored.
#[test]
fn write_logs_multi_with_an_invalid_node_id_stores_nothing() {
    let (_dir, storage) = open_tmp();

    let error = storage
        .write_logs_multi(vec![
            ("n1".to_owned(), vec![log_row(1_000, 9, "valid batch")]),
            (String::new(), vec![log_row(2_000, 9, "invalid batch")]),
        ])
        .unwrap_err();

    assert!(matches!(error, StorageError::InvalidParams(_)));
    assert_eq!(storage.query_logs("n1", 0, 10_000, 0, "", 10).unwrap(), []);
}

#[test]
fn query_logs_returns_newest_first_and_honors_limit() {
    let (_dir, storage) = open_tmp();
    storage
        .write_logs(
            "n1",
            vec![
                log_row(2_000, 9, "second"),
                log_row(1_000, 9, "first"),
                log_row(3_000, 9, "third"),
            ],
        )
        .unwrap();

    let rows = storage.query_logs("n1", 0, 4_000, 0, "", 2).unwrap();

    assert_eq!(
        rows,
        vec![log_row(3_000, 9, "third"), log_row(2_000, 9, "second")]
    );
}

#[test]
fn aged_log_tail_seals_on_materialize_tick_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    {
        let storage = SqliteStorage::open(&path).unwrap();
        storage
            .write_logs("n1", vec![log_row(1_000, 9, "persist me")])
            .unwrap();
        let future_tick_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            + 60_000;
        storage.materialize_rollups(future_tick_ms).unwrap();
    }

    let reopened = SqliteStorage::open(&path).unwrap();
    let rows = reopened.query_logs("n1", 0, 100_000, 0, "", 100).unwrap();

    assert_eq!(rows, vec![log_row(1_000, 9, "persist me")]);
}

#[test]
fn full_log_tail_seals_at_five_hundred_twelve_records_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pulse.sqlite");
    {
        let storage = SqliteStorage::open(&path).unwrap();
        let rows = (0..512)
            .map(|index| log_row(index, 9, &format!("record {index}")))
            .collect();
        storage.write_logs("n1", rows).unwrap();
    }

    let reopened = SqliteStorage::open(&path).unwrap();
    let rows = reopened.query_logs("n1", 0, 1_000, 0, "", 1_000).unwrap();

    assert_eq!(rows.len(), 512);
}

#[test]
fn purge_removes_expired_log_chunks_and_keeps_newer_chunks() {
    let (_dir, storage) = open_tmp();
    storage
        .write_logs("n1", vec![log_row(1_000, 9, "old")])
        .unwrap();
    storage.flush().unwrap();
    storage
        .write_logs("n1", vec![log_row(20_000, 9, "new")])
        .unwrap();
    storage.flush().unwrap();
    let policy = RetentionPolicy {
        raw_ttl_ms: 100_000,
        tier1_ttl_ms: 100_000,
        tier2_ttl_ms: 100_000,
        tier3_ttl_ms: 100_000,
        logs_ttl_ms: 10_000,
    };

    let stats = storage.purge(25_000, &policy).unwrap();
    let rows = storage.query_logs("n1", 0, 30_000, 0, "", 100).unwrap();

    assert_eq!(stats.log_chunks, 1);
    assert_eq!(rows, vec![log_row(20_000, 9, "new")]);
}
