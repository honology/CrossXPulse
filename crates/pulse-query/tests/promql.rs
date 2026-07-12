//! Conformance tests for the scoped PromQL executor: selector matching
//! (incl. anchored regexes and quoted UTF-8 names), lookback edges, rate
//! equivalence with the native RangeQuery RATE path, aggregation grouping,
//! and the hard guarantee that unsupported constructs error instead of
//! returning silently-wrong results.

use std::sync::Arc;

use pulse_model::{Labels, Point, SeriesKey, SeriesPoints, SeriesType};
use pulse_query::promql::{
    LOOKBACK_MS, PromInstant, PromValue, PromqlEngine, PromqlError, SeriesSelector,
};
use pulse_storage::{Agg, RangeParams, SqliteStorage, Storage, StorageError};

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn write_series(
    storage: &SqliteStorage,
    metric: &str,
    lbls: Labels,
    kind: SeriesType,
    points: &[(i64, f64)],
) {
    storage
        .write(vec![SeriesPoints {
            key: SeriesKey {
                metric: metric.into(),
                labels: lbls,
            },
            r#type: kind,
            points: points
                .iter()
                .map(|&(ts_ms, value)| Point { ts_ms, value })
                .collect(),
        }])
        .expect("seed write");
}

/// Storage seeded with one gauge (two nodes), one cumulative counter (two
/// directions, transmit has a reset), and two regex-bait gauges.
fn seeded_engine() -> (tempfile::TempDir, PromqlEngine<SqliteStorage>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = SqliteStorage::open(&dir.path().join("pulse.sqlite")).expect("open");

    // Gauge samples every 5s, offset +1s from bucket edges so no sample
    // lands exactly on a window boundary.
    let cpu: Vec<(i64, f64)> = (0..40)
        .map(|i| (1_000 + i * 5_000, i as f64 * 0.01))
        .collect();
    write_series(
        &storage,
        "system.cpu.utilization",
        labels(&[("crossx.node.id", "n1"), ("host.name", "box1")]),
        SeriesType::Gauge,
        &cpu,
    );
    let cpu2: Vec<(i64, f64)> = (0..40).map(|i| (1_000 + i * 5_000, 0.5)).collect();
    write_series(
        &storage,
        "system.cpu.utilization",
        labels(&[("crossx.node.id", "n2")]),
        SeriesType::Gauge,
        &cpu2,
    );

    // Cumulative counter: transmit grows by 100/tick then resets at t=101s.
    let mut transmit: Vec<(i64, f64)> = (0..20)
        .map(|i| (1_000 + i * 5_000, i as f64 * 100.0))
        .collect();
    transmit.push((101_000, 30.0)); // reset: counter restarted
    transmit.push((106_000, 130.0));
    write_series(
        &storage,
        "system.network.io",
        labels(&[("crossx.node.id", "n1"), ("direction", "transmit")]),
        SeriesType::CumulativeSum,
        &transmit,
    );
    let receive: Vec<(i64, f64)> = (0..25)
        .map(|i| (1_000 + i * 5_000, i as f64 * 40.0))
        .collect();
    write_series(
        &storage,
        "system.network.io",
        labels(&[("crossx.node.id", "n1"), ("direction", "receive")]),
        SeriesType::CumulativeSum,
        &receive,
    );

    // Regex-anchoring bait: two label values sharing a prefix.
    write_series(
        &storage,
        "m.gauge",
        labels(&[("state", "idle")]),
        SeriesType::Gauge,
        &[(10_000, 1.0)],
    );
    write_series(
        &storage,
        "m.gauge",
        labels(&[("state", "idleish")]),
        SeriesType::Gauge,
        &[(10_000, 2.0)],
    );

    let engine = PromqlEngine::new(Arc::new(storage));
    (dir, engine)
}

fn expect_vector(value: PromValue) -> Vec<PromInstant> {
    match value {
        PromValue::Vector(v) => v,
        other => panic!("expected vector result, got {other:?}"),
    }
}

#[test]
fn quoted_utf8_selector_returns_latest_sample_within_lookback() {
    let (_dir, engine) = seeded_engine();
    let t_ms = 200_000;
    let vector = expect_vector(
        engine
            .instant(r#"{"system.cpu.utilization", "crossx.node.id"="n1"}"#, t_ms)
            .expect("instant query"),
    );
    assert_eq!(vector.len(), 1);
    let item = &vector[0];
    assert_eq!(
        item.labels.get("__name__").map(String::as_str),
        Some("system.cpu.utilization")
    );
    assert_eq!(
        item.labels.get("crossx.node.id").map(String::as_str),
        Some("n1")
    );
    // Latest sample at or before 200s is t=196s (i=39), value 0.39.
    assert_eq!(
        item.sample.ts_ms, t_ms,
        "vector samples carry the eval time"
    );
    assert!((item.sample.value - 0.39).abs() < 1e-12);
}

#[test]
fn regex_matcher_is_fully_anchored_like_prometheus() {
    let (_dir, engine) = seeded_engine();
    let exact = expect_vector(
        engine
            .instant(r#"{"m.gauge", state=~"idle"}"#, 20_000)
            .expect("anchored regex query"),
    );
    assert_eq!(exact.len(), 1, "'idle' must not match 'idleish'");
    assert_eq!(
        exact[0].labels.get("state").map(String::as_str),
        Some("idle")
    );

    let prefix = expect_vector(
        engine
            .instant(r#"{"m.gauge", state=~"idle.*"}"#, 20_000)
            .expect("prefix regex query"),
    );
    assert_eq!(prefix.len(), 2, "'idle.*' matches both states");
}

#[test]
fn not_equal_matcher_treats_missing_label_as_empty_string() {
    let (_dir, engine) = seeded_engine();
    // Neither m.gauge series carries 'direction', so direction!="transmit"
    // matches both ("" != "transmit").
    let vector = expect_vector(
        engine
            .instant(r#"{"m.gauge", direction!="transmit"}"#, 20_000)
            .expect("not-equal query"),
    );
    assert_eq!(vector.len(), 2);
}

#[test]
fn lookback_includes_sample_just_inside_window_and_excludes_boundary() {
    let (_dir, engine) = seeded_engine();
    let last_sample_ts = 10_000; // m.gauge samples
    // At t = ts + LOOKBACK the window is (ts, t]: the sample sits exactly on
    // the open end and must be excluded.
    let at_boundary = expect_vector(
        engine
            .instant(r#"{"m.gauge", state="idle"}"#, last_sample_ts + LOOKBACK_MS)
            .expect("boundary query"),
    );
    assert!(
        at_boundary.is_empty(),
        "sample exactly lookback ago is stale"
    );

    let just_inside = expect_vector(
        engine
            .instant(
                r#"{"m.gauge", state="idle"}"#,
                last_sample_ts + LOOKBACK_MS - 1,
            )
            .expect("just-inside query"),
    );
    assert_eq!(just_inside.len(), 1);
}

#[test]
fn aligned_rate_matches_native_range_query_rate() {
    let (_dir, engine) = seeded_engine();
    let (start_ms, end_ms, step_ms) = (60_000, 240_000, 60_000);

    let matrix = engine
        .range(
            r#"rate({"system.network.io", direction="receive"}[1m])"#,
            start_ms,
            end_ms,
            step_ms,
        )
        .expect("promql range rate");
    assert_eq!(matrix.series.len(), 1);

    let native = engine
        .storage()
        .range_query(&RangeParams {
            metric: "system.network.io".into(),
            label_matchers: labels(&[("crossx.node.id", "n1"), ("direction", "receive")]),
            start_ms: start_ms - step_ms,
            end_ms,
            step_ms,
            agg: Agg::Rate,
        })
        .expect("native rate");
    assert_eq!(native.len(), 1);

    let promql: Vec<(i64, f64)> = matrix.series[0]
        .samples
        .iter()
        .map(|s| (s.ts_ms, s.value))
        .collect();
    let expected: Vec<(i64, f64)> = native[0]
        .points
        .iter()
        .map(|p| (p.ts_ms + step_ms, p.value))
        .collect();
    assert_eq!(
        promql, expected,
        "delegated rate must equal the native path"
    );
    assert!(!promql.is_empty());
}

#[test]
fn unaligned_rate_is_reset_aware_and_seeded_like_the_native_path() {
    let (_dir, engine) = seeded_engine();
    // Window (76s, 106s] over transmit: samples 81s=1600, 86s=1700, 91s=1800,
    // 96s=1900, 101s=30 (reset), 106s=130. Seed = 76s=1500.
    // Deltas: 100+100+100+100 + 30 (reset contributes new value) + 100 = 530.
    // Rate = 530 / 30s.
    let vector = expect_vector(
        engine
            .instant(
                r#"rate({"system.network.io", direction="transmit"}[30s])"#,
                106_000,
            )
            .expect("instant rate"),
    );
    assert_eq!(vector.len(), 1);
    assert!(
        (vector[0].sample.value - 530.0 / 30.0).abs() < 1e-9,
        "got {}",
        vector[0].sample.value
    );
    assert!(
        !vector[0].labels.contains_key("__name__"),
        "rate() must drop the metric name"
    );
}

#[test]
fn irate_uses_only_the_last_two_samples_of_the_window() {
    let (_dir, engine) = seeded_engine();
    // Window (46s, 106s] on transmit; last two samples: 101s=30, 106s=130.
    // Delta 100 over 5s.
    let vector = expect_vector(
        engine
            .instant(
                r#"irate({"system.network.io", direction="transmit"}[1m])"#,
                106_000,
            )
            .expect("instant irate"),
    );
    assert_eq!(vector.len(), 1);
    assert!((vector[0].sample.value - 20.0).abs() < 1e-9);
}

#[test]
fn over_time_functions_fold_the_window_samples() {
    let (_dir, engine) = seeded_engine();
    // Window (181s, 201s] on cpu n1: samples 186s=0.37, 191s=0.38, 196s=0.39
    // (the series ends at 196s).
    let cases = [
        ("avg_over_time", (0.37 + 0.38 + 0.39) / 3.0),
        ("min_over_time", 0.37),
        ("max_over_time", 0.39),
        ("sum_over_time", 0.37 + 0.38 + 0.39),
    ];
    for (func, expected) in cases {
        let query = format!(r#"{func}({{"system.cpu.utilization", "crossx.node.id"="n1"}}[20s])"#);
        let vector = expect_vector(engine.instant(&query, 201_000).expect("over_time query"));
        assert_eq!(vector.len(), 1, "{func}");
        assert!(
            (vector[0].sample.value - expected).abs() < 1e-9,
            "{func}: got {} want {expected}",
            vector[0].sample.value
        );
    }
}

#[test]
fn empty_range_window_omits_the_series() {
    let (_dir, engine) = seeded_engine();
    // m.gauge only has samples at 10s; a (60s, 80s] window is empty.
    let vector = expect_vector(
        engine
            .instant(r#"avg_over_time({"m.gauge", state="idle"}[20s])"#, 80_000)
            .expect("empty window query"),
    );
    assert!(vector.is_empty());
}

#[test]
fn sum_by_groups_on_the_listed_label_only() {
    let (_dir, engine) = seeded_engine();
    let vector = expect_vector(
        engine
            .instant(
                r#"sum by ("crossx.node.id") ({"system.network.io"})"#,
                101_000,
            )
            .expect("sum by query"),
    );
    // Both directions collapse into one n1 group: transmit@101s=30 +
    // receive@101s=800 (latest <=101s is 96s? receive samples: 1s..121s by
    // 5s, value i*40; latest <= 101s is 101s=i20 -> 800).
    assert_eq!(vector.len(), 1);
    assert_eq!(
        vector[0].labels,
        labels(&[("crossx.node.id", "n1")]),
        "group key keeps only the by() label"
    );
    assert!((vector[0].sample.value - 830.0).abs() < 1e-9);
}

#[test]
fn bare_sum_collapses_everything_into_one_empty_labelset() {
    let (_dir, engine) = seeded_engine();
    let vector = expect_vector(
        engine
            .instant(r#"sum({"m.gauge"})"#, 20_000)
            .expect("bare sum"),
    );
    assert_eq!(vector.len(), 1);
    assert!(vector[0].labels.is_empty());
    assert!((vector[0].sample.value - 3.0).abs() < 1e-12);
}

#[test]
fn avg_without_drops_listed_labels_and_metric_name() {
    let (_dir, engine) = seeded_engine();
    let vector = expect_vector(
        engine
            .instant(r#"avg without (state) ({"m.gauge"})"#, 20_000)
            .expect("avg without"),
    );
    assert_eq!(vector.len(), 1);
    assert!(vector[0].labels.is_empty());
    assert!((vector[0].sample.value - 1.5).abs() < 1e-12);
}

#[test]
fn min_and_max_aggregations_fold_grouped_values() {
    let (_dir, engine) = seeded_engine();
    let min = expect_vector(engine.instant(r#"min({"m.gauge"})"#, 20_000).expect("min"));
    let max = expect_vector(engine.instant(r#"max({"m.gauge"})"#, 20_000).expect("max"));
    assert!((min[0].sample.value - 1.0).abs() < 1e-12);
    assert!((max[0].sample.value - 2.0).abs() < 1e-12);
}

#[test]
fn scalar_literal_evaluates_as_scalar_and_range_matrix() {
    let (_dir, engine) = seeded_engine();
    match engine.instant("1.5", 42_000).expect("scalar instant") {
        PromValue::Scalar(sample) => {
            assert_eq!(sample.ts_ms, 42_000);
            assert!((sample.value - 1.5).abs() < f64::EPSILON);
        }
        other => panic!("expected scalar, got {other:?}"),
    }

    let matrix = engine.range("2", 0, 30_000, 10_000).expect("scalar range");
    assert_eq!(matrix.series.len(), 1);
    assert!(matrix.series[0].labels.is_empty());
    let ts: Vec<i64> = matrix.series[0].samples.iter().map(|s| s.ts_ms).collect();
    assert_eq!(ts, vec![0, 10_000, 20_000, 30_000], "grid is end-inclusive");
}

#[test]
fn unsupported_constructs_all_return_unsupported_never_a_value() {
    let (_dir, engine) = seeded_engine();
    let cases = [
        "{\"m.gauge\"} + {\"m.gauge\"}",          // binary op
        "{\"m.gauge\"}[5m:1m]",                   // subquery
        "histogram_quantile(0.9, {\"m.gauge\"})", // histogram fn
        "{\"m.gauge\"} offset 5m",                // offset
        "{\"m.gauge\"} @ 1609746000",             // @ modifier
        "-{\"m.gauge\"}",                         // unary
        "{\"m.gauge\" or \"m.other\"}",           // or matchers
        "topk(3, {\"m.gauge\"})",                 // unsupported aggregator
        "count({\"m.gauge\"})",                   // unsupported aggregator
        "abs({\"m.gauge\"})",                     // unsupported function
        "{\"m.gauge\"}[5m]",                      // top-level range selector
        "rate({\"m.gauge\"}[5m] offset 5m)",      // offset inside range selector
    ];
    for query in cases {
        let err = engine
            .instant(query, 20_000)
            .expect_err(&format!("'{query}' must be rejected"));
        assert!(
            matches!(err, PromqlError::Unsupported(_)),
            "'{query}' must be Unsupported, got {err:?}"
        );
    }
}

#[test]
fn rate_on_a_gauge_errors_instead_of_returning_a_wrong_result() {
    let (_dir, engine) = seeded_engine();
    let err = engine
        .instant(r#"rate({"m.gauge", state="idle"}[1m])"#, 20_000)
        .expect_err("rate over a gauge must fail");
    assert!(
        matches!(
            err,
            PromqlError::Storage(StorageError::InvalidParams(ref msg)) if msg.contains("cumulative")
        ),
        "got {err:?}"
    );
}

#[test]
fn functions_dropping_metric_name_reject_colliding_labelsets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = SqliteStorage::open(&dir.path().join("pulse.sqlite")).expect("open");
    for metric in ["m.a", "m.b"] {
        write_series(
            &storage,
            metric,
            labels(&[("x", "1")]),
            SeriesType::Gauge,
            &[(10_000, 1.0)],
        );
    }
    let engine = PromqlEngine::new(Arc::new(storage));
    let err = engine
        .instant(r#"sum_over_time({__name__=~"m\\.[ab]"}[1m])"#, 20_000)
        .expect_err("colliding labelsets after name drop must fail");
    assert!(matches!(err, PromqlError::Unsupported(_)), "got {err:?}");
}

#[test]
fn range_parameters_are_validated() {
    let (_dir, engine) = seeded_engine();
    for (start, end, step) in [(0, 60_000, 0), (0, 60_000, -5), (60_000, 0, 5_000)] {
        let err = engine
            .range(r#"{"m.gauge"}"#, start, end, step)
            .expect_err("invalid range params");
        assert!(matches!(err, PromqlError::Parse(_)), "got {err:?}");
    }
    let err = engine
        .range(r#"{"m.gauge"}"#, 0, 12_000_000, 1_000)
        .expect_err("too many points");
    assert!(matches!(err, PromqlError::Parse(_)));
}

#[test]
fn selector_that_matches_everything_is_rejected() {
    let (_dir, engine) = seeded_engine();
    let err = engine
        .instant(r#"{state=~".*"}"#, 20_000)
        .expect_err("match-all selector");
    assert!(matches!(err, PromqlError::Parse(_)), "got {err:?}");
}

#[test]
fn malformed_promql_is_a_parse_error() {
    let (_dir, engine) = seeded_engine();
    let err = engine.instant("rate(", 20_000).expect_err("syntax error");
    assert!(matches!(err, PromqlError::Parse(_)), "got {err:?}");
}

#[test]
fn series_selector_matches_utf8_names_and_missing_labels() {
    let selector =
        SeriesSelector::parse(r#"{"system.cpu.utilization", foo!="bar"}"#).expect("parse selector");
    assert!(selector.matches(&SeriesKey {
        metric: "system.cpu.utilization".into(),
        labels: labels(&[("crossx.node.id", "n1")]),
    }));
    assert!(!selector.matches(&SeriesKey {
        metric: "system.memory.usage".into(),
        labels: labels(&[("crossx.node.id", "n1")]),
    }));

    let err = SeriesSelector::parse("rate(foo[1m])").expect_err("not a selector");
    assert!(matches!(err, PromqlError::Parse(_)));
}

#[test]
fn range_query_over_gauge_returns_per_step_lookback_samples() {
    let (_dir, engine) = seeded_engine();
    let matrix = engine
        .range(
            r#"{"system.cpu.utilization", "crossx.node.id"="n2"}"#,
            60_000,
            120_000,
            30_000,
        )
        .expect("gauge range query");
    assert_eq!(matrix.series.len(), 1);
    let samples = &matrix.series[0].samples;
    assert_eq!(samples.len(), 3, "one sample per grid step");
    assert!(samples.iter().all(|s| (s.value - 0.5).abs() < 1e-12));
    assert_eq!(
        samples.iter().map(|s| s.ts_ms).collect::<Vec<_>>(),
        vec![60_000, 90_000, 120_000]
    );
}
