//! Scoped PromQL executor over the storage trait (plan M4, locked decision 6).
//!
//! Supported: instant + range evaluation; vector selectors with `=`, `!=`,
//! `=~`, `!~` matchers (regexes fully anchored, Prometheus-style); range
//! selectors as arguments to `rate`, `irate`, `avg_over_time`,
//! `min_over_time`, `max_over_time`, `sum_over_time`; aggregation operators
//! `sum`, `avg`, `min`, `max` with `by (...)` / `without (...)`; scalar
//! literals; UTF-8 quoted metric/label names (`{"system.cpu.utilization"}`).
//!
//! Everything else (binary ops, subqueries, histogram functions, `offset`,
//! `@`, other functions/aggregators) returns [`PromqlError::Unsupported`] —
//! never a silently-wrong result.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use promql_parser::label::{METRIC_NAME, MatchOp, Matcher};
use promql_parser::parser::{Call, Expr, LabelModifier, MatrixSelector, VectorSelector, token};
use pulse_model::{Labels, Point, SeriesKey, SeriesType};
use pulse_storage::{Agg, RangeParams, Storage, StorageError};

/// Instant-vector lookback: a selector at time `t` picks the most recent
/// sample with `t - 5m < ts <= t` (Prometheus lookback delta).
pub const LOOKBACK_MS: i64 = 300_000;

// `rate` seeds each window with the last sample at or before the window
// start; the raw-sample path bounds that backward search to one lookback
// before the earliest window (the delegated path seeds exactly like the
// native RangeQuery RATE, via SQL).
const RATE_SEED_LOOKBACK_MS: i64 = LOOKBACK_MS;

/// Range queries are capped like Prometheus: at most 11k evaluation steps.
pub const MAX_RANGE_POINTS: i64 = 11_000;

/// Errors from parsing or evaluating a PromQL expression.
#[derive(Debug, thiserror::Error)]
pub enum PromqlError {
    /// The expression parses but uses constructs outside the scoped subset.
    /// Maps to HTTP 422 at the API layer.
    #[error("unsupported expression: {0}")]
    Unsupported(String),
    /// The expression (or its parameters) is malformed. Maps to HTTP 400.
    #[error("{0}")]
    Parse(String),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// One evaluated sample. `ts_ms` is the evaluation timestamp.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PromSample {
    pub ts_ms: i64,
    pub value: f64,
}

/// One instant-vector element: label set (including `__name__` for bare
/// selectors) plus its sample.
#[derive(Debug, Clone, PartialEq)]
pub struct PromInstant {
    pub labels: Labels,
    pub sample: PromSample,
}

/// Result of an instant query.
#[derive(Debug, Clone, PartialEq)]
pub enum PromValue {
    Scalar(PromSample),
    Vector(Vec<PromInstant>),
}

/// One series of a range-query result.
#[derive(Debug, Clone, PartialEq)]
pub struct PromRangeSeries {
    pub labels: Labels,
    pub samples: Vec<PromSample>,
}

/// Result of a range query, sorted by label set.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PromMatrix {
    pub series: Vec<PromRangeSeries>,
}

/// A parsed bare vector selector, used by the `/api/v1/series` family to
/// match against the series table in Rust.
#[derive(Debug, Clone)]
pub struct SeriesSelector {
    matchers: Vec<Matcher>,
}

impl SeriesSelector {
    /// Parse `input` as a plain vector selector (no functions, no
    /// modifiers).
    pub fn parse(input: &str) -> Result<Self, PromqlError> {
        let expr = promql_parser::parser::parse(input).map_err(PromqlError::Parse)?;
        match expr {
            Expr::VectorSelector(vs) => Ok(Self {
                matchers: effective_matchers(&vs)?,
            }),
            _ => Err(PromqlError::Parse(format!(
                "'{input}' is not a series selector"
            ))),
        }
    }

    /// Whether the selector matches the series identity. A matcher on a
    /// label the series does not carry tests against the empty string,
    /// like Prometheus.
    pub fn matches(&self, key: &SeriesKey) -> bool {
        matchers_match(&self.matchers, key)
    }
}

/// PromQL executor over a storage engine.
pub struct PromqlEngine<S: Storage> {
    storage: Arc<S>,
}

impl<S: Storage> PromqlEngine<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self { storage }
    }

    /// The underlying storage handle.
    pub fn storage(&self) -> &Arc<S> {
        &self.storage
    }

    /// Evaluate `query` at one instant. Returns a scalar for number
    /// literals and a vector for everything else in the subset.
    pub fn instant(&self, query: &str, t_ms: i64) -> Result<PromValue, PromqlError> {
        let expr = promql_parser::parser::parse(query).map_err(PromqlError::Parse)?;
        let node = self.build(&expr, t_ms, t_ms, None)?;
        match eval(&node, t_ms)? {
            Value::Scalar(value) => Ok(PromValue::Scalar(PromSample { ts_ms: t_ms, value })),
            Value::Vector(samples) => Ok(PromValue::Vector(
                samples
                    .into_iter()
                    .map(|(labels, value)| PromInstant {
                        labels,
                        sample: PromSample { ts_ms: t_ms, value },
                    })
                    .collect(),
            )),
        }
    }

    /// Evaluate `query` at every step of the `[start_ms, end_ms]` grid
    /// (both ends inclusive, Prometheus-style).
    pub fn range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<PromMatrix, PromqlError> {
        if step_ms <= 0 {
            return Err(PromqlError::Parse(
                "zero or negative query resolution step widths are not accepted".into(),
            ));
        }
        if end_ms < start_ms {
            return Err(PromqlError::Parse(
                "end timestamp must not be before start timestamp".into(),
            ));
        }
        if (end_ms - start_ms) / step_ms + 1 > MAX_RANGE_POINTS {
            return Err(PromqlError::Parse(format!(
                "exceeded maximum resolution of {MAX_RANGE_POINTS} points per timeseries"
            )));
        }
        let expr = promql_parser::parser::parse(query).map_err(PromqlError::Parse)?;
        let node = self.build(&expr, start_ms, end_ms, Some(step_ms))?;

        let mut acc: BTreeMap<Labels, Vec<PromSample>> = BTreeMap::new();
        let mut t_ms = start_ms;
        while t_ms <= end_ms {
            match eval(&node, t_ms)? {
                Value::Scalar(value) => acc
                    .entry(Labels::new())
                    .or_default()
                    .push(PromSample { ts_ms: t_ms, value }),
                Value::Vector(samples) => {
                    for (labels, value) in samples {
                        acc.entry(labels)
                            .or_default()
                            .push(PromSample { ts_ms: t_ms, value });
                    }
                }
            }
            t_ms += step_ms;
        }
        Ok(PromMatrix {
            series: acc
                .into_iter()
                .map(|(labels, samples)| PromRangeSeries { labels, samples })
                .collect(),
        })
    }

    /// Compile the AST into an evaluation tree, rejecting everything
    /// outside the subset and prefetching each selector's raw samples once
    /// for the whole `[start_ms, end_ms]` evaluation window.
    fn build(
        &self,
        expr: &Expr,
        start_ms: i64,
        end_ms: i64,
        step_ms: Option<i64>,
    ) -> Result<Node, PromqlError> {
        match expr {
            Expr::NumberLiteral(n) => Ok(Node::Number(n.val)),
            Expr::Paren(p) => self.build(&p.expr, start_ms, end_ms, step_ms),
            Expr::VectorSelector(vs) => {
                let matchers = effective_matchers(vs)?;
                let series = self.fetch(&matchers, start_ms - LOOKBACK_MS, end_ms)?;
                Ok(Node::Selector(SelectorNode { series }))
            }
            Expr::Call(call) => self.build_call(call, start_ms, end_ms, step_ms),
            Expr::Aggregate(agg) => {
                let op = match agg.op.id() {
                    id if id == token::T_SUM => AggOp::Sum,
                    id if id == token::T_AVG => AggOp::Avg,
                    id if id == token::T_MIN => AggOp::Min,
                    id if id == token::T_MAX => AggOp::Max,
                    _ => {
                        return Err(PromqlError::Unsupported(format!(
                            "aggregation operator '{}' is not supported",
                            agg.op
                        )));
                    }
                };
                if agg.param.is_some() {
                    return Err(PromqlError::Unsupported(format!(
                        "aggregation parameters are not supported in '{agg}'"
                    )));
                }
                let grouping = match &agg.modifier {
                    // Bare `sum(x)` groups everything into one series.
                    None => Grouping::By(BTreeSet::new()),
                    Some(LabelModifier::Include(labels)) => {
                        Grouping::By(labels.labels.iter().cloned().collect())
                    }
                    Some(LabelModifier::Exclude(labels)) => {
                        Grouping::Without(labels.labels.iter().cloned().collect())
                    }
                };
                Ok(Node::Aggregate {
                    op,
                    grouping,
                    input: Box::new(self.build(&agg.expr, start_ms, end_ms, step_ms)?),
                })
            }
            Expr::MatrixSelector(_) => Err(PromqlError::Unsupported(
                "range selectors are only supported as an argument to \
                 rate/irate/*_over_time"
                    .into(),
            )),
            Expr::Binary(_) => Err(PromqlError::Unsupported(
                "binary expressions are not supported".into(),
            )),
            Expr::Subquery(_) => Err(PromqlError::Unsupported(
                "subqueries are not supported".into(),
            )),
            Expr::Unary(_) => Err(PromqlError::Unsupported(
                "unary expressions are not supported".into(),
            )),
            Expr::StringLiteral(_) => Err(PromqlError::Unsupported(
                "string literals are not supported".into(),
            )),
            Expr::Extension(_) => Err(PromqlError::Unsupported(
                "extension expressions are not supported".into(),
            )),
        }
    }

    fn build_call(
        &self,
        call: &Call,
        start_ms: i64,
        end_ms: i64,
        step_ms: Option<i64>,
    ) -> Result<Node, PromqlError> {
        let func = match call.func.name {
            "rate" => RangeFunc::Rate,
            "irate" => RangeFunc::Irate,
            "avg_over_time" => RangeFunc::AvgOverTime,
            "min_over_time" => RangeFunc::MinOverTime,
            "max_over_time" => RangeFunc::MaxOverTime,
            "sum_over_time" => RangeFunc::SumOverTime,
            other => {
                return Err(PromqlError::Unsupported(format!(
                    "function '{other}' is not supported"
                )));
            }
        };
        if call.args.len() != 1 {
            return Err(PromqlError::Parse(format!(
                "'{}' expects exactly one range-vector argument",
                call.func.name
            )));
        }
        let arg = call
            .args
            .first()
            .ok_or_else(|| PromqlError::Parse("missing function argument".into()))?;
        let matrix = unwrap_matrix_selector(&arg).ok_or_else(|| {
            PromqlError::Unsupported(format!(
                "'{}' requires a plain range selector argument (e.g. metric[5m])",
                call.func.name
            ))
        })?;
        let window_ms = i64::try_from(matrix.range.as_millis())
            .map_err(|_| PromqlError::Parse("range selector duration out of range".into()))?;
        if window_ms <= 0 {
            return Err(PromqlError::Parse(
                "range selector duration must be greater than zero".into(),
            ));
        }
        let matchers = effective_matchers(&matrix.vs)?;
        let seed_ms = match func {
            RangeFunc::Rate => RATE_SEED_LOOKBACK_MS,
            _ => 0,
        };
        let series = self.fetch(&matchers, start_ms - window_ms - seed_ms, end_ms)?;
        if matches!(func, RangeFunc::Rate | RangeFunc::Irate) {
            for entry in &series {
                if entry.kind != SeriesType::CumulativeSum {
                    return Err(PromqlError::Storage(StorageError::InvalidParams(format!(
                        "{}() requires a cumulative sum series, but '{}' is a gauge",
                        call.func.name, entry.key.metric
                    ))));
                }
            }
        }
        // Locked decision: where the rate window aligns with the query step,
        // delegate to the storage engine's native reset-aware RATE (which is
        // rollup-transparent); otherwise evaluate over the prefetched raw
        // samples below.
        let delegated = match (func, step_ms) {
            (RangeFunc::Rate, Some(step)) if step == window_ms => {
                Some(self.delegate_rate(&series, start_ms, end_ms, step)?)
            }
            _ => None,
        };
        Ok(Node::RangeFn {
            func,
            window_ms,
            selector: SelectorNode { series },
            delegated,
        })
    }

    /// Resolve series matching `matchers` and prefetch their raw points over
    /// `[fetch_start_ms, fetch_end_inclusive_ms]`.
    fn fetch(
        &self,
        matchers: &[Matcher],
        fetch_start_ms: i64,
        fetch_end_inclusive_ms: i64,
    ) -> Result<Vec<SeriesEntry>, PromqlError> {
        let mut out = Vec::new();
        for (key, kind) in self.storage.list_series_info(&Labels::new())? {
            if !matchers_match(matchers, &key) {
                continue;
            }
            // Querying with the full label set uniquely identifies this
            // series (plus any label-superset siblings, filtered below).
            let data = self.storage.range_query(&RangeParams {
                metric: key.metric.clone(),
                label_matchers: key.labels.clone(),
                start_ms: fetch_start_ms,
                // Storage windows are end-exclusive; PromQL windows close at
                // the evaluation timestamp, so include it.
                end_ms: fetch_end_inclusive_ms + 1,
                step_ms: 0,
                agg: Agg::Raw,
            })?;
            let points = data
                .into_iter()
                .find(|sd| sd.key == key)
                .map(|sd| sd.points)
                .unwrap_or_default();
            out.push(SeriesEntry { key, kind, points });
        }
        Ok(out)
    }

    /// Native-path rate for the aligned case: one storage RATE query per
    /// series, bucket timestamps shifted from bucket start to window end
    /// (the PromQL evaluation timestamp).
    fn delegate_rate(
        &self,
        series: &[SeriesEntry],
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<Vec<HashMap<i64, f64>>, PromqlError> {
        let mut out = Vec::with_capacity(series.len());
        for entry in series {
            let data = self.storage.range_query(&RangeParams {
                metric: entry.key.metric.clone(),
                label_matchers: entry.key.labels.clone(),
                start_ms: start_ms - step_ms,
                end_ms,
                step_ms,
                agg: Agg::Rate,
            })?;
            let mut by_eval_time = HashMap::new();
            if let Some(sd) = data.into_iter().find(|sd| sd.key == entry.key) {
                for point in sd.points {
                    by_eval_time.insert(point.ts_ms + step_ms, point.value);
                }
            }
            out.push(by_eval_time);
        }
        Ok(out)
    }
}

enum Node {
    Number(f64),
    Selector(SelectorNode),
    RangeFn {
        func: RangeFunc,
        window_ms: i64,
        selector: SelectorNode,
        /// Per-series `eval_ts -> rate` maps from the delegated native path.
        delegated: Option<Vec<HashMap<i64, f64>>>,
    },
    Aggregate {
        op: AggOp,
        grouping: Grouping,
        input: Box<Node>,
    },
}

struct SelectorNode {
    series: Vec<SeriesEntry>,
}

struct SeriesEntry {
    key: SeriesKey,
    kind: SeriesType,
    /// Raw samples over the prefetch window, ascending by timestamp.
    points: Vec<Point>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum RangeFunc {
    Rate,
    Irate,
    AvgOverTime,
    MinOverTime,
    MaxOverTime,
    SumOverTime,
}

#[derive(Debug, Clone, Copy)]
enum AggOp {
    Sum,
    Avg,
    Min,
    Max,
}

enum Grouping {
    By(BTreeSet<String>),
    Without(BTreeSet<String>),
}

enum Value {
    Scalar(f64),
    Vector(Vec<(Labels, f64)>),
}

fn eval(node: &Node, t_ms: i64) -> Result<Value, PromqlError> {
    match node {
        Node::Number(value) => Ok(Value::Scalar(*value)),
        Node::Selector(selector) => {
            let mut out = Vec::new();
            for entry in &selector.series {
                if let Some(point) = last_in_window(&entry.points, t_ms - LOOKBACK_MS, t_ms) {
                    let mut labels = entry.key.labels.clone();
                    labels.insert(METRIC_NAME.to_owned(), entry.key.metric.clone());
                    out.push((labels, point.value));
                }
            }
            Ok(Value::Vector(out))
        }
        Node::RangeFn {
            func,
            window_ms,
            selector,
            delegated,
        } => {
            let mut out = Vec::new();
            let mut seen = BTreeSet::new();
            for (index, entry) in selector.series.iter().enumerate() {
                let value = match delegated {
                    Some(maps) => maps.get(index).and_then(|map| map.get(&t_ms)).copied(),
                    None => eval_range_fn(*func, *window_ms, &entry.points, t_ms),
                };
                let Some(value) = value else {
                    continue;
                };
                // Function application drops __name__, so two series
                // differing only in metric would collide.
                if !seen.insert(entry.key.labels.clone()) {
                    return Err(PromqlError::Unsupported(
                        "result vector cannot contain metrics with the same labelset".into(),
                    ));
                }
                out.push((entry.key.labels.clone(), value));
            }
            Ok(Value::Vector(out))
        }
        Node::Aggregate {
            op,
            grouping,
            input,
        } => {
            let Value::Vector(samples) = eval(input, t_ms)? else {
                return Err(PromqlError::Parse(
                    "aggregation operators expect a vector argument".into(),
                ));
            };
            let mut groups: BTreeMap<Labels, Vec<f64>> = BTreeMap::new();
            for (labels, value) in samples {
                let key: Labels = match grouping {
                    Grouping::By(keep) => labels
                        .into_iter()
                        .filter(|(name, _)| keep.contains(name))
                        .collect(),
                    Grouping::Without(drop) => labels
                        .into_iter()
                        .filter(|(name, _)| !drop.contains(name) && name != METRIC_NAME)
                        .collect(),
                };
                groups.entry(key).or_default().push(value);
            }
            Ok(Value::Vector(
                groups
                    .into_iter()
                    .map(|(labels, values)| (labels, fold_agg(*op, &values)))
                    .collect(),
            ))
        }
    }
}

fn fold_agg(op: AggOp, values: &[f64]) -> f64 {
    match op {
        AggOp::Sum => values.iter().sum(),
        AggOp::Avg => values.iter().sum::<f64>() / values.len() as f64,
        AggOp::Min => values.iter().copied().fold(f64::INFINITY, f64::min),
        AggOp::Max => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
    }
}

/// Evaluate one range function over the window `(t - w, t]` of `points`.
/// Returns `None` when the window has too few samples for the function.
fn eval_range_fn(func: RangeFunc, window_ms: i64, points: &[Point], t_ms: i64) -> Option<f64> {
    let window_start_ms = t_ms - window_ms;
    let lo = points.partition_point(|p| p.ts_ms <= window_start_ms);
    let hi = points.partition_point(|p| p.ts_ms <= t_ms);
    let window = &points[lo..hi];
    match func {
        RangeFunc::Rate => {
            // Same reset-aware semantics as the native path: seed with the
            // last sample at or before the window start, sum positive
            // deltas (a reset contributes the post-reset value), divide by
            // window seconds.
            let seed = lo.checked_sub(1).map(|i| points[i]);
            let mut prev = seed;
            let mut delta_sum = 0.0;
            let mut have_delta = false;
            for point in window {
                if let Some(prev_point) = prev {
                    let raw_delta = point.value - prev_point.value;
                    delta_sum += if raw_delta >= 0.0 {
                        raw_delta
                    } else {
                        point.value
                    };
                    have_delta = true;
                }
                prev = Some(*point);
            }
            have_delta.then(|| delta_sum / (window_ms as f64 / 1_000.0))
        }
        RangeFunc::Irate => {
            let [.., prev, last] = window else {
                return None;
            };
            let dt_ms = last.ts_ms - prev.ts_ms;
            if dt_ms <= 0 {
                return None;
            }
            let raw_delta = last.value - prev.value;
            let delta = if raw_delta >= 0.0 {
                raw_delta
            } else {
                last.value
            };
            Some(delta / (dt_ms as f64 / 1_000.0))
        }
        RangeFunc::AvgOverTime => (!window.is_empty())
            .then(|| window.iter().map(|p| p.value).sum::<f64>() / window.len() as f64),
        RangeFunc::MinOverTime => (!window.is_empty())
            .then(|| window.iter().map(|p| p.value).fold(f64::INFINITY, f64::min)),
        RangeFunc::MaxOverTime => (!window.is_empty()).then(|| {
            window
                .iter()
                .map(|p| p.value)
                .fold(f64::NEG_INFINITY, f64::max)
        }),
        RangeFunc::SumOverTime => {
            (!window.is_empty()).then(|| window.iter().map(|p| p.value).sum())
        }
    }
}

/// Most recent point with `window_start_ms < ts <= t_ms`.
fn last_in_window(points: &[Point], window_start_ms: i64, t_ms: i64) -> Option<Point> {
    let hi = points.partition_point(|p| p.ts_ms <= t_ms);
    let candidate = points[..hi].last()?;
    (candidate.ts_ms > window_start_ms).then_some(*candidate)
}

/// Peel parentheses down to a matrix selector, if that is what the
/// expression is.
fn unwrap_matrix_selector(expr: &Expr) -> Option<&MatrixSelector> {
    match expr {
        Expr::MatrixSelector(matrix) => Some(matrix),
        Expr::Paren(paren) => unwrap_matrix_selector(&paren.expr),
        _ => None,
    }
}

/// Flatten a vector selector into its full matcher list (metric name
/// included as a `__name__` matcher), rejecting modifiers outside the
/// subset.
fn effective_matchers(vs: &VectorSelector) -> Result<Vec<Matcher>, PromqlError> {
    if vs.offset.is_some() {
        return Err(PromqlError::Unsupported(
            "the 'offset' modifier is not supported".into(),
        ));
    }
    if vs.at.is_some() {
        return Err(PromqlError::Unsupported(
            "the '@' modifier is not supported".into(),
        ));
    }
    if !vs.matchers.or_matchers.is_empty() {
        return Err(PromqlError::Unsupported(
            "'or' label matchers are not supported".into(),
        ));
    }
    let mut matchers = Vec::with_capacity(vs.matchers.matchers.len() + 1);
    if let Some(name) = &vs.name {
        matchers.push(Matcher::new(MatchOp::Equal, METRIC_NAME, name));
    }
    matchers.extend(vs.matchers.matchers.iter().cloned());
    // Prometheus rule: at least one matcher must not match the empty
    // string, otherwise the selector would select every series.
    if matchers.iter().all(|m| m.is_match("")) {
        return Err(PromqlError::Parse(
            "vector selector must contain at least one non-empty matcher".into(),
        ));
    }
    Ok(matchers)
}

/// Test all matchers against a series identity; missing labels match as
/// the empty string, like Prometheus.
fn matchers_match(matchers: &[Matcher], key: &SeriesKey) -> bool {
    matchers.iter().all(|m| {
        let value = if m.name == METRIC_NAME {
            key.metric.as_str()
        } else {
            key.labels.get(&m.name).map(String::as_str).unwrap_or("")
        };
        m.is_match(value)
    })
}
