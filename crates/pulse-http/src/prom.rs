//! Prometheus HTTP API v1 subset (locked decisions 2, 3, 6, 7): the JSON
//! contract quirks — timestamps as float **seconds**, sample values as
//! **strings**, `{"status":"success","data":...}` envelopes — live here and
//! nowhere else.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::extract::{Extension, Path, State};
use pulse_ingest::TenantContext;
use pulse_model::SeriesKey;
use pulse_query::promql::{PromMatrix, PromSample, PromValue, SeriesSelector};
use pulse_storage::Storage;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::params::Params;
use crate::{AppState, request_engine, request_storage, run_blocking};

/// `__name__` is how the metric name travels in Prometheus label maps.
const NAME_LABEL: &str = "__name__";

pub async fn query<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    params: Params,
) -> Result<Json<Value>, ApiError> {
    let promql = params.require("query")?.to_owned();
    let t_ms = match params.get("time") {
        Some(raw) => parse_time_ms("time", raw)?,
        None => system_now_ms()?,
    };
    let engine = request_engine(&state, tenant.as_ref().map(|value| &value.0))?;
    let value = tokio::task::spawn_blocking(move || engine.instant(&promql, t_ms))
        .await
        .map_err(|e| ApiError::Internal(format!("query task failed: {e}")))??;
    Ok(Json(success(instant_result(value))))
}

pub async fn query_range<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    params: Params,
) -> Result<Json<Value>, ApiError> {
    let promql = params.require("query")?.to_owned();
    let start_ms = parse_time_ms("start", params.require("start")?)?;
    let end_ms = parse_time_ms("end", params.require("end")?)?;
    let step_ms = parse_step_ms(params.require("step")?)?;
    let engine = request_engine(&state, tenant.as_ref().map(|value| &value.0))?;
    let matrix =
        tokio::task::spawn_blocking(move || engine.range(&promql, start_ms, end_ms, step_ms))
            .await
            .map_err(|e| ApiError::Internal(format!("query task failed: {e}")))??;
    Ok(Json(success(matrix_result(matrix))))
}

/// `series`/`labels`/`label values` answer from the series table with
/// matchers applied in Rust; `start`/`end` are accepted but not honored in
/// v1 (documented in the README).
pub async fn series<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    params: Params,
) -> Result<Json<Value>, ApiError> {
    let selectors = parse_matchers(&params)?;
    if selectors.is_empty() {
        return Err(ApiError::BadData("no match[] parameter provided".into()));
    }
    let storage = request_storage(&state, tenant.as_ref().map(|value| &value.0))?;
    let keys = matched_series(storage, selectors).await?;
    let data: Vec<Value> = keys.iter().map(labels_with_name).collect();
    Ok(Json(success(json!(data))))
}

pub async fn labels<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    params: Params,
) -> Result<Json<Value>, ApiError> {
    let selectors = parse_matchers(&params)?;
    let storage = request_storage(&state, tenant.as_ref().map(|value| &value.0))?;
    let keys = matched_series(storage, selectors).await?;
    let mut names = BTreeSet::new();
    for key in &keys {
        names.insert(NAME_LABEL.to_owned());
        names.extend(key.labels.keys().cloned());
    }
    Ok(Json(success(json!(names))))
}

pub async fn label_values<S: Storage>(
    State(state): State<Arc<AppState<S>>>,
    tenant: Option<Extension<TenantContext<S>>>,
    Path(name): Path<String>,
    params: Params,
) -> Result<Json<Value>, ApiError> {
    let selectors = parse_matchers(&params)?;
    let storage = request_storage(&state, tenant.as_ref().map(|value| &value.0))?;
    let keys = matched_series(storage, selectors).await?;
    let values: BTreeSet<&str> = keys
        .iter()
        .filter_map(|key| {
            if name == NAME_LABEL {
                Some(key.metric.as_str())
            } else {
                key.labels.get(&name).map(String::as_str)
            }
        })
        .collect();
    Ok(Json(success(json!(values))))
}

/// We keep no metric help text or type metadata: an empty map is the
/// spec-conformant "nothing known" answer.
pub async fn metadata() -> Json<Value> {
    Json(success(json!({})))
}

/// Grafana probes this to pick API behaviors; reporting a Prometheus
/// 3.x-shaped version enables UTF-8 metric names (locked decision 3).
pub async fn buildinfo() -> Json<Value> {
    Json(success(json!({
        "version": "3.0.0",
        "application": "pulse-collector",
    })))
}

/// All series matching any selector (union), or every series when no
/// selector is given (only `labels`/`label values` allow that).
async fn matched_series<S: Storage>(
    storage: Arc<S>,
    selectors: Vec<SeriesSelector>,
) -> Result<Vec<SeriesKey>, ApiError> {
    run_blocking(move || {
        let all = storage.list_series(&pulse_model::Labels::new())?;
        Ok(all
            .into_iter()
            .filter(|key| {
                selectors.is_empty() || selectors.iter().any(|selector| selector.matches(key))
            })
            .collect())
    })
    .await
}

/// A series identity as a Prometheus label map: labels plus `__name__`.
fn labels_with_name(key: &SeriesKey) -> Value {
    let mut map = key.labels.clone();
    map.insert(NAME_LABEL.to_owned(), key.metric.clone());
    json!(map)
}

fn parse_matchers(params: &Params) -> Result<Vec<SeriesSelector>, ApiError> {
    params
        .all("match[]")
        .map(|raw| SeriesSelector::parse(raw).map_err(ApiError::from))
        .collect()
}

fn success(data: Value) -> Value {
    json!({ "status": "success", "data": data })
}

fn instant_result(value: PromValue) -> Value {
    match value {
        PromValue::Scalar(sample) => json!({
            "resultType": "scalar",
            "result": sample_json(sample),
        }),
        PromValue::Vector(items) => json!({
            "resultType": "vector",
            "result": items
                .into_iter()
                .map(|item| json!({ "metric": item.labels, "value": sample_json(item.sample) }))
                .collect::<Vec<_>>(),
        }),
    }
}

fn matrix_result(matrix: PromMatrix) -> Value {
    json!({
        "resultType": "matrix",
        "result": matrix
            .series
            .into_iter()
            .map(|series| {
                let values: Vec<Value> = series.samples.into_iter().map(sample_json).collect();
                json!({ "metric": series.labels, "values": values })
            })
            .collect::<Vec<_>>(),
    })
}

/// THE Prometheus sample quirk: `[<unix seconds as float>, "<value>"]`.
fn sample_json(sample: PromSample) -> Value {
    json!([
        sample.ts_ms as f64 / 1_000.0,
        format_sample_value(sample.value)
    ])
}

/// Prometheus formats sample values as strings, with Go-style specials.
fn format_sample_value(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        format!("{value}")
    }
}

/// Parse a `time`/`start`/`end` parameter: unix seconds as float
/// (RFC 3339 is not accepted in v1 — documented).
fn parse_time_ms(name: &str, raw: &str) -> Result<i64, ApiError> {
    let secs: f64 = raw.parse().map_err(|_| {
        ApiError::BadData(format!(
            "cannot parse '{raw}' as unix seconds for parameter '{name}'"
        ))
    })?;
    let ms = secs * 1_000.0;
    if !ms.is_finite() || ms < i64::MIN as f64 || ms > i64::MAX as f64 {
        return Err(ApiError::BadData(format!(
            "timestamp '{raw}' for parameter '{name}' is out of range"
        )));
    }
    Ok(ms.round() as i64)
}

/// Parse a `step` parameter: float seconds or a Prometheus duration string
/// like `15s` / `1m30s`.
fn parse_step_ms(raw: &str) -> Result<i64, ApiError> {
    if let Ok(secs) = raw.parse::<f64>() {
        let ms = secs * 1_000.0;
        if !ms.is_finite() || ms < i64::MIN as f64 || ms > i64::MAX as f64 {
            return Err(ApiError::BadData(format!("step '{raw}' is out of range")));
        }
        return Ok(ms.round() as i64);
    }
    parse_prom_duration_ms(raw)
        .ok_or_else(|| ApiError::BadData(format!("cannot parse '{raw}' as a duration")))
}

fn parse_prom_duration_ms(raw: &str) -> Option<i64> {
    let mut rest = raw.trim();
    if rest.is_empty() {
        return None;
    }
    let mut total: i64 = 0;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let amount: i64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit_len = rest
            .bytes()
            .take_while(|byte| byte.is_ascii_alphabetic())
            .count();
        let multiplier: i64 = match &rest[..unit_len] {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            "y" => 31_536_000_000,
            _ => return None,
        };
        total = total.checked_add(amount.checked_mul(multiplier)?)?;
        rest = &rest[unit_len..];
    }
    Some(total)
}

fn system_now_ms() -> Result<i64, ApiError> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| ApiError::Internal(format!("system clock before unix epoch: {e}")))?
        .as_millis();
    i64::try_from(millis).map_err(|e| ApiError::Internal(format!("system clock overflow: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_json_renders_seconds_float_and_string_value() {
        let rendered = sample_json(PromSample {
            ts_ms: 1_783_860_000_123,
            value: 0.65,
        })
        .to_string();
        assert_eq!(rendered, r#"[1783860000.123,"0.65"]"#);
    }

    #[test]
    fn sample_value_specials_use_go_spellings() {
        assert_eq!(format_sample_value(f64::NAN), "NaN");
        assert_eq!(format_sample_value(f64::INFINITY), "+Inf");
        assert_eq!(format_sample_value(f64::NEG_INFINITY), "-Inf");
        assert_eq!(format_sample_value(42.0), "42");
    }

    #[test]
    fn step_accepts_float_seconds_and_duration_strings() {
        assert_eq!(parse_step_ms("15").unwrap(), 15_000);
        assert_eq!(parse_step_ms("0.5").unwrap(), 500);
        assert_eq!(parse_step_ms("15s").unwrap(), 15_000);
        assert_eq!(parse_step_ms("1m30s").unwrap(), 90_000);
        assert!(parse_step_ms("abc").is_err());
    }

    #[test]
    fn time_parses_float_seconds_only() {
        assert_eq!(
            parse_time_ms("time", "1783860000.5").unwrap(),
            1_783_860_000_500
        );
        assert!(parse_time_ms("time", "2026-07-12T00:00:00Z").is_err());
    }
}
