//! Collector configuration: defaults < TOML < env (`PULSE_` prefix) < flags.

use std::path::PathBuf;

use pulse_storage::RetentionPolicy;

pub const DEFAULT_OTLP_BIND: &str = "127.0.0.1:4317";
pub const DEFAULT_QUERY_BIND: &str = "127.0.0.1:4600";
/// OTLP/HTTP convention port; also carries remote-write + the Prometheus
/// query API (plan M4, one HTTP server).
pub const DEFAULT_HTTP_BIND: &str = "127.0.0.1:4318";
pub const DEFAULT_DATA_DIR: &str = "./pulse-data";
pub const DEFAULT_RETENTION_RAW: &str = "7d";
pub const DEFAULT_RETENTION_TIER_1M: &str = "30d";
pub const DEFAULT_RETENTION_TIER_15M: &str = "90d";
pub const DEFAULT_RETENTION_TIER_1H: &str = "365d";
pub const DEFAULT_RETENTION_LOGS: &str = "14d";

/// Fully resolved collector configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectorConfig {
    pub otlp_bind: String,
    pub query_bind: String,
    pub http_bind: String,
    pub data_dir: PathBuf,
    pub auth_token: Option<String>,
    pub retention: RetentionPolicy,
}

/// CLI flag overrides (highest precedence).
#[derive(Debug, Clone, Default)]
pub struct CliOverrides {
    pub otlp_bind: Option<String>,
    pub query_bind: Option<String>,
    pub http_bind: Option<String>,
    pub data_dir: Option<PathBuf>,
    pub auth_token: Option<String>,
}

/// Optional fields as they appear in the TOML config file.
#[derive(Debug, Default, serde::Deserialize)]
struct PartialConfig {
    otlp_bind: Option<String>,
    query_bind: Option<String>,
    http_bind: Option<String>,
    data_dir: Option<PathBuf>,
    auth_token: Option<String>,
    retention: Option<PartialRetention>,
}

#[derive(Debug, Default, serde::Deserialize)]
struct PartialRetention {
    raw: Option<String>,
    tier_1m: Option<String>,
    tier_15m: Option<String>,
    tier_1h: Option<String>,
    logs: Option<String>,
}

/// Resolve the effective config from layered sources. `env_lookup` is
/// injected so tests don't mutate process-global env vars.
pub fn resolve(
    toml_text: Option<&str>,
    env_lookup: &dyn Fn(&str) -> Option<String>,
    flags: &CliOverrides,
) -> anyhow::Result<CollectorConfig> {
    let file: PartialConfig = match toml_text {
        Some(text) => toml::from_str(text)?,
        None => PartialConfig::default(),
    };
    let layer = |flag: Option<String>, env_key: &str, toml_value: Option<String>, default: &str| {
        flag.or_else(|| env_lookup(env_key))
            .or(toml_value)
            .unwrap_or_else(|| default.to_owned())
    };
    let retention = file.retention.unwrap_or_default();
    let retention_value = |env_key: &str, toml_value: Option<String>, default: &str| {
        env_lookup(env_key)
            .or(toml_value)
            .unwrap_or_else(|| default.to_owned())
    };
    Ok(CollectorConfig {
        otlp_bind: layer(
            flags.otlp_bind.clone(),
            "PULSE_OTLP_BIND",
            file.otlp_bind,
            DEFAULT_OTLP_BIND,
        ),
        query_bind: layer(
            flags.query_bind.clone(),
            "PULSE_QUERY_BIND",
            file.query_bind,
            DEFAULT_QUERY_BIND,
        ),
        http_bind: layer(
            flags.http_bind.clone(),
            "PULSE_HTTP_BIND",
            file.http_bind,
            DEFAULT_HTTP_BIND,
        ),
        data_dir: flags
            .data_dir
            .clone()
            .or_else(|| env_lookup("PULSE_DATA_DIR").map(PathBuf::from))
            .or(file.data_dir)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_DATA_DIR)),
        auth_token: flags
            .auth_token
            .clone()
            .or_else(|| env_lookup("PULSE_AUTH_TOKEN"))
            .or(file.auth_token)
            .filter(|t| !t.is_empty()),
        retention: RetentionPolicy {
            raw_ttl_ms: parse_duration_ms(
                "retention.raw",
                &retention_value("PULSE_RETENTION_RAW", retention.raw, DEFAULT_RETENTION_RAW),
            )?,
            tier1_ttl_ms: parse_duration_ms(
                "retention.tier_1m",
                &retention_value(
                    "PULSE_RETENTION_TIER_1M",
                    retention.tier_1m,
                    DEFAULT_RETENTION_TIER_1M,
                ),
            )?,
            tier2_ttl_ms: parse_duration_ms(
                "retention.tier_15m",
                &retention_value(
                    "PULSE_RETENTION_TIER_15M",
                    retention.tier_15m,
                    DEFAULT_RETENTION_TIER_15M,
                ),
            )?,
            tier3_ttl_ms: parse_duration_ms(
                "retention.tier_1h",
                &retention_value(
                    "PULSE_RETENTION_TIER_1H",
                    retention.tier_1h,
                    DEFAULT_RETENTION_TIER_1H,
                ),
            )?,
            logs_ttl_ms: parse_duration_ms(
                "retention.logs",
                &retention_value(
                    "PULSE_RETENTION_LOGS",
                    retention.logs,
                    DEFAULT_RETENTION_LOGS,
                ),
            )?,
        },
    })
}

fn parse_duration_ms(name: &str, value: &str) -> anyhow::Result<i64> {
    let mut total = 0_u128;
    let mut rest = value.trim();
    while !rest.is_empty() {
        let digit_count = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digit_count == 0 {
            anyhow::bail!("invalid duration for {name}: {value}");
        }
        let amount: u128 = rest[..digit_count]
            .parse()
            .map_err(|error| anyhow::anyhow!("invalid duration for {name}: {value}: {error}"))?;
        rest = &rest[digit_count..];
        let unit_count = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        if unit_count == 0 {
            anyhow::bail!("invalid duration for {name}: {value}");
        }
        let multiplier = match &rest[..unit_count] {
            "ms" | "millisecond" | "milliseconds" => 1_u128,
            "s" | "second" | "seconds" => 1_000,
            "m" | "minute" | "minutes" => 60 * 1_000,
            "h" | "hour" | "hours" => 60 * 60 * 1_000,
            "d" | "day" | "days" => 24 * 60 * 60 * 1_000,
            "w" | "week" | "weeks" => 7 * 24 * 60 * 60 * 1_000,
            _ => anyhow::bail!("invalid duration for {name}: {value}"),
        };
        total = total
            .checked_add(amount.checked_mul(multiplier).ok_or_else(|| {
                anyhow::anyhow!("duration for {name} exceeds i64 milliseconds: {value}")
            })?)
            .ok_or_else(|| {
                anyhow::anyhow!("duration for {name} exceeds i64 milliseconds: {value}")
            })?;
        rest = rest[unit_count..].trim_start();
    }
    i64::try_from(total)
        .map_err(|error| anyhow::anyhow!("duration for {name} is out of range: {value}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn defaults_apply_when_no_sources_present() {
        let cfg = resolve(None, &no_env, &CliOverrides::default()).unwrap();
        assert_eq!(cfg.otlp_bind, DEFAULT_OTLP_BIND);
        assert_eq!(cfg.query_bind, DEFAULT_QUERY_BIND);
        assert_eq!(cfg.http_bind, DEFAULT_HTTP_BIND);
        assert_eq!(cfg.data_dir, PathBuf::from(DEFAULT_DATA_DIR));
        assert_eq!(cfg.auth_token, None);
        assert_eq!(cfg.retention.raw_ttl_ms, 7 * 24 * 60 * 60 * 1_000);
        assert_eq!(cfg.retention.tier1_ttl_ms, 30 * 24 * 60 * 60 * 1_000);
        assert_eq!(cfg.retention.tier2_ttl_ms, 90 * 24 * 60 * 60 * 1_000);
        assert_eq!(cfg.retention.tier3_ttl_ms, 365 * 24 * 60 * 60 * 1_000);
        assert_eq!(cfg.retention.logs_ttl_ms, 14 * 24 * 60 * 60 * 1_000);
    }

    #[test]
    fn toml_overrides_defaults() {
        let toml_text = r#"
            otlp_bind = "127.0.0.1:5317"
            query_bind = "127.0.0.1:5600"
            http_bind = "127.0.0.1:5318"
            data_dir = "D:/pulse"
            auth_token = "secret"
        "#;
        let cfg = resolve(Some(toml_text), &no_env, &CliOverrides::default()).unwrap();
        assert_eq!(cfg.otlp_bind, "127.0.0.1:5317");
        assert_eq!(cfg.query_bind, "127.0.0.1:5600");
        assert_eq!(cfg.http_bind, "127.0.0.1:5318");
        assert_eq!(cfg.data_dir, PathBuf::from("D:/pulse"));
        assert_eq!(cfg.auth_token.as_deref(), Some("secret"));
    }

    #[test]
    fn env_overrides_toml() {
        let toml_text = r#"otlp_bind = "127.0.0.1:5317""#;
        let env = |key: &str| match key {
            "PULSE_OTLP_BIND" => Some("127.0.0.1:6317".to_string()),
            _ => None,
        };
        let cfg = resolve(Some(toml_text), &env, &CliOverrides::default()).unwrap();
        assert_eq!(cfg.otlp_bind, "127.0.0.1:6317");
    }

    #[test]
    fn flag_overrides_env_and_toml() {
        let toml_text = r#"query_bind = "127.0.0.1:5600""#;
        let env = |key: &str| match key {
            "PULSE_QUERY_BIND" => Some("127.0.0.1:6600".to_string()),
            _ => None,
        };
        let flags = CliOverrides {
            query_bind: Some("127.0.0.1:7600".to_string()),
            ..Default::default()
        };
        let cfg = resolve(Some(toml_text), &env, &flags).unwrap();
        assert_eq!(cfg.query_bind, "127.0.0.1:7600");
    }

    #[test]
    fn http_bind_layers_flag_over_env_over_toml() {
        let toml_text = r#"http_bind = "127.0.0.1:5318""#;
        let env = |key: &str| match key {
            "PULSE_HTTP_BIND" => Some("127.0.0.1:6318".to_string()),
            _ => None,
        };
        let cfg = resolve(Some(toml_text), &env, &CliOverrides::default()).unwrap();
        assert_eq!(cfg.http_bind, "127.0.0.1:6318");

        let flags = CliOverrides {
            http_bind: Some("127.0.0.1:7318".to_string()),
            ..Default::default()
        };
        let cfg = resolve(Some(toml_text), &env, &flags).unwrap();
        assert_eq!(cfg.http_bind, "127.0.0.1:7318");
    }

    #[test]
    fn malformed_toml_is_an_error() {
        assert!(resolve(Some("not = [valid"), &no_env, &CliOverrides::default()).is_err());
    }

    #[test]
    fn retention_toml_uses_humantime_strings() {
        let cfg = resolve(
            Some(
                r#"
                [retention]
                raw = "1h"
                tier_1m = "2h"
                tier_15m = "3h"
                tier_1h = "4h"
                logs = "5h"
                "#,
            ),
            &no_env,
            &CliOverrides::default(),
        )
        .unwrap();

        assert_eq!(
            cfg.retention,
            RetentionPolicy {
                raw_ttl_ms: 3_600_000,
                tier1_ttl_ms: 7_200_000,
                tier2_ttl_ms: 10_800_000,
                tier3_ttl_ms: 14_400_000,
                logs_ttl_ms: 18_000_000,
            }
        );
    }
}
