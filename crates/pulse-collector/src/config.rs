//! Collector configuration: defaults < TOML < env (`PULSE_` prefix) < flags.

use std::path::PathBuf;

pub const DEFAULT_OTLP_BIND: &str = "127.0.0.1:4317";
pub const DEFAULT_QUERY_BIND: &str = "127.0.0.1:4600";
pub const DEFAULT_DATA_DIR: &str = "./pulse-data";

/// Fully resolved collector configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectorConfig {
    pub otlp_bind: String,
    pub query_bind: String,
    pub data_dir: PathBuf,
    pub auth_token: Option<String>,
}

/// CLI flag overrides (highest precedence).
#[derive(Debug, Clone, Default)]
pub struct CliOverrides {
    pub otlp_bind: Option<String>,
    pub query_bind: Option<String>,
    pub data_dir: Option<PathBuf>,
    pub auth_token: Option<String>,
}

/// Optional fields as they appear in the TOML config file.
#[derive(Debug, Default, serde::Deserialize)]
struct PartialConfig {
    otlp_bind: Option<String>,
    query_bind: Option<String>,
    data_dir: Option<PathBuf>,
    auth_token: Option<String>,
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
    })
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
        assert_eq!(cfg.data_dir, PathBuf::from(DEFAULT_DATA_DIR));
        assert_eq!(cfg.auth_token, None);
    }

    #[test]
    fn toml_overrides_defaults() {
        let toml_text = r#"
            otlp_bind = "127.0.0.1:5317"
            query_bind = "127.0.0.1:5600"
            data_dir = "D:/pulse"
            auth_token = "secret"
        "#;
        let cfg = resolve(Some(toml_text), &no_env, &CliOverrides::default()).unwrap();
        assert_eq!(cfg.otlp_bind, "127.0.0.1:5317");
        assert_eq!(cfg.query_bind, "127.0.0.1:5600");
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
    fn malformed_toml_is_an_error() {
        assert!(resolve(Some("not = [valid"), &no_env, &CliOverrides::default()).is_err());
    }
}
