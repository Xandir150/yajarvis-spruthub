use jarvis_plugin_sdk::{Map, Value};
use std::fmt;

/// Runtime settings supplied by `jarvisd` via `init` / `configure`.
///
/// `jarvisd` starts Rust plugins with `.env_clear()`, so connection parameters
/// come exclusively from these manifest-declared settings.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct PluginConfig {
    pub host: String,
    pub token: String,
}

impl fmt::Debug for PluginConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PluginConfig")
            .field("host", &self.host)
            .field(
                "token",
                &if self.token.is_empty() {
                    "<empty>"
                } else {
                    "<redacted>"
                },
            )
            .finish()
    }
}

impl PluginConfig {
    /// Builds initial configuration from `init.settings`.
    pub fn from_settings(settings: &Map<String, Value>) -> Self {
        let mut config = Self::default();
        config.apply_settings(settings);
        config
    }

    /// Updates configuration from `init` or `configure` settings.
    ///
    /// Follows `PLUGIN-AGENT.md` password field semantics:
    /// - an empty string `""` keeps the previous token;
    /// - `null` explicitly clears the token;
    /// - a non-empty string replaces the token.
    pub fn apply_settings(&mut self, settings: &Map<String, Value>) -> bool {
        let mut changed = false;

        if let Some(value) = settings.get("host") {
            let next_host = match value {
                Value::String(s) => s.trim().to_owned(),
                Value::Null => String::new(),
                _ => self.host.clone(),
            };
            if next_host != self.host {
                self.host = next_host;
                changed = true;
            }
        }

        if let Some(value) = settings.get("token") {
            match value {
                Value::String(s) if !s.is_empty() => {
                    if *s != self.token {
                        self.token = s.clone();
                        changed = true;
                    }
                }
                Value::Null if !self.token.is_empty() => {
                    self.token.clear();
                    changed = true;
                }
                _ => {}
            }
        }

        changed
    }

    /// Safe one-line summary for `stderr` logs. Never includes the token value.
    pub fn summary(&self) -> String {
        let host = if self.host.is_empty() {
            "<unset>"
        } else {
            &self.host
        };
        let token_state = if self.token.is_empty() {
            "unset"
        } else {
            "set"
        };
        format!("host={host} token={token_state}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jarvis_plugin_sdk::json;

    fn map(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn from_settings_reads_trimmed_host_and_token() {
        let cfg = PluginConfig::from_settings(&map(json!({
            "host": "  192.0.2.10  ",
            "token": "fake-token-123"
        })));
        assert_eq!(cfg.host, "192.0.2.10");
        assert_eq!(cfg.token, "fake-token-123");
    }

    #[test]
    fn debug_and_summary_redact_token() {
        let secret = "fake-super-secret-token";
        let cfg = PluginConfig::from_settings(&map(json!({
            "host": "192.0.2.10",
            "token": secret
        })));
        let dbg = format!("{cfg:?}");
        let summary = cfg.summary();
        assert!(!dbg.contains(secret));
        assert!(!summary.contains(secret));
        assert!(dbg.contains("<redacted>"));
        assert!(summary.contains("token=set"));
    }

    #[test]
    fn configure_empty_password_preserves_token_and_null_clears_it() {
        let mut cfg = PluginConfig::from_settings(&map(json!({
            "host": "192.0.2.10",
            "token": "fake-initial-token"
        })));

        assert!(cfg.apply_settings(&map(json!({
            "host": "192.0.2.20",
            "token": ""
        }))));
        assert_eq!(cfg.host, "192.0.2.20");
        assert_eq!(cfg.token, "fake-initial-token");

        assert!(cfg.apply_settings(&map(json!({
            "token": "fake-rotated-token"
        }))));
        assert_eq!(cfg.host, "192.0.2.20");
        assert_eq!(cfg.token, "fake-rotated-token");

        assert!(!cfg.apply_settings(&map(json!({
            "host": "192.0.2.20",
            "token": "fake-rotated-token"
        }))));

        assert!(cfg.apply_settings(&map(json!({
            "token": null
        }))));
        assert_eq!(cfg.token, "");
        assert_eq!(cfg.summary(), "host=192.0.2.20 token=unset");
    }
}
