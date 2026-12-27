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
    /// Builds configuration from a full `jarvisd` settings snapshot (`init` / `configure`).
    ///
    /// In YaJarvis v0.11.7 (`plugins::set_settings` -> `settings_of`), the core itself
    /// resolves panel password semantics (`""` keeps the stored secret, `null` deletes it)
    /// before sending a complete snapshot to `configure`. Consequently, an empty string or
    /// absent key in the snapshot means the token is currently unset/deleted.
    pub fn from_settings(settings: &Map<String, Value>) -> Self {
        let host = settings
            .get("host")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_owned();
        let token = settings
            .get("token")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_owned();
        Self { host, token }
    }

    /// Replaces configuration with a new full settings snapshot from `configure`.
    /// Returns `true` if any field changed.
    pub fn apply_snapshot(&mut self, settings: &Map<String, Value>) -> bool {
        let next = Self::from_settings(settings);
        if next != *self {
            *self = next;
            true
        } else {
            false
        }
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
            "token": "  fake-token-123  "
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
    fn configure_applies_full_snapshot_including_deletion() {
        let mut cfg = PluginConfig::from_settings(&map(json!({
            "host": "192.0.2.10",
            "token": "fake-initial-token"
        })));

        // Saving host without changing password: core sends existing non-empty token.
        assert!(cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20",
            "token": "fake-initial-token"
        }))));
        assert_eq!(cfg.host, "192.0.2.20");
        assert_eq!(cfg.token, "fake-initial-token");

        // Rotating token.
        assert!(cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20",
            "token": "fake-rotated-token"
        }))));
        assert_eq!(cfg.token, "fake-rotated-token");

        // Unchanged snapshot reports changed=false.
        assert!(!cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20",
            "token": "fake-rotated-token"
        }))));

        // Deleting token in panel: core sends manifest default "" in snapshot.
        assert!(cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20",
            "token": ""
        }))));
        assert_eq!(cfg.token, "");
        assert_eq!(cfg.summary(), "host=192.0.2.20 token=unset");

        // Re-setting token and deleting via missing key also clears token.
        assert!(cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20",
            "token": "fake-new-token"
        }))));
        assert!(cfg.apply_snapshot(&map(json!({
            "host": "192.0.2.20"
        }))));
        assert_eq!(cfg.token, "");
    }
}
