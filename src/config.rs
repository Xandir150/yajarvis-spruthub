use jarvis_plugin_sdk::{Map, Value};
use std::collections::BTreeSet;
use std::fmt;

/// Parsed list of decorative lights excluded from default `category="light"` batch actions.
///
/// Entries match either a whole accessory (`id`) or a specific service (`aId:sId`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecorativeLights {
    pub accessory_ids: BTreeSet<i64>,
    pub service_refs: BTreeSet<(i64, i64)>,
}

impl DecorativeLights {
    pub fn is_empty(&self) -> bool {
        self.accessory_ids.is_empty() && self.service_refs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.accessory_ids.len() + self.service_refs.len()
    }

    pub fn matches(&self, accessory_id: i64, service_id: i64) -> bool {
        self.accessory_ids.contains(&accessory_id)
            || self.service_refs.contains(&(accessory_id, service_id))
    }

    pub fn from_value(value: Option<&Value>) -> Self {
        let mut parsed = Self::default();
        let Some(val) = value else {
            return parsed;
        };
        match val {
            Value::String(s) => {
                for token in s.split(|c: char| c == ',' || c == ';' || c.is_whitespace()) {
                    parsed.insert_token(token);
                }
            }
            Value::Array(items) => {
                for item in items {
                    match item {
                        Value::String(s) => parsed.insert_token(s),
                        Value::Number(n) => {
                            if let Some(id) = n.as_i64()
                                && id > 0
                            {
                                parsed.accessory_ids.insert(id);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        parsed
    }

    fn insert_token(&mut self, raw: &str) {
        let token = raw.trim();
        if token.is_empty() {
            return;
        }
        if let Some((a_raw, s_raw)) = token.split_once(':') {
            if let (Ok(a_id), Ok(s_id)) = (a_raw.trim().parse::<i64>(), s_raw.trim().parse::<i64>())
                && a_id > 0
                && s_id > 0
            {
                self.service_refs.insert((a_id, s_id));
            }
        } else if let Ok(id) = token.parse::<i64>()
            && id > 0
        {
            self.accessory_ids.insert(id);
        }
    }
}

/// Runtime settings supplied by `jarvisd` via `init` / `configure`.
///
/// `jarvisd` starts Rust plugins with `.env_clear()`, so connection parameters
/// come exclusively from these manifest-declared settings.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct PluginConfig {
    pub host: String,
    pub token: String,
    pub decorative_lights: DecorativeLights,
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
            .field("decorative_lights", &self.decorative_lights)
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
        let decorative_lights = DecorativeLights::from_value(settings.get("decorative_lights"));
        Self {
            host,
            token,
            decorative_lights,
        }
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
        if self.decorative_lights.is_empty() {
            format!("host={host} token={token_state}")
        } else {
            format!(
                "host={host} token={token_state} decorative={}",
                self.decorative_lights.len()
            )
        }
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

    #[test]
    fn parses_decorative_lights_from_string_and_array() {
        let from_str = PluginConfig::from_settings(&map(json!({
            "host": "192.0.2.10",
            "token": "fake-token",
            "decorative_lights": "95, 96, 223; 326 269, 324, 17, 7:18, invalid, -1, 0:5, 8:abc"
        })));
        assert_eq!(
            from_str.decorative_lights.accessory_ids,
            BTreeSet::from([17, 95, 96, 223, 269, 324, 326])
        );
        assert_eq!(
            from_str.decorative_lights.service_refs,
            BTreeSet::from([(7, 18)])
        );
        assert_eq!(from_str.decorative_lights.len(), 8);
        assert!(from_str.decorative_lights.matches(95, 2));
        assert!(from_str.decorative_lights.matches(7, 18));
        assert!(!from_str.decorative_lights.matches(7, 19));
        assert!(!from_str.decorative_lights.matches(10, 2));
        assert_eq!(
            from_str.summary(),
            "host=192.0.2.10 token=set decorative=8"
        );

        let from_arr = PluginConfig::from_settings(&map(json!({
            "host": "192.0.2.10",
            "token": "fake-token",
            "decorative_lights": [95, "96", " 7:18 ", "bad", 0, null]
        })));
        assert_eq!(
            from_arr.decorative_lights.accessory_ids,
            BTreeSet::from([95, 96])
        );
        assert_eq!(
            from_arr.decorative_lights.service_refs,
            BTreeSet::from([(7, 18)])
        );
    }
}
