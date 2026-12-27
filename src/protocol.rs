use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::fmt;
use std::net::IpAddr;

/// Sprut.hub JSON-RPC error code for invalid or expired token (from `spruthub-client`).
pub const ERR_INVALID_TOKEN: i64 = -666003;

/// Default WebSocket subprotocol expected by Sprut.hub.
pub const WS_SUBPROTOCOL: &str = "json-rpc";

/// Default Origin header expected by Sprut.hub local WebSocket endpoint.
pub const WS_ORIGIN: &str = "http://spruthub.local";

/// Errors produced by endpoint validation, transport, auth, or JSON-RPC calls.
/// `Display` and `Debug` never contain token values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SprutError {
    InvalidConfig(String),
    NotConfigured,
    NotConnected,
    Cancelled,
    QueueTimeout,
    Timeout,
    AuthFailed(String),
    Rpc { code: i64, stage: Option<String> },
    Transport(String),
    Protocol(String),
}

impl fmt::Display for SprutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            Self::NotConfigured => write!(f, "spruthub host/token not configured"),
            Self::NotConnected => write!(f, "spruthub websocket is not connected"),
            Self::Cancelled => write!(f, "operation cancelled"),
            Self::QueueTimeout => write!(f, "spruthub outbound queue timed out before send"),
            Self::Timeout => write!(f, "spruthub request timed out"),
            Self::AuthFailed(msg) => write!(f, "authentication failed: {msg}"),
            Self::Rpc {
                code,
                stage: Some(stage),
            } => write!(f, "rpc error ({code}) at {stage}"),
            Self::Rpc { code, stage: None } => write!(f, "rpc error ({code})"),
            Self::Transport(msg) => write!(f, "transport error: {msg}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl std::error::Error for SprutError {}

/// Validates and normalizes a local Sprut.hub host into `ws://<ip[:port]>/spruthub`.
///
/// Only private LAN IPs (RFC1918 / IPv6 ULA) and loopback addresses (`127.0.0.1`, `::1`)
/// are accepted. Rejects schemes, credentials, paths, query strings, and fragments.
pub fn validate_endpoint(raw_host: &str) -> Result<String, SprutError> {
    let host = raw_host.trim();
    if host.is_empty() {
        return Err(SprutError::InvalidConfig("host is empty".into()));
    }
    if host.contains("://")
        || host.contains('/')
        || host.contains('?')
        || host.contains('#')
        || host.contains('@')
        || host.chars().any(char::is_whitespace)
    {
        return Err(SprutError::InvalidConfig(
            "host must be an IP address or IP:port without scheme, path, or query".into(),
        ));
    }

    let (ip_str, port_str) = if let Some(rest) = host.strip_prefix('[') {
        let (addr, tail) = rest
            .split_once(']')
            .ok_or_else(|| SprutError::InvalidConfig("unclosed IPv6 bracket".into()))?;
        let port = if tail.is_empty() {
            None
        } else if let Some(p) = tail.strip_prefix(':') {
            Some(p)
        } else {
            return Err(SprutError::InvalidConfig("invalid IPv6 host syntax".into()));
        };
        (addr, port)
    } else if let Some((addr, p)) = host.rsplit_once(':') {
        // Reject unbracketed IPv6 with multiple colons.
        if addr.contains(':') {
            (host, None)
        } else {
            (addr, Some(p))
        }
    } else {
        (host, None)
    };

    let ip: IpAddr = ip_str
        .parse()
        .map_err(|_| SprutError::InvalidConfig("host must be a valid IP address".into()))?;

    let is_local = match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_loopback(),
        IpAddr::V6(v6) => v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00,
    };
    if !is_local {
        return Err(SprutError::InvalidConfig(
            "only private LAN or loopback IP addresses are allowed".into(),
        ));
    }

    let formatted_host = if let Some(p) = port_str {
        let port: u16 = p
            .parse()
            .map_err(|_| SprutError::InvalidConfig("port must be in range 1..=65535".into()))?;
        if port == 0 {
            return Err(SprutError::InvalidConfig(
                "port must be in range 1..=65535".into(),
            ));
        }
        match ip {
            IpAddr::V4(v4) => format!("{v4}:{port}"),
            IpAddr::V6(v6) => format!("[{v6}]:{port}"),
        }
    } else {
        match ip {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        }
    };

    Ok(format!("ws://{formatted_host}/spruthub"))
}

/// Builds a Sprut.hub JSON-RPC 2.0 request envelope matching `spruthub-client`.
pub fn build_rpc_request(
    id: u64,
    token: &str,
    serial: Option<&str>,
    group: &str,
    op: &str,
    args: Value,
) -> Value {
    let mut group_obj = Map::new();
    group_obj.insert(op.to_owned(), args);

    let mut params = Map::new();
    params.insert(group.to_owned(), Value::Object(group_obj));

    let mut payload = Map::new();
    payload.insert("jsonrpc".to_owned(), json!("2.0"));
    payload.insert("id".to_owned(), json!(id));
    payload.insert("token".to_owned(), json!(token));
    if let Some(s) = serial.filter(|s| !s.is_empty()) {
        payload.insert("serial".to_owned(), json!(s));
    }
    payload.insert("params".to_owned(), Value::Object(params));

    Value::Object(payload)
}

/// Extracts `result.<group>.<op>` if present, otherwise returns `result`.
pub fn unwrap_rpc_result<'a>(result: &'a Value, group: &str, op: &str) -> &'a Value {
    result.get(group).and_then(|g| g.get(op)).unwrap_or(result)
}

/// Typed representation of Sprut.hub `ControlValue`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ControlValue {
    #[serde(rename = "boolValue")]
    Bool(bool),
    #[serde(rename = "intValue")]
    Int(i64),
    #[serde(rename = "longValue")]
    Long(i64),
    #[serde(rename = "floatValue")]
    Float(f64),
    #[serde(rename = "doubleValue")]
    Double(f64),
    #[serde(rename = "stringValue")]
    String(String),
}

impl ControlValue {
    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        if let Some(v) = obj.get("boolValue").and_then(Value::as_bool) {
            return Some(Self::Bool(v));
        }
        if let Some(v) = obj.get("intValue").and_then(Value::as_i64) {
            return Some(Self::Int(v));
        }
        if let Some(v) = obj.get("longValue").and_then(Value::as_i64) {
            return Some(Self::Long(v));
        }
        if let Some(v) = obj.get("floatValue").and_then(Value::as_f64) {
            return Some(Self::Float(v));
        }
        if let Some(v) = obj.get("doubleValue").and_then(Value::as_f64) {
            return Some(Self::Double(v));
        }
        if let Some(v) = obj.get("stringValue").and_then(Value::as_str) {
            return Some(Self::String(v.to_owned()));
        }
        None
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::Bool(v) => json!({ "boolValue": v }),
            Self::Int(v) => json!({ "intValue": v }),
            Self::Long(v) => json!({ "longValue": v }),
            Self::Float(v) => json!({ "floatValue": v }),
            Self::Double(v) => json!({ "doubleValue": v }),
            Self::String(v) => json!({ "stringValue": v }),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ValidValue {
    #[serde(default)]
    pub checked: bool,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub value: Option<Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CharacteristicControl {
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub value: Option<Value>,
    #[serde(default)]
    pub read: bool,
    #[serde(default)]
    pub write: bool,
    #[serde(default)]
    pub events: bool,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub visible: bool,
    #[serde(default)]
    pub min_value: Option<f64>,
    #[serde(default)]
    pub max_value: Option<f64>,
    #[serde(default)]
    pub min_step: Option<f64>,
    #[serde(default)]
    pub valid_values: Vec<ValidValue>,
}

impl CharacteristicControl {
    pub fn typed_value(&self) -> Option<ControlValue> {
        self.value.as_ref().and_then(ControlValue::from_json)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Characteristic {
    #[serde(default)]
    pub a_id: i64,
    #[serde(default)]
    pub s_id: i64,
    #[serde(default)]
    pub c_id: i64,
    #[serde(default)]
    pub control: CharacteristicControl,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Service {
    #[serde(default)]
    pub a_id: i64,
    #[serde(default)]
    pub s_id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default = "default_true")]
    pub visible: bool,
    #[serde(default)]
    pub system: bool,
    #[serde(default)]
    pub characteristics: Vec<Characteristic>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Accessory {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub online: Option<bool>,
    #[serde(default)]
    pub room_id: Option<i64>,
    #[serde(default)]
    pub room: Option<Value>,
    #[serde(default)]
    pub manufacturer: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub serial: String,
    #[serde(default)]
    pub services: Vec<Service>,
}

impl Accessory {
    /// Resolves room ID supporting both `roomId` (schema) and numeric `room` fallback.
    pub fn effective_room_id(&self) -> Option<i64> {
        self.room_id.filter(|&id| id != 0).or_else(|| {
            self.room
                .as_ref()
                .and_then(Value::as_i64)
                .filter(|&id| id != 0)
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Room {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub order: Option<i64>,
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    #[serde(default = "default_true")]
    pub visible: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub room_id: Option<i64>,
    #[serde(default)]
    pub accessory_ids: Vec<i64>,
    #[serde(default)]
    pub service_ids: Vec<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Scenario {
    #[serde(default)]
    pub index: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub desc: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub on_start: bool,
    #[serde(default)]
    pub sync: bool,
    #[serde(default)]
    pub rooms: Vec<i64>,
    #[serde(default)]
    pub last_run: Option<i64>,
    #[serde(default)]
    pub run_count: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubInfo {
    #[serde(default)]
    pub serial: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub online: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_endpoint_accepts_private_and_loopback_ips() {
        assert_eq!(
            validate_endpoint("192.168.0.129").unwrap(),
            "ws://192.168.0.129/spruthub"
        );
        assert_eq!(
            validate_endpoint("  10.0.0.5:8080  ").unwrap(),
            "ws://10.0.0.5:8080/spruthub"
        );
        assert_eq!(
            validate_endpoint("127.0.0.1:4321").unwrap(),
            "ws://127.0.0.1:4321/spruthub"
        );
        assert_eq!(
            validate_endpoint("[::1]:4321").unwrap(),
            "ws://[::1]:4321/spruthub"
        );
    }

    #[test]
    fn validate_endpoint_rejects_public_and_malformed_hosts() {
        for bad in [
            "",
            "8.8.8.8",
            "example.com",
            "ws://192.168.0.129/spruthub",
            "192.168.0.129/spruthub",
            "192.168.0.129?foo=1",
            "192.168.0.129#frag",
            "user:pass@192.168.0.129",
            "192.168.0.129:0",
            "192.168.0.129:99999",
        ] {
            assert!(
                validate_endpoint(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn build_rpc_request_matches_spruthub_client_contract() {
        let req = build_rpc_request(
            42,
            "fake-token",
            Some("SH-123"),
            "accessory",
            "list",
            json!({ "expand": "services,characteristics" }),
        );
        assert_eq!(req["jsonrpc"], "2.0");
        assert_eq!(req["id"], 42);
        assert_eq!(req["token"], "fake-token");
        assert_eq!(req["serial"], "SH-123");
        assert_eq!(
            req["params"]["accessory"]["list"]["expand"],
            "services,characteristics"
        );
    }

    #[test]
    fn control_value_round_trips_supported_types() {
        for v in [
            ControlValue::Bool(true),
            ControlValue::Int(75),
            ControlValue::Long(123456),
            ControlValue::Float(22.5),
            ControlValue::String("on".into()),
        ] {
            let j = v.to_json();
            assert_eq!(ControlValue::from_json(&j), Some(v));
        }
    }
}
