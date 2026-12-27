use crate::cache::CatalogCache;
use crate::config::PluginConfig;
use crate::protocol::{
    Accessory, ControlValue, ERR_INVALID_TOKEN, Group, HubInfo, Room, Scenario, SprutError,
    WS_ORIGIN, WS_SUBPROTOCOL, build_rpc_request, unwrap_rpc_result, validate_endpoint,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

/// Bounded exponential backoff configuration for reconnects.
#[derive(Debug, Clone, Copy)]
pub struct BackoffConfig {
    pub base: Duration,
    pub max: Duration,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            max: Duration::from_secs(30),
        }
    }
}

impl BackoffConfig {
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let shift = attempt.min(10);
        let factor = 1u32 << shift;
        self.base.saturating_mul(factor).min(self.max)
    }
}

/// Runtime options for `SprutClient`.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    pub backoff: BackoffConfig,
    pub request_timeout: Duration,
    pub heartbeat_interval: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            backoff: BackoffConfig::default(),
            request_timeout: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(30),
        }
    }
}

/// Observable connection lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Unconfigured,
    Connecting,
    Connected,
    Reconnecting { attempt: u32 },
    Disconnected,
}

struct PendingMap {
    next_id: AtomicU64,
    entries: Mutex<HashMap<u64, oneshot::Sender<Result<Value, SprutError>>>>,
}

impl PendingMap {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn allocate(&self, tx: oneshot::Sender<Result<Value, SprutError>>) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut map) = self.entries.lock() {
            map.insert(id, tx);
        }
        id
    }

    fn resolve(&self, id: u64, res: Result<Value, SprutError>) {
        let sender = self.entries.lock().ok().and_then(|mut map| map.remove(&id));
        if let Some(tx) = sender {
            let _ = tx.send(res);
        }
    }

    fn remove(&self, id: u64) {
        if let Ok(mut map) = self.entries.lock() {
            map.remove(&id);
        }
    }

    fn fail_all(&self, err: &SprutError) {
        if let Ok(mut map) = self.entries.lock() {
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(err.clone()));
            }
        }
    }
}

struct ActiveSession {
    outbound: mpsc::Sender<Message>,
    pending: Arc<PendingMap>,
    token: String,
    serial: RwLock<Option<String>>,
}

impl ActiveSession {
    async fn call(
        &self,
        group: &str,
        op: &str,
        args: Value,
        timeout: Duration,
    ) -> Result<Value, SprutError> {
        let (tx, rx) = oneshot::channel();
        let id = self.pending.allocate(tx);
        let serial = self.serial.read().ok().and_then(|g| g.clone());
        let payload = build_rpc_request(id, &self.token, serial.as_deref(), group, op, args);
        let text = serde_json::to_string(&payload)
            .map_err(|e| SprutError::Protocol(format!("serialize rpc request: {e}")))?;

        if self
            .outbound
            .send(Message::Text(text.into()))
            .await
            .is_err()
        {
            self.pending.remove(id);
            return Err(SprutError::NotConnected);
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(SprutError::NotConnected),
            Err(_) => {
                self.pending.remove(id);
                Err(SprutError::Timeout)
            }
        }
    }
}

struct Inner {
    options: ClientOptions,
    cache: Arc<RwLock<CatalogCache>>,
    state_tx: watch::Sender<ConnectionState>,
    state_rx: watch::Receiver<ConnectionState>,
    active_session: RwLock<Option<Arc<ActiveSession>>>,
    supervisor: Mutex<Option<SupervisorHandle>>,
}

struct SupervisorHandle {
    config: PluginConfig,
    cancel_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// Persistent Sprut.hub WebSocket client with bounded reconnect backoff,
/// live `configure` cancellation/switching, and in-memory catalog caching.
#[derive(Clone)]
pub struct SprutClient {
    inner: Arc<Inner>,
}

impl SprutClient {
    pub fn new(options: ClientOptions) -> Self {
        let (state_tx, state_rx) = watch::channel(ConnectionState::Unconfigured);
        Self {
            inner: Arc::new(Inner {
                options,
                cache: Arc::new(RwLock::new(CatalogCache::new())),
                state_tx,
                state_rx,
                active_session: RwLock::new(None),
                supervisor: Mutex::new(None),
            }),
        }
    }

    pub fn cache(&self) -> Arc<RwLock<CatalogCache>> {
        Arc::clone(&self.inner.cache)
    }

    pub fn state(&self) -> ConnectionState {
        *self.inner.state_rx.borrow()
    }

    pub fn subscribe_state(&self) -> watch::Receiver<ConnectionState> {
        self.inner.state_rx.clone()
    }

    /// Applies a full `PluginConfig` snapshot. If the host or token changed,
    /// the previous WebSocket connection and any pending backoff sleep are
    /// cancelled immediately before starting a new connection.
    pub fn configure(&self, cfg: PluginConfig) {
        let prev = {
            let mut guard = self.inner.supervisor.lock().expect("supervisor lock");
            if let Some(existing) = guard.as_ref()
                && existing.config == cfg
            {
                return;
            }
            guard.take()
        };

        let host_changed = prev
            .as_ref()
            .map(|p| p.config.host != cfg.host)
            .unwrap_or(false);

        if let Some(old) = prev {
            let _ = old.cancel_tx.send(true);
            old.task.abort();
        }

        if let Ok(mut session_guard) = self.inner.active_session.write()
            && let Some(old_session) = session_guard.take()
        {
            old_session.pending.fail_all(&SprutError::Cancelled);
        }

        if (host_changed || cfg.host.is_empty() || cfg.token.is_empty())
            && let Ok(mut cache) = self.inner.cache.write()
        {
            cache.clear();
        }

        if cfg.host.is_empty() || cfg.token.is_empty() {
            let _ = self.inner.state_tx.send(ConnectionState::Unconfigured);
            return;
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let inner = Arc::clone(&self.inner);
        let task_cfg = cfg.clone();
        let task = tokio::spawn(async move {
            run_supervisor(inner, task_cfg, cancel_rx).await;
        });

        let mut guard = self.inner.supervisor.lock().expect("supervisor lock");
        *guard = Some(SupervisorHandle {
            config: cfg,
            cancel_tx,
            task,
        });
    }

    /// Cancels the active connection loop and waits for the background task to stop.
    pub async fn shutdown(&self) {
        let handle = {
            let mut guard = self.inner.supervisor.lock().expect("supervisor lock");
            guard.take()
        };
        if let Some(old) = handle {
            let _ = old.cancel_tx.send(true);
            old.task.abort();
            let _ = old.task.await;
        }
        if let Ok(mut session_guard) = self.inner.active_session.write()
            && let Some(old_session) = session_guard.take()
        {
            old_session.pending.fail_all(&SprutError::Cancelled);
        }
        let _ = self.inner.state_tx.send(ConnectionState::Disconnected);
    }

    /// Sends a JSON-RPC call over the currently active WebSocket session.
    pub async fn call(
        &self,
        group: &str,
        op: &str,
        args: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, SprutError> {
        let session = self
            .inner
            .active_session
            .read()
            .ok()
            .and_then(|g| g.clone())
            .ok_or(SprutError::NotConnected)?;
        session
            .call(
                group,
                op,
                args,
                timeout.unwrap_or(self.inner.options.request_timeout),
            )
            .await
    }

    /// Refreshes the in-memory catalog from the active session.
    pub async fn refresh_catalog(&self) -> Result<(), SprutError> {
        let session = self
            .inner
            .active_session
            .read()
            .ok()
            .and_then(|g| g.clone())
            .ok_or(SprutError::NotConnected)?;
        let hub = self.inner.cache.read().ok().and_then(|c| c.hub().cloned());
        fetch_and_store_catalog(
            &session,
            &self.inner.cache,
            hub,
            self.inner.options.request_timeout,
        )
        .await
    }
}

async fn run_supervisor(
    inner: Arc<Inner>,
    cfg: PluginConfig,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let url = match validate_endpoint(&cfg.host) {
        Ok(u) => u,
        Err(err) => {
            eprintln!("spruthub: invalid endpoint ({}): {err}", cfg.summary());
            let _ = inner.state_tx.send(ConnectionState::Disconnected);
            return;
        }
    };

    let mut attempt: u32 = 0;

    loop {
        if *cancel_rx.borrow() {
            break;
        }

        let state = if attempt == 0 {
            ConnectionState::Connecting
        } else {
            ConnectionState::Reconnecting { attempt }
        };
        let _ = inner.state_tx.send(state);

        match run_single_connection(&inner, &url, &cfg.token, &mut cancel_rx, &mut attempt).await {
            ConnectionOutcome::Cancelled => break,
            ConnectionOutcome::Disconnected(reason) => {
                eprintln!("spruthub: disconnected ({reason}), attempt={attempt}");
            }
        }

        if *cancel_rx.borrow() {
            break;
        }

        let delay = inner.options.backoff.delay_for_attempt(attempt);
        attempt = attempt.saturating_add(1);
        let _ = inner
            .state_tx
            .send(ConnectionState::Reconnecting { attempt });

        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
            }
        }
    }
}

enum ConnectionOutcome {
    Cancelled,
    Disconnected(String),
}

async fn run_single_connection(
    inner: &Arc<Inner>,
    url: &str,
    token: &str,
    cancel_rx: &mut watch::Receiver<bool>,
    attempt: &mut u32,
) -> ConnectionOutcome {
    let mut request = match url.into_client_request() {
        Ok(req) => req,
        Err(e) => return ConnectionOutcome::Disconnected(format!("bad ws request: {e}")),
    };
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(WS_SUBPROTOCOL),
    );
    request
        .headers_mut()
        .insert("Origin", HeaderValue::from_static(WS_ORIGIN));

    let ws_stream = tokio::select! {
        res = tokio::time::timeout(inner.options.request_timeout, connect_async(request)) => {
            match res {
                Ok(Ok((stream, _))) => stream,
                Ok(Err(e)) => return ConnectionOutcome::Disconnected(format!("connect error: {e}")),
                Err(_) => return ConnectionOutcome::Disconnected("connect timeout".into()),
            }
        }
        _ = cancel_rx.changed() => {
            return ConnectionOutcome::Cancelled;
        }
    };

    let (mut ws_sink, mut ws_stream) = ws_stream.split();
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Message>(64);
    let pending = Arc::new(PendingMap::new());
    let session = Arc::new(ActiveSession {
        outbound: outbound_tx.clone(),
        pending: Arc::clone(&pending),
        token: token.to_owned(),
        serial: RwLock::new(None),
    });

    if let Ok(mut guard) = inner.active_session.write() {
        *guard = Some(Arc::clone(&session));
    }

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = outbound_rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
        let _ = ws_sink.close().await;
    });

    let cache_for_reader = Arc::clone(&inner.cache);
    let pending_for_reader = Arc::clone(&pending);
    let reader_task = tokio::spawn(async move {
        while let Some(frame) = ws_stream.next().await {
            match frame {
                Ok(Message::Text(text)) => {
                    handle_incoming_text(&text, &pending_for_reader, &cache_for_reader);
                }
                Ok(Message::Binary(bin)) => {
                    if let Ok(text) = std::str::from_utf8(&bin) {
                        handle_incoming_text(text, &pending_for_reader, &cache_for_reader);
                    }
                }
                Ok(Message::Close(_)) => break,
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => {}
                Err(_) => break,
            }
        }
    });

    // Authenticate & discover hub serial via `hub.list`, then load full catalog.
    let init_res = tokio::select! {
        res = bootstrap_session(&session, &inner.cache, inner.options.request_timeout) => res,
        _ = cancel_rx.changed() => {
            cleanup_session(inner, &session, &pending, writer_task, reader_task);
            return ConnectionOutcome::Cancelled;
        }
    };

    if let Err(err) = init_res {
        cleanup_session(inner, &session, &pending, writer_task, reader_task);
        return ConnectionOutcome::Disconnected(err.to_string());
    }

    // Connected and catalog hydrated: reset backoff!
    *attempt = 0;
    let _ = inner.state_tx.send(ConnectionState::Connected);
    eprintln!("spruthub: connected and catalog synced");

    let mut heartbeat = tokio::time::interval(inner.options.heartbeat_interval);
    heartbeat.tick().await; // skip immediate tick

    let mut reader_task = reader_task;
    let mut writer_task = writer_task;

    let outcome = loop {
        tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break ConnectionOutcome::Cancelled;
                }
            }
            _ = &mut reader_task => {
                break ConnectionOutcome::Disconnected("peer closed stream".into());
            }
            _ = &mut writer_task => {
                break ConnectionOutcome::Disconnected("writer closed".into());
            }
            _ = heartbeat.tick() => {
                if outbound_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break ConnectionOutcome::Disconnected("heartbeat send failed".into());
                }
            }
        }
    };

    if let Ok(mut guard) = inner.active_session.write()
        && guard.as_ref().is_some_and(|s| Arc::ptr_eq(s, &session))
    {
        *guard = None;
    }
    pending.fail_all(&SprutError::NotConnected);
    drop(outbound_tx);
    writer_task.abort();
    reader_task.abort();

    outcome
}

fn cleanup_session(
    inner: &Arc<Inner>,
    session: &Arc<ActiveSession>,
    pending: &Arc<PendingMap>,
    writer_task: JoinHandle<()>,
    reader_task: JoinHandle<()>,
) {
    if let Ok(mut guard) = inner.active_session.write()
        && guard.as_ref().is_some_and(|s| Arc::ptr_eq(s, session))
    {
        *guard = None;
    }
    pending.fail_all(&SprutError::NotConnected);
    writer_task.abort();
    reader_task.abort();
}

async fn bootstrap_session(
    session: &ActiveSession,
    cache: &Arc<RwLock<CatalogCache>>,
    timeout: Duration,
) -> Result<(), SprutError> {
    let hub_result = session.call("hub", "list", json!({}), timeout).await?;
    let hub_data = unwrap_rpc_result(&hub_result, "hub", "list");
    let hubs: Vec<HubInfo> = hub_data
        .get("hubs")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| SprutError::Protocol(format!("parse hub.list: {e}")))?
        .unwrap_or_default();

    let hub = hubs
        .into_iter()
        .next()
        .filter(|h| !h.serial.is_empty())
        .ok_or_else(|| SprutError::AuthFailed("hub.list returned no hub serial".into()))?;

    if let Ok(mut serial_guard) = session.serial.write() {
        *serial_guard = Some(hub.serial.clone());
    }

    fetch_and_store_catalog(session, cache, Some(hub), timeout).await
}

async fn fetch_and_store_catalog(
    session: &ActiveSession,
    cache: &Arc<RwLock<CatalogCache>>,
    hub: Option<HubInfo>,
    timeout: Duration,
) -> Result<(), SprutError> {
    let acc_result = session
        .call(
            "accessory",
            "list",
            json!({ "expand": "services,characteristics" }),
            timeout,
        )
        .await?;
    let acc_data = unwrap_rpc_result(&acc_result, "accessory", "list");
    let accessories: Vec<Accessory> = acc_data
        .get("accessories")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| SprutError::Protocol(format!("parse accessory.list: {e}")))?
        .unwrap_or_default();

    let room_result = session.call("room", "list", json!({}), timeout).await?;
    let room_data = unwrap_rpc_result(&room_result, "room", "list");
    let rooms: Vec<Room> = room_data
        .get("rooms")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| SprutError::Protocol(format!("parse room.list: {e}")))?
        .unwrap_or_default();

    let scenario_result = session.call("scenario", "list", json!({}), timeout).await?;
    let scenario_data = unwrap_rpc_result(&scenario_result, "scenario", "list");
    let scenarios: Vec<Scenario> = scenario_data
        .get("scenarios")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| SprutError::Protocol(format!("parse scenario.list: {e}")))?
        .unwrap_or_default();

    // Optional: hubs that implement `group.list` populate cached groups;
    // hubs that reject it leave groups empty without aborting sync.
    let groups: Vec<Group> = match session.call("group", "list", json!({}), timeout).await {
        Ok(group_result) => {
            let group_data = unwrap_rpc_result(&group_result, "group", "list");
            group_data
                .get("groups")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default()
        }
        Err(_) => Vec::new(),
    };

    if let Ok(mut guard) = cache.write() {
        guard.replace_catalog(hub, accessories, rooms, groups, scenarios);
    }

    Ok(())
}

fn handle_incoming_text(text: &str, pending: &PendingMap, cache: &Arc<RwLock<CatalogCache>>) {
    let Ok(msg) = serde_json::from_str::<Value>(text) else {
        return;
    };

    // Streaming event: update cached characteristic state when applicable.
    if let Some(event) = msg.get("event") {
        handle_streaming_event(event, cache);
        return;
    }

    let Some(id) = msg.get("id").and_then(Value::as_u64) else {
        return;
    };

    if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
        let code = err_val.get("code").and_then(Value::as_i64).unwrap_or(-1);
        let message = err_val
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_owned();
        let err = if code == ERR_INVALID_TOKEN {
            SprutError::AuthFailed("invalid or expired token".into())
        } else {
            SprutError::Rpc { code, message }
        };
        pending.resolve(id, Err(err));
        return;
    }

    let result = msg.get("result").cloned().unwrap_or(Value::Null);
    pending.resolve(id, Ok(result));
}

fn handle_streaming_event(event: &Value, cache: &Arc<RwLock<CatalogCache>>) {
    let Some(ch) = event
        .get("characteristic")
        .or_else(|| event.get("characteristics"))
    else {
        return;
    };

    let items: Vec<&Value> = if let Some(arr) = ch.as_array() {
        arr.iter().collect()
    } else {
        vec![ch]
    };

    let Ok(mut guard) = cache.write() else {
        return;
    };

    for item in items {
        let (Some(a_id), Some(s_id), Some(c_id)) = (
            item.get("aId").and_then(Value::as_i64),
            item.get("sId").and_then(Value::as_i64),
            item.get("cId").and_then(Value::as_i64),
        ) else {
            continue;
        };
        let value = item
            .get("control")
            .and_then(|c| c.get("value"))
            .or_else(|| item.get("value"))
            .and_then(ControlValue::from_json);
        if let Some(val) = value {
            guard.update_characteristic_value(a_id, s_id, c_id, val);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_exponential_and_bounded() {
        let cfg = BackoffConfig {
            base: Duration::from_millis(50),
            max: Duration::from_millis(200),
        };
        assert_eq!(cfg.delay_for_attempt(0), Duration::from_millis(50));
        assert_eq!(cfg.delay_for_attempt(1), Duration::from_millis(100));
        assert_eq!(cfg.delay_for_attempt(2), Duration::from_millis(200));
        assert_eq!(cfg.delay_for_attempt(3), Duration::from_millis(200));
        assert_eq!(cfg.delay_for_attempt(50), Duration::from_millis(200));
    }
}
