use crate::cache::CatalogCache;
use crate::config::{DecorativeLights, PluginConfig};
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

#[derive(Debug, Clone)]
struct CharacteristicEvent {
    a_id: i64,
    s_id: i64,
    c_id: i64,
    value: ControlValue,
}

type SyncBuffer = Arc<Mutex<Option<Vec<CharacteristicEvent>>>>;

struct SessionTasks {
    writer: JoinHandle<()>,
    reader: JoinHandle<()>,
}

impl Drop for SessionTasks {
    fn drop(&mut self) {
        self.writer.abort();
        self.reader.abort();
    }
}

struct SyncGuard<'a> {
    buffer: &'a SyncBuffer,
    active: bool,
}

impl<'a> SyncGuard<'a> {
    fn start(buffer: &'a SyncBuffer) -> Self {
        if let Ok(mut guard) = buffer.lock() {
            *guard = Some(Vec::new());
        }
        Self {
            buffer,
            active: true,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_and_replace(
        mut self,
        cache: &Arc<RwLock<CatalogCache>>,
        current_epoch: &AtomicU64,
        expected_epoch: u64,
        hub: Option<HubInfo>,
        accessories: Vec<Accessory>,
        rooms: Vec<Room>,
        groups: Vec<Group>,
        scenarios: Vec<Scenario>,
    ) {
        self.active = false;
        let Ok(mut buf_guard) = self.buffer.lock() else {
            return;
        };
        let buffered = buf_guard.take().unwrap_or_default();
        // Lock ordering is always sync_buffer -> cache. Check epoch under the
        // cache write lock so a concurrent configure/shutdown clear can never
        // be overwritten by a stale snapshot.
        if let Ok(mut cache_guard) = cache.write() {
            if current_epoch.load(Ordering::Acquire) != expected_epoch {
                return;
            }
            cache_guard.replace_catalog(hub, accessories, rooms, groups, scenarios);
            for ev in buffered {
                cache_guard.update_characteristic_value(ev.a_id, ev.s_id, ev.c_id, ev.value);
            }
        }
    }
}

impl Drop for SyncGuard<'_> {
    fn drop(&mut self) {
        if self.active
            && let Ok(mut guard) = self.buffer.lock()
        {
            *guard = None;
        }
    }
}

fn tag_stage(err: SprutError, stage: &'static str) -> SprutError {
    match err {
        SprutError::Rpc { code, .. } => SprutError::Rpc {
            code,
            stage: Some(stage.to_owned()),
        },
        other => other,
    }
}

struct ActiveSession {
    epoch: u64,
    outbound: mpsc::Sender<Message>,
    pending: Arc<PendingMap>,
    sync_buffer: SyncBuffer,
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
        let deadline = tokio::time::Instant::now() + timeout;
        let (tx, rx) = oneshot::channel();
        let id = self.pending.allocate(tx);
        let serial = self.serial.read().ok().and_then(|g| g.clone());
        let payload = build_rpc_request(id, &self.token, serial.as_deref(), group, op, args);
        let text = match serde_json::to_string(&payload) {
            Ok(t) => t,
            Err(_) => {
                self.pending.remove(id);
                return Err(SprutError::Protocol("serialize rpc request failed".into()));
            }
        };

        match tokio::time::timeout_at(deadline, self.outbound.send(Message::Text(text.into())))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                self.pending.remove(id);
                return Err(SprutError::NotConnected);
            }
            Err(_) => {
                self.pending.remove(id);
                return Err(SprutError::QueueTimeout);
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => {
                self.pending.remove(id);
                Err(SprutError::NotConnected)
            }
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
    decorative_lights: RwLock<DecorativeLights>,
    state_tx: watch::Sender<ConnectionState>,
    state_rx: watch::Receiver<ConnectionState>,
    epoch: Arc<AtomicU64>,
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
                decorative_lights: RwLock::new(DecorativeLights::default()),
                state_tx,
                state_rx,
                epoch: Arc::new(AtomicU64::new(0)),
                active_session: RwLock::new(None),
                supervisor: Mutex::new(None),
            }),
        }
    }

    pub fn cache(&self) -> Arc<RwLock<CatalogCache>> {
        Arc::clone(&self.inner.cache)
    }

    pub fn decorative_lights(&self) -> DecorativeLights {
        self.inner
            .decorative_lights
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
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
        if let Ok(mut deco) = self.inner.decorative_lights.write() {
            *deco = cfg.decorative_lights.clone();
        }

        let prev = {
            let mut guard = self.inner.supervisor.lock().expect("supervisor lock");
            if let Some(existing) = guard.as_mut()
                && existing.config.host == cfg.host
                && existing.config.token == cfg.token
            {
                existing.config.decorative_lights = cfg.decorative_lights;
                return;
            }
            guard.take()
        };

        let host_changed = prev
            .as_ref()
            .map(|p| p.config.host != cfg.host)
            .unwrap_or(false);

        // Invalidate any in-flight reader/sync task atomically with cache clearing
        // under the cache write lock so stale writers cannot race past the clear.
        let should_clear = host_changed || cfg.host.is_empty() || cfg.token.is_empty();
        let new_epoch = {
            let mut cache = self.inner.cache.write().expect("cache lock");
            let next = self.inner.epoch.fetch_add(1, Ordering::AcqRel) + 1;
            if should_clear {
                cache.clear();
            }
            next
        };

        if let Some(old) = prev {
            let _ = old.cancel_tx.send(true);
            old.task.abort();
        }

        if let Ok(mut session_guard) = self.inner.active_session.write()
            && let Some(old_session) = session_guard.take()
        {
            old_session.pending.fail_all(&SprutError::Cancelled);
        }

        if cfg.host.is_empty() || cfg.token.is_empty() {
            let _ = self.inner.state_tx.send(ConnectionState::Unconfigured);
            return;
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let inner = Arc::clone(&self.inner);
        let task_cfg = cfg.clone();
        let task = tokio::spawn(async move {
            run_supervisor(inner, task_cfg, new_epoch, cancel_rx).await;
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
        {
            let _cache = self.inner.cache.write().expect("cache lock");
            self.inner.epoch.fetch_add(1, Ordering::AcqRel);
        }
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
            &self.inner.epoch,
            hub,
            self.inner.options.request_timeout,
        )
        .await
    }
}

async fn run_supervisor(
    inner: Arc<Inner>,
    cfg: PluginConfig,
    epoch: u64,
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
        if *cancel_rx.borrow() || inner.epoch.load(Ordering::Acquire) != epoch {
            break;
        }

        let state = if attempt == 0 {
            ConnectionState::Connecting
        } else {
            ConnectionState::Reconnecting { attempt }
        };
        let _ = inner.state_tx.send(state);

        match run_single_connection(
            &inner,
            &url,
            &cfg.token,
            epoch,
            &mut cancel_rx,
            &mut attempt,
        )
        .await
        {
            ConnectionOutcome::Cancelled => break,
            ConnectionOutcome::Disconnected(reason) => {
                eprintln!("spruthub: disconnected ({reason}), attempt={attempt}");
            }
        }

        if *cancel_rx.borrow() || inner.epoch.load(Ordering::Acquire) != epoch {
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
    epoch: u64,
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

    if inner.epoch.load(Ordering::Acquire) != epoch || *cancel_rx.borrow() {
        return ConnectionOutcome::Cancelled;
    }

    let (mut ws_sink, mut ws_stream) = ws_stream.split();
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Message>(64);
    let pending = Arc::new(PendingMap::new());
    let sync_buffer: SyncBuffer = Arc::new(Mutex::new(None));
    let session = Arc::new(ActiveSession {
        epoch,
        outbound: outbound_tx.clone(),
        pending: Arc::clone(&pending),
        sync_buffer: Arc::clone(&sync_buffer),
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
    let sync_for_reader = Arc::clone(&sync_buffer);
    let epoch_for_reader = Arc::clone(&inner.epoch);
    let reader_task = tokio::spawn(async move {
        while let Some(frame) = ws_stream.next().await {
            if epoch_for_reader.load(Ordering::Acquire) != epoch {
                break;
            }
            match frame {
                Ok(Message::Text(text)) => {
                    handle_incoming_text(
                        &text,
                        &pending_for_reader,
                        &cache_for_reader,
                        &sync_for_reader,
                        &epoch_for_reader,
                        epoch,
                    );
                }
                Ok(Message::Binary(bin)) => {
                    if let Ok(text) = std::str::from_utf8(&bin) {
                        handle_incoming_text(
                            text,
                            &pending_for_reader,
                            &cache_for_reader,
                            &sync_for_reader,
                            &epoch_for_reader,
                            epoch,
                        );
                    }
                }
                Ok(Message::Close(_)) => break,
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => {}
                Err(_) => break,
            }
        }
    });

    // Guard aborts both reader and writer tasks on every exit path, including
    // supervisor `task.abort()`, dropping the WebSocket stream and closing the socket.
    let mut tasks = SessionTasks {
        writer: writer_task,
        reader: reader_task,
    };

    // Authenticate & discover hub serial via `hub.list`, then load full catalog.
    let init_res = tokio::select! {
        res = bootstrap_session(&session, &inner.cache, &inner.epoch, inner.options.request_timeout) => res,
        _ = cancel_rx.changed() => {
            cleanup_session(inner, &session, &pending);
            return ConnectionOutcome::Cancelled;
        }
    };

    if let Err(err) = init_res {
        cleanup_session(inner, &session, &pending);
        return ConnectionOutcome::Disconnected(err.to_string());
    }

    if inner.epoch.load(Ordering::Acquire) != epoch || *cancel_rx.borrow() {
        cleanup_session(inner, &session, &pending);
        return ConnectionOutcome::Cancelled;
    }

    // Connected and catalog hydrated: reset backoff!
    *attempt = 0;
    let _ = inner.state_tx.send(ConnectionState::Connected);
    eprintln!("spruthub: connected and catalog synced");

    let mut heartbeat = tokio::time::interval(inner.options.heartbeat_interval);
    heartbeat.tick().await; // skip immediate tick

    let outcome = loop {
        tokio::select! {
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break ConnectionOutcome::Cancelled;
                }
            }
            _ = &mut tasks.reader => {
                break ConnectionOutcome::Disconnected("peer closed stream".into());
            }
            _ = &mut tasks.writer => {
                break ConnectionOutcome::Disconnected("writer closed".into());
            }
            _ = heartbeat.tick() => {
                if outbound_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break ConnectionOutcome::Disconnected("heartbeat send failed".into());
                }
            }
        }
    };

    cleanup_session(inner, &session, &pending);
    drop(outbound_tx);
    drop(tasks);

    outcome
}

fn cleanup_session(inner: &Arc<Inner>, session: &Arc<ActiveSession>, pending: &Arc<PendingMap>) {
    if let Ok(mut guard) = inner.active_session.write()
        && guard.as_ref().is_some_and(|s| Arc::ptr_eq(s, session))
    {
        *guard = None;
    }
    pending.fail_all(&SprutError::NotConnected);
}

async fn bootstrap_session(
    session: &ActiveSession,
    cache: &Arc<RwLock<CatalogCache>>,
    current_epoch: &AtomicU64,
    timeout: Duration,
) -> Result<(), SprutError> {
    let hub_result = session
        .call("hub", "list", json!({}), timeout)
        .await
        .map_err(|e| tag_stage(e, "hub.list"))?;
    let hub_data = unwrap_rpc_result(&hub_result, "hub", "list");
    let hubs: Vec<HubInfo> = hub_data
        .get("hubs")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| SprutError::Protocol("parse hub.list: invalid schema".into()))?
        .unwrap_or_default();

    let hub = hubs
        .into_iter()
        .next()
        .filter(|h| !h.serial.is_empty())
        .ok_or_else(|| SprutError::AuthFailed("hub.list returned no hub serial".into()))?;

    if let Ok(mut serial_guard) = session.serial.write() {
        *serial_guard = Some(hub.serial.clone());
    }

    fetch_and_store_catalog(session, cache, current_epoch, Some(hub), timeout).await
}

async fn fetch_and_store_catalog(
    session: &ActiveSession,
    cache: &Arc<RwLock<CatalogCache>>,
    current_epoch: &AtomicU64,
    hub: Option<HubInfo>,
    timeout: Duration,
) -> Result<(), SprutError> {
    let sync_guard = SyncGuard::start(&session.sync_buffer);

    let acc_result = session
        .call(
            "accessory",
            "list",
            json!({ "expand": "services,characteristics" }),
            timeout,
        )
        .await
        .map_err(|e| tag_stage(e, "accessory.list"))?;
    let acc_data = unwrap_rpc_result(&acc_result, "accessory", "list");
    let accessories: Vec<Accessory> = acc_data
        .get("accessories")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| SprutError::Protocol("parse accessory.list: invalid schema".into()))?
        .unwrap_or_default();

    let room_result = session
        .call("room", "list", json!({}), timeout)
        .await
        .map_err(|e| tag_stage(e, "room.list"))?;
    let room_data = unwrap_rpc_result(&room_result, "room", "list");
    let rooms: Vec<Room> = room_data
        .get("rooms")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| SprutError::Protocol("parse room.list: invalid schema".into()))?
        .unwrap_or_default();

    let scenario_result = session
        .call("scenario", "list", json!({}), timeout)
        .await
        .map_err(|e| tag_stage(e, "scenario.list"))?;
    let scenario_data = unwrap_rpc_result(&scenario_result, "scenario", "list");
    let scenarios: Vec<Scenario> = scenario_data
        .get("scenarios")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| SprutError::Protocol("parse scenario.list: invalid schema".into()))?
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

    sync_guard.finish_and_replace(
        cache,
        current_epoch,
        session.epoch,
        hub,
        accessories,
        rooms,
        groups,
        scenarios,
    );

    Ok(())
}

fn handle_incoming_text(
    text: &str,
    pending: &PendingMap,
    cache: &Arc<RwLock<CatalogCache>>,
    sync_buffer: &SyncBuffer,
    current_epoch: &AtomicU64,
    expected_epoch: u64,
) {
    let Ok(msg) = serde_json::from_str::<Value>(text) else {
        return;
    };

    // Streaming event: update cached characteristic state when applicable.
    if let Some(event) = msg.get("event") {
        handle_streaming_event(event, cache, sync_buffer, current_epoch, expected_epoch);
        return;
    }

    let Some(id) = msg.get("id").and_then(Value::as_u64) else {
        return;
    };

    if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
        let code = err_val.get("code").and_then(Value::as_i64).unwrap_or(-1);
        // Never retain or log arbitrary server error.message text because a hub
        // may echo request parameters containing the auth token.
        let err = if code == ERR_INVALID_TOKEN {
            SprutError::AuthFailed("invalid or expired token".into())
        } else {
            SprutError::Rpc { code, stage: None }
        };
        pending.resolve(id, Err(err));
        return;
    }

    let result = msg.get("result").cloned().unwrap_or(Value::Null);
    pending.resolve(id, Ok(result));
}

fn handle_streaming_event(
    event: &Value,
    cache: &Arc<RwLock<CatalogCache>>,
    sync_buffer: &SyncBuffer,
    current_epoch: &AtomicU64,
    expected_epoch: u64,
) {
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

    let mut parsed = Vec::new();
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
        if let Some(value) = value {
            parsed.push(CharacteristicEvent {
                a_id,
                s_id,
                c_id,
                value,
            });
        }
    }

    if parsed.is_empty() {
        return;
    }

    // Lock ordering is always sync_buffer -> cache. Check epoch under the
    // cache write lock so stale events can never land after configure/shutdown.
    let Ok(mut buf_guard) = sync_buffer.lock() else {
        return;
    };
    if let Ok(mut guard) = cache.write() {
        if current_epoch.load(Ordering::Acquire) != expected_epoch {
            return;
        }
        if let Some(buf) = buf_guard.as_mut() {
            buf.extend(parsed.iter().cloned());
        }
        for ev in parsed {
            guard.update_characteristic_value(ev.a_id, ev.s_id, ev.c_id, ev.value);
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

    #[test]
    fn stale_epoch_does_not_overwrite_cleared_cache() {
        let cache = Arc::new(RwLock::new(CatalogCache::new()));
        let epoch = AtomicU64::new(2);
        let sync_buffer: SyncBuffer = Arc::new(Mutex::new(None));

        let guard = SyncGuard::start(&sync_buffer);
        guard.finish_and_replace(
            &cache,
            &epoch,
            1, // stale epoch
            Some(HubInfo {
                serial: "OLD-HUB".into(),
                name: "Old".into(),
                online: true,
                ..Default::default()
            }),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );

        assert!(!cache.read().unwrap().is_ready());
        assert!(cache.read().unwrap().hub().is_none());
    }

    #[tokio::test]
    async fn malformed_hub_list_schema_does_not_leak_payload() {
        let fake_token = "secret-token-in-bad-hub-list";
        let (tx, mut rx) = mpsc::channel::<Message>(4);
        let pending = Arc::new(PendingMap::new());
        let session = ActiveSession {
            epoch: 1,
            outbound: tx,
            pending: Arc::clone(&pending),
            sync_buffer: Arc::new(Mutex::new(None)),
            token: fake_token.into(),
            serial: RwLock::new(None),
        };
        let cache = Arc::new(RwLock::new(CatalogCache::new()));
        let epoch = AtomicU64::new(1);

        let responder = tokio::spawn(async move {
            if let Some(Message::Text(text)) = rx.recv().await {
                let req: Value = serde_json::from_str(&text).unwrap();
                let id = req["id"].as_u64().unwrap();
                pending.resolve(
                    id,
                    Ok(json!({
                        "hub": {
                            "list": {
                                "hubs": format!("unexpected string echoing {fake_token}")
                            }
                        }
                    })),
                );
            }
        });

        let err = bootstrap_session(&session, &cache, &epoch, Duration::from_secs(1))
            .await
            .expect_err("expected parse error");
        responder.await.unwrap();

        assert_eq!(
            err,
            SprutError::Protocol("parse hub.list: invalid schema".into())
        );
        assert!(!format!("{err}").contains(fake_token));
        assert!(!format!("{err:?}").contains(fake_token));
    }

    #[tokio::test]
    async fn call_times_out_on_full_outbound_queue_and_cleans_pending() {
        let (tx, _rx) = mpsc::channel::<Message>(1);
        // Pre-fill the outbound channel with no consumer reading from `_rx`.
        tx.try_send(Message::Text("blocker".into()))
            .expect("channel has capacity 1");

        let pending = Arc::new(PendingMap::new());
        let session = ActiveSession {
            epoch: 1,
            outbound: tx,
            pending: Arc::clone(&pending),
            sync_buffer: Arc::new(Mutex::new(None)),
            token: "fake-token".into(),
            serial: RwLock::new(None),
        };

        let started = tokio::time::Instant::now();
        let err = session
            .call(
                "characteristic",
                "update",
                json!({ "aId": 1, "sId": 2, "cId": 3, "control": { "value": { "boolValue": false } } }),
                Duration::from_millis(60),
            )
            .await
            .expect_err("expected queue timeout when outbound channel is full");

        assert_eq!(err, SprutError::QueueTimeout);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "call did not honor deadline on full queue: {:?}",
            started.elapsed()
        );
        assert!(
            pending.entries.lock().unwrap().is_empty(),
            "pending map must be cleaned up on queue timeout"
        );
    }
}
