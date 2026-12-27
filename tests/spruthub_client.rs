use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use yajarvis_spruthub::client::{BackoffConfig, ClientOptions, ConnectionState, SprutClient};
use yajarvis_spruthub::config::PluginConfig;
use yajarvis_spruthub::protocol::{ControlValue, SprutError, WS_ORIGIN, WS_SUBPROTOCOL};

struct MockHub {
    addr: std::net::SocketAddr,
    connections: Arc<AtomicUsize>,
    active_connections: Arc<AtomicUsize>,
    saw_subprotocol: Arc<AtomicBool>,
    saw_origin: Arc<AtomicBool>,
    saw_serial_on_catalog: Arc<AtomicBool>,
    emit_between_catalog: Arc<AtomicBool>,
    echo_error_code: Arc<std::sync::Mutex<Option<(i64, String)>>>,
    drop_tx: watch::Sender<u64>,
    push_event_tx: watch::Sender<Option<(u64, Value)>>,
    version: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockHub {
    async fn start(
        serial: &'static str,
        expected_token: &'static str,
        room_name: &'static str,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let active_connections = Arc::new(AtomicUsize::new(0));
        let saw_subprotocol = Arc::new(AtomicBool::new(false));
        let saw_origin = Arc::new(AtomicBool::new(false));
        let saw_serial_on_catalog = Arc::new(AtomicBool::new(false));
        let emit_between_catalog = Arc::new(AtomicBool::new(false));
        let echo_error_code: Arc<std::sync::Mutex<Option<(i64, String)>>> =
            Arc::new(std::sync::Mutex::new(None));
        let version = Arc::new(AtomicUsize::new(1));
        let (drop_tx, drop_rx) = watch::channel(0u64);
        let (push_event_tx, push_event_rx) = watch::channel::<Option<(u64, Value)>>(None);

        let conns_clone = Arc::clone(&connections);
        let active_clone = Arc::clone(&active_connections);
        let sub_clone = Arc::clone(&saw_subprotocol);
        let orig_clone = Arc::clone(&saw_origin);
        let serial_clone = Arc::clone(&saw_serial_on_catalog);
        let emit_clone = Arc::clone(&emit_between_catalog);
        let echo_clone = Arc::clone(&echo_error_code);
        let ver_clone = Arc::clone(&version);

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                conns_clone.fetch_add(1, Ordering::SeqCst);
                let active_inner = Arc::clone(&active_clone);
                let sub_inner = Arc::clone(&sub_clone);
                let orig_inner = Arc::clone(&orig_clone);
                let serial_inner = Arc::clone(&serial_clone);
                let emit_inner = Arc::clone(&emit_clone);
                let echo_inner = Arc::clone(&echo_clone);
                let ver_inner = Arc::clone(&ver_clone);
                let mut my_drop_rx = drop_rx.clone();
                let my_drop_seen = *my_drop_rx.borrow();
                let mut my_push_rx = push_event_rx.clone();

                tokio::spawn(async move {
                    let callback = |req: &Request, mut response: Response| {
                        assert_eq!(req.uri().path(), "/spruthub");
                        if let Some(proto) = req.headers().get("sec-websocket-protocol")
                            && proto.to_str().ok() == Some(WS_SUBPROTOCOL)
                        {
                            sub_inner.store(true, Ordering::SeqCst);
                            response
                                .headers_mut()
                                .insert("sec-websocket-protocol", proto.clone());
                        }
                        if let Some(orig) = req.headers().get("origin")
                            && orig.to_str().ok() == Some(WS_ORIGIN)
                        {
                            orig_inner.store(true, Ordering::SeqCst);
                        }
                        Ok(response)
                    };

                    let Ok(ws) = accept_hdr_async(stream, callback).await else {
                        return;
                    };
                    active_inner.fetch_add(1, Ordering::SeqCst);
                    let (mut sink, mut stream) = ws.split();

                    loop {
                        tokio::select! {
                            _ = my_drop_rx.changed() => {
                                if *my_drop_rx.borrow() != my_drop_seen {
                                    let _ = sink.close().await;
                                    break;
                                }
                            }
                            changed = my_push_rx.changed() => {
                                if changed.is_err() {
                                    break;
                                }
                                let payload = my_push_rx.borrow().as_ref().map(|(_, v)| v.clone());
                                if let Some(ev) = payload
                                    && sink.send(Message::Text(ev.to_string().into())).await.is_err()
                                {
                                    break;
                                }
                            }
                            msg = stream.next() => {
                                let Some(Ok(Message::Text(text))) = msg else {
                                    break;
                                };
                                let Ok(req) = serde_json::from_str::<Value>(&text) else {
                                    continue;
                                };
                                let id = req["id"].as_u64().unwrap_or(0);
                                let token = req["token"].as_str().unwrap_or("");
                                let params = &req["params"];

                                let echo_err = echo_inner.lock().unwrap().clone();
                                if let Some((code, msg)) = echo_err {
                                    let err = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": { "code": code, "message": msg }
                                    });
                                    let _ = sink.send(Message::Text(err.to_string().into())).await;
                                    continue;
                                }

                                if token != expected_token {
                                    let err = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": { "code": -666003, "message": "Invalid token" }
                                    });
                                    let _ = sink.send(Message::Text(err.to_string().into())).await;
                                    continue;
                                }

                                let reply = if params.get("hub").and_then(|h| h.get("list")).is_some() {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "hub": {
                                                "list": {
                                                    "hubs": [{
                                                        "serial": serial,
                                                        "name": format!("Hub {serial}"),
                                                        "online": true
                                                    }]
                                                }
                                            }
                                        }
                                    })
                                } else if params.get("accessory").and_then(|a| a.get("list")).is_some() {
                                    if req["serial"].as_str() == Some(serial) {
                                        serial_inner.store(true, Ordering::SeqCst);
                                    }
                                    let v = ver_inner.load(Ordering::SeqCst);
                                    let lamp_on = v >= 2;
                                    let mut accessories = vec![json!({
                                        "id": 10,
                                        "name": "Люстра",
                                        "roomId": 1,
                                        "online": true,
                                        "services": [{
                                            "aId": 10,
                                            "sId": 2,
                                            "name": "Свет",
                                            "type": "Lightbulb",
                                            "characteristics": [{
                                                "aId": 10,
                                                "sId": 2,
                                                "cId": 3,
                                                "control": {
                                                    "name": "On",
                                                    "type": "On",
                                                    "value": { "boolValue": lamp_on },
                                                    "read": true,
                                                    "write": true,
                                                    "events": true
                                                }
                                            }]
                                        }]
                                    })];
                                    if v >= 2 {
                                        accessories.push(json!({
                                            "id": 20,
                                            "name": "Торшер",
                                            "roomId": 1,
                                            "online": true,
                                            "services": []
                                        }));
                                    }
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "accessory": { "list": { "accessories": accessories } }
                                        }
                                    })
                                } else if params.get("room").and_then(|r| r.get("list")).is_some() {
                                    // Optionally emit a streaming event BEFORE sending room.list reply
                                    // to verify events arriving mid-sync are replayed after replace_catalog.
                                    if emit_inner.load(Ordering::SeqCst) {
                                        let ev = json!({
                                            "event": {
                                                "characteristic": {
                                                    "aId": 10,
                                                    "sId": 2,
                                                    "cId": 3,
                                                    "control": { "value": { "boolValue": true } }
                                                }
                                            }
                                        });
                                        let _ = sink.send(Message::Text(ev.to_string().into())).await;
                                        tokio::time::sleep(Duration::from_millis(20)).await;
                                    }
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "room": { "list": { "rooms": [{ "id": 1, "name": room_name, "visible": true }] } }
                                        }
                                    })
                                } else if params.get("scenario").and_then(|s| s.get("list")).is_some() {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "scenario": { "list": { "scenarios": [{ "index": "sc-1", "name": "Вечер", "type": "BLOCK", "active": true }] } }
                                        }
                                    })
                                } else if params.get("group").and_then(|g| g.get("list")).is_some() {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "group": { "list": { "groups": [{ "id": 7, "name": "Свет", "roomId": 1, "accessoryIds": [10] }] } }
                                        }
                                    })
                                } else {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": { "code": -32601, "message": "Method not found" }
                                    })
                                };

                                if sink.send(Message::Text(reply.to_string().into())).await.is_err() {
                                    break;
                                }

                                // Emit a streaming event after group.list on version 1.
                                if params.get("group").and_then(|g| g.get("list")).is_some()
                                    && ver_inner.load(Ordering::SeqCst) == 1
                                    && !emit_inner.load(Ordering::SeqCst)
                                {
                                    let ev = json!({
                                        "event": {
                                            "characteristic": {
                                                "aId": 10,
                                                "sId": 2,
                                                "cId": 3,
                                                "control": { "value": { "boolValue": true } }
                                            }
                                        }
                                    });
                                    let _ = sink.send(Message::Text(ev.to_string().into())).await;
                                }
                            }
                        }
                    }

                    active_inner.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        Self {
            addr,
            connections,
            active_connections,
            saw_subprotocol,
            saw_origin,
            saw_serial_on_catalog,
            emit_between_catalog,
            echo_error_code,
            drop_tx,
            push_event_tx,
            version,
            _task: task,
        }
    }

    fn host(&self) -> String {
        self.addr.to_string()
    }

    fn drop_connections(&self) {
        let next = self.drop_tx.borrow().wrapping_add(1);
        let _ = self.drop_tx.send(next);
    }

    fn push_event(&self, event: Value) {
        let next = self
            .push_event_tx
            .borrow()
            .as_ref()
            .map(|(n, _)| n + 1)
            .unwrap_or(1);
        let _ = self.push_event_tx.send(Some((next, event)));
    }
}

async fn wait_for<F>(desc: &str, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if cond() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {desc}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn connects_caches_catalog_reconnects_and_switches_host_cleanly() {
    let hub_a = MockHub::start("SH-A", "fake-token-a", "Гостиная").await;
    let hub_b = MockHub::start("SH-B", "fake-token-b", "Спальня").await;

    let client = SprutClient::new(ClientOptions {
        backoff: BackoffConfig {
            base: Duration::from_millis(30),
            max: Duration::from_millis(120),
        },
        request_timeout: Duration::from_secs(2),
        heartbeat_interval: Duration::from_secs(60),
    });

    client.configure(PluginConfig {
        host: hub_a.host(),
        token: "fake-token-a".into(),
        ..Default::default()
    });

    wait_for("hub A connected", || {
        client.state() == ConnectionState::Connected
    })
    .await;

    assert!(hub_a.saw_subprotocol.load(Ordering::SeqCst));
    assert!(hub_a.saw_origin.load(Ordering::SeqCst));
    assert!(hub_a.saw_serial_on_catalog.load(Ordering::SeqCst));

    // Verify full catalog cache hydrated from hub A.
    {
        let cache = client.cache();
        let guard = cache.read().unwrap();
        assert_eq!(guard.hub().unwrap().serial, "SH-A");
        assert_eq!(guard.accessories().len(), 1);
        assert_eq!(guard.rooms()[0].name, "Гостиная");
        assert_eq!(guard.groups().len(), 1);
        assert_eq!(guard.scenarios().len(), 1);
        assert_eq!(guard.characteristic_count(), 1);
    }

    // Verify streaming event updates characteristic value in place.
    wait_for("streaming event updates lamp to true", || {
        let cache = client.cache();
        let guard = cache.read().unwrap();
        guard
            .characteristic((10, 2, 3))
            .and_then(|e| e.value.clone())
            == Some(ControlValue::Bool(true))
    })
    .await;

    // Force disconnect and bump hub A catalog to version 2 (2 accessories).
    hub_a.version.store(2, Ordering::SeqCst);
    let conns_before_drop = hub_a.connections.load(Ordering::SeqCst);
    hub_a.drop_connections();

    wait_for("reconnect to hub A and refresh catalog", || {
        hub_a.connections.load(Ordering::SeqCst) > conns_before_drop && {
            let cache = client.cache();
            let guard = cache.read().unwrap();
            guard.accessories().len() == 2
        }
    })
    .await;

    // Switch to hub B via configure; client must close hub A's socket and ignore late events.
    let hub_a_final_conns = hub_a.connections.load(Ordering::SeqCst);
    client.configure(PluginConfig {
        host: hub_b.host(),
        token: "fake-token-b".into(),
        ..Default::default()
    });

    wait_for("hub B connected and cache switched", || {
        let cache = client.cache();
        let guard = cache.read().unwrap();
        client.state() == ConnectionState::Connected
            && guard.hub().map(|h| h.serial.as_str()) == Some("SH-B")
            && guard.rooms().first().map(|r| r.name.as_str()) == Some("Спальня")
            && guard
                .characteristic((10, 2, 3))
                .and_then(|e| e.value.clone())
                == Some(ControlValue::Bool(true))
    })
    .await;

    // Wait for hub A socket to actually be closed by the client (without hub A dropping it).
    wait_for("client closes hub A socket after configure", || {
        hub_a.active_connections.load(Ordering::SeqCst) == 0
    })
    .await;

    // Attempt to push a conflicting streaming event from hub A (lamp = false) while connected to hub B.
    hub_a.push_event(json!({
        "event": {
            "characteristic": {
                "aId": 10,
                "sId": 2,
                "cId": 3,
                "control": { "value": { "boolValue": false } }
            }
        }
    }));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        client
            .cache()
            .read()
            .unwrap()
            .characteristic((10, 2, 3))
            .and_then(|e| e.value.clone()),
        Some(ControlValue::Bool(true)),
        "late event from old hub must not overwrite new hub catalog"
    );
    assert_eq!(
        hub_a.connections.load(Ordering::SeqCst),
        hub_a_final_conns,
        "client must not reconnect to old host after configure"
    );

    // Clearing token disconnects, closes socket, and wipes cache.
    let hub_b_conns = hub_b.connections.load(Ordering::SeqCst);
    client.configure(PluginConfig {
        host: hub_b.host(),
        token: String::new(),
        ..Default::default()
    });
    assert_eq!(client.state(), ConnectionState::Unconfigured);
    assert!(!client.cache().read().unwrap().is_ready());
    wait_for("client closes hub B socket on token clear", || {
        hub_b.active_connections.load(Ordering::SeqCst) == 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        hub_b.connections.load(Ordering::SeqCst),
        hub_b_conns,
        "client must not reconnect when token is cleared"
    );

    client.shutdown().await;
}

#[tokio::test]
async fn replays_streaming_event_received_mid_catalog_sync() {
    let hub = MockHub::start("SH-SYNC", "fake-token-sync", "Кухня").await;
    hub.emit_between_catalog.store(true, Ordering::SeqCst);

    let client = SprutClient::new(ClientOptions {
        backoff: BackoffConfig {
            base: Duration::from_millis(30),
            max: Duration::from_millis(120),
        },
        request_timeout: Duration::from_secs(2),
        heartbeat_interval: Duration::from_secs(60),
    });

    client.configure(PluginConfig {
        host: hub.host(),
        token: "fake-token-sync".into(),
        ..Default::default()
    });

    wait_for("hub connected with mid-sync event applied", || {
        client.state() == ConnectionState::Connected
    })
    .await;

    // accessory.list returned boolValue=false, then an event set it to true before room.list replied.
    // The final cached value must be true (not overwritten by the older snapshot).
    let val = client
        .cache()
        .read()
        .unwrap()
        .characteristic((10, 2, 3))
        .and_then(|e| e.value.clone());
    assert_eq!(val, Some(ControlValue::Bool(true)));

    client.shutdown().await;
}

#[tokio::test]
async fn rpc_error_never_leaks_server_message_or_echoed_token() {
    let fake_token = "fake-secret-token-for-redaction-test";
    let hub = MockHub::start("SH-ERR", fake_token, "Кабинет").await;

    let client = SprutClient::new(ClientOptions {
        backoff: BackoffConfig {
            base: Duration::from_millis(30),
            max: Duration::from_millis(120),
        },
        request_timeout: Duration::from_secs(2),
        heartbeat_interval: Duration::from_secs(60),
    });

    client.configure(PluginConfig {
        host: hub.host(),
        token: fake_token.into(),
        ..Default::default()
    });

    wait_for("hub connected before rpc error check", || {
        client.state() == ConnectionState::Connected
    })
    .await;

    *hub.echo_error_code.lock().unwrap() =
        Some((-32000, format!("internal error echoing token={fake_token}")));

    let err = client
        .call("room", "list", json!({}), Some(Duration::from_secs(1)))
        .await
        .expect_err("expected rpc error");

    assert!(matches!(err, SprutError::Rpc { code: -32000, .. }));
    let display = format!("{err}");
    let debug = format!("{err:?}");
    assert!(
        !display.contains(fake_token),
        "Display must not contain echoed token: {display}"
    );
    assert!(
        !debug.contains(fake_token),
        "Debug must not contain echoed token: {debug}"
    );

    client.shutdown().await;
}
