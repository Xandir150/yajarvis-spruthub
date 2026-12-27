use futures_util::{SinkExt, StreamExt};
use jarvis_plugin_sdk::{
    Value, json,
    process::{API, read_frame, write_frame},
};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use yajarvis_spruthub::protocol::{WS_ORIGIN, WS_SUBPROTOCOL};

const FAKE_TOKEN: &str = "fake-e2e-token-DO-NOT-LEAK-42a9";

#[derive(Default)]
struct MockState {
    updates: Vec<Value>,
    runs: Vec<String>,
    fail_characteristic: Option<(i64, i64, i64)>,
    silent_characteristics: Vec<(i64, i64, i64)>,
    custom_accessories: Option<Value>,
}

struct MockSprutHub {
    addr: std::net::SocketAddr,
    state: Arc<Mutex<MockState>>,
    reject_all: Arc<AtomicBool>,
    ws_connections: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockSprutHub {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockState::default()));
        let reject_all = Arc::new(AtomicBool::new(false));
        let ws_connections = Arc::new(AtomicUsize::new(0));

        let state_clone = Arc::clone(&state);
        let reject_clone = Arc::clone(&reject_all);
        let conn_clone = Arc::clone(&ws_connections);

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state_inner = Arc::clone(&state_clone);
                let reject_inner = Arc::clone(&reject_clone);
                let conn_inner = Arc::clone(&conn_clone);
                tokio::spawn(async move {
                    let callback = |req: &Request, mut response: Response| {
                        if let Some(proto) = req.headers().get("sec-websocket-protocol")
                            && proto.to_str().ok() == Some(WS_SUBPROTOCOL)
                        {
                            response
                                .headers_mut()
                                .insert("sec-websocket-protocol", proto.clone());
                        }
                        let _ = req
                            .headers()
                            .get("origin")
                            .and_then(|o| o.to_str().ok())
                            .filter(|o| *o == WS_ORIGIN);
                        Ok(response)
                    };

                    let Ok(ws) = accept_hdr_async(stream, callback).await else {
                        return;
                    };
                    conn_inner.fetch_add(1, Ordering::SeqCst);
                    let (mut sink, mut stream) = ws.split();

                    while let Some(Ok(Message::Text(text))) = stream.next().await {
                        if reject_inner.load(Ordering::SeqCst) {
                            let _ = sink.close().await;
                            break;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        let id = req["id"].as_u64().unwrap_or(0);
                        let token = req["token"].as_str().unwrap_or("");
                        if token != FAKE_TOKEN {
                            let err = json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -666003, "message": "Invalid token" }
                            });
                            let _ = sink.send(Message::Text(err.to_string().into())).await;
                            continue;
                        }

                        let params = &req["params"];
                        let reply = if params.get("hub").and_then(|h| h.get("list")).is_some() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "hub": { "list": { "hubs": [{ "serial": "SH-E2E", "name": "TestHub", "online": true }] } }
                                }
                            })
                        } else if params
                            .get("accessory")
                            .and_then(|a| a.get("list"))
                            .is_some()
                        {
                            let list = state_inner
                                .lock()
                                .await
                                .custom_accessories
                                .clone()
                                .unwrap_or_else(sample_accessories);
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "accessory": { "list": { "accessories": list } }
                                }
                            })
                        } else if params.get("room").and_then(|r| r.get("list")).is_some() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "room": { "list": { "rooms": [
                                        { "id": 1, "name": "Гостиная", "visible": true },
                                        { "id": 2, "name": "Спальня", "visible": true }
                                    ] } }
                                }
                            })
                        } else if params.get("group").and_then(|g| g.get("list")).is_some() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "group": { "list": { "groups": [
                                        { "id": 100, "name": "Свет гостиной", "roomId": 1, "accessoryIds": [10, 11] }
                                    ] } }
                                }
                            })
                        } else if params.get("scenario").and_then(|s| s.get("list")).is_some() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "scenario": { "list": { "scenarios": [
                                        { "index": "sc-movie", "name": "Кино", "type": "BLOCK", "active": true },
                                        { "index": "sc-night", "name": "Ночь", "type": "BLOCK", "active": true }
                                    ] } }
                                }
                            })
                        } else if let Some(upd) =
                            params.get("characteristic").and_then(|c| c.get("update"))
                        {
                            let a_id = upd["aId"].as_i64().unwrap_or(0);
                            let s_id = upd["sId"].as_i64().unwrap_or(0);
                            let c_id = upd["cId"].as_i64().unwrap_or(0);
                            let mut st = state_inner.lock().await;
                            st.updates.push(upd.clone());
                            if st.silent_characteristics.contains(&(a_id, s_id, c_id)) {
                                // Intentionally hang without sending any WS response.
                                continue;
                            }
                            if st.fail_characteristic == Some((a_id, s_id, c_id)) {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": -32001, "message": format!("device offline {FAKE_TOKEN}") }
                                })
                            } else {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "characteristic": { "update": {} } }
                                })
                            }
                        } else if let Some(run) = params.get("scenario").and_then(|s| s.get("run"))
                        {
                            let index = run["index"].as_str().unwrap_or("").to_owned();
                            state_inner.lock().await.runs.push(index);
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "scenario": { "run": { "ok": true } } }
                            })
                        } else {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32601, "message": "Method not found" }
                            })
                        };

                        if sink
                            .send(Message::Text(reply.to_string().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });

        Self {
            addr,
            state,
            reject_all,
            ws_connections,
            _task: task,
        }
    }

    fn host(&self) -> String {
        self.addr.to_string()
    }
}

fn sample_accessories() -> Value {
    json!([
        {
            "id": 10,
            "name": "Люстра",
            "roomId": 1,
            "online": true,
            "services": [{
                "aId": 10,
                "sId": 2,
                "name": "Основной свет",
                "type": "Lightbulb",
                "characteristics": [
                    {
                        "aId": 10, "sId": 2, "cId": 3,
                        "control": {
                            "name": "On", "type": "On",
                            "value": { "boolValue": true },
                            "read": true, "write": true, "events": true
                        }
                    },
                    {
                        "aId": 10, "sId": 2, "cId": 4,
                        "control": {
                            "name": "Brightness", "type": "Brightness",
                            "value": { "intValue": 80 },
                            "read": true, "write": true, "events": true,
                            "minValue": 0.0, "maxValue": 100.0
                        }
                    }
                ]
            }]
        },
        {
            "id": 11,
            "name": "Торшер",
            "roomId": 1,
            "online": true,
            "services": [{
                "aId": 11,
                "sId": 2,
                "name": "Свет",
                "type": "Lightbulb",
                "characteristics": [
                    {
                        "aId": 11, "sId": 2, "cId": 3,
                        "control": {
                            "name": "On", "type": "On",
                            "value": { "boolValue": true },
                            "read": true, "write": true, "events": true
                        }
                    },
                    {
                        "aId": 11, "sId": 2, "cId": 4,
                        "control": {
                            "name": "Brightness", "type": "Brightness",
                            "value": { "intValue": 30 },
                            "read": true, "write": true, "events": true,
                            "minValue": 0.0, "maxValue": 50.0
                        }
                    }
                ]
            }]
        },
        {
            "id": 12,
            "name": "Розетка ТВ",
            "roomId": 1,
            "online": true,
            "services": [{
                "aId": 12,
                "sId": 2,
                "name": "Розетка",
                "type": "Outlet",
                "characteristics": [{
                    "aId": 12, "sId": 2, "cId": 3,
                    "control": {
                        "name": "On", "type": "On",
                        "value": { "boolValue": true },
                        "read": true, "write": true, "events": true
                    }
                }]
            }]
        },
        {
            "id": 13,
            "name": "Датчик климата",
            "roomId": 1,
            "online": true,
            "services": [{
                "aId": 13,
                "sId": 2,
                "name": "Температура",
                "type": "TemperatureSensor",
                "characteristics": [{
                    "aId": 13, "sId": 2, "cId": 3,
                    "control": {
                        "name": "CurrentTemperature", "type": "CurrentTemperature",
                        "value": { "floatValue": 22.5 },
                        "read": true, "write": false, "events": true
                    }
                }]
            }]
        },
        {
            "id": 20,
            "name": "Люстра",
            "roomId": 2,
            "online": true,
            "services": [{
                "aId": 20,
                "sId": 2,
                "name": "Свет",
                "type": "Lightbulb",
                "characteristics": [{
                    "aId": 20, "sId": 2, "cId": 3,
                    "control": {
                        "name": "On", "type": "On",
                        "value": { "boolValue": true },
                        "read": true, "write": true, "events": true
                    }
                }]
            }]
        }
    ])
}

async fn call_tool(
    stdin: &mut ChildStdin,
    stdout: &mut ChildStdout,
    name: &str,
    arguments: Value,
) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        write_frame(
            stdin,
            &json!({
                "method": "tool",
                "params": {
                    "name": name,
                    "arguments": arguments
                }
            }),
        )
        .await
        .unwrap();
        read_frame(stdout).await.unwrap()
    })
    .await
    .expect("tool call timed out")
}

#[tokio::test]
async fn plugin_tools_end_to_end_over_rpc_to_mock_ws() {
    let hub = MockSprutHub::start().await;

    let mut child = Command::new(env!("CARGO_BIN_EXE_yajarvis-spruthub"))
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn plugin");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();

    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        stderr.read_to_end(&mut buf).await.unwrap();
        String::from_utf8(buf).unwrap()
    });

    // 1. init returns flat tools list.
    write_frame(
        &mut stdin,
        &json!({
            "method": "init",
            "params": {
                "api": API,
                "info": { "room": "Гостиная", "language": "ru" },
                "settings": { "host": hub.host(), "token": FAKE_TOKEN }
            }
        }),
    )
    .await
    .unwrap();
    let init_reply = read_frame(&mut stdout).await.unwrap();
    let tools = init_reply["result"]["tools"]
        .as_array()
        .expect("tools must be array");
    assert_eq!(tools.len(), 5);
    for t in tools {
        assert_eq!(t["type"], "function");
        assert!(t.get("function").is_none());
        assert!(t["parameters"].is_object());
    }

    // 2. Wait for background WS catalog sync via search_devices.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let search_res = loop {
        let reply = call_tool(
            &mut stdin,
            &mut stdout,
            "spruthub_search_devices",
            json!({ "room": "в гостиной", "category": "свет" }),
        )
        .await;
        if reply.get("result").is_some() {
            break reply["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for catalog sync: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(search_res["ok"], true);
    assert_eq!(search_res["count"], 2);

    // 3. Read sensor value via search_devices.
    let sensor_reply = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_search_devices",
        json!({ "query": "температура", "room": "гостиной" }),
    )
    .await;
    assert_eq!(sensor_reply["result"]["devices"][0]["device_id"], 13);
    assert_eq!(
        sensor_reply["result"]["devices"][0]["characteristics"][0]["value"],
        22.5
    );

    // 4. Ambiguity detection for two "Люстра" devices across rooms.
    let ambig = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_set_characteristic",
        json!({ "name": "Люстра", "characteristic": "свет", "value": "выкл" }),
    )
    .await;
    assert_eq!(ambig["result"]["ok"], false);
    assert_eq!(ambig["result"]["ambiguous"], true);
    assert_eq!(ambig["result"]["candidates"].as_array().unwrap().len(), 2);
    assert!(hub.state.lock().await.updates.is_empty());

    // 5. Read-only characteristic rejected safely.
    let ro = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_set_characteristic",
        json!({ "device_id": 13, "characteristic": "температура", "value": 25.0 }),
    )
    .await;
    assert_eq!(ro["result"]["ok"], false);
    assert_eq!(ro["result"]["read_only"], true);
    assert!(hub.state.lock().await.updates.is_empty());

    // 6. Disambiguated single update with conversational aliases.
    let set_ok = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_set_characteristic",
        json!({ "name": "Люстра", "room": "в гостиной", "characteristic": "яркость", "value": 50 }),
    )
    .await;
    assert_eq!(set_ok["result"]["ok"], true);
    {
        let st = hub.state.lock().await;
        assert_eq!(st.updates.len(), 1);
        assert_eq!(st.updates[0]["aId"], 10);
        assert_eq!(st.updates[0]["cId"], 4);
        assert_eq!(st.updates[0]["control"]["value"]["intValue"], 50);
    }

    // 7. Batch command: «выключи весь свет в гостиной» (must NOT touch outlet id=12 or bedroom lamp id=20).
    hub.state.lock().await.updates.clear();
    let batch = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "в гостиной", "category": "весь свет", "value": "выключи" }),
    )
    .await;
    assert_eq!(batch["result"]["ok"], true);
    assert_eq!(batch["result"]["partial"], false);
    assert_eq!(batch["result"]["total"], 2);
    assert_eq!(batch["result"]["succeeded"], 2);
    {
        let st = hub.state.lock().await;
        let ids: Vec<i64> = st
            .updates
            .iter()
            .map(|u| u["aId"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![10, 11]);
        assert!(
            st.updates
                .iter()
                .all(|u| u["control"]["value"]["boolValue"] == false)
        );
    }

    // 7b. Unknown category must NOT expand to all devices/outlets; zero WS writes sent.
    hub.state.lock().await.updates.clear();
    let bad_cat = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "в гостиной", "category": "гирлянды", "value": false }),
    )
    .await;
    assert!(
        bad_cat.get("error").is_some(),
        "expected error for unknown category: {bad_cat}"
    );
    assert!(
        hub.state.lock().await.updates.is_empty(),
        "unknown category must not send any WS command"
    );

    // 7c. Incompatible value is reported as rejected instead of silently dropped.
    hub.state.lock().await.updates.clear();
    let rejected = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "в гостиной", "category": "светильники", "characteristic": "яркость", "value": 80 }),
    )
    .await;
    assert_eq!(rejected["result"]["ok"], false);
    assert_eq!(rejected["result"]["partial"], true);
    assert_eq!(rejected["result"]["total"], 2);
    assert_eq!(rejected["result"]["succeeded"], 1);
    assert_eq!(rejected["result"]["failed"], 1);
    assert_eq!(rejected["result"]["rejected"], 1);
    {
        let st = hub.state.lock().await;
        assert_eq!(st.updates.len(), 1);
        assert_eq!(st.updates[0]["aId"], 10);
    }

    // 8. Partial success on batch command (one light fails, one succeeds; token not leaked).
    {
        let mut st = hub.state.lock().await;
        st.updates.clear();
        st.fail_characteristic = Some((11, 2, 3));
    }
    let partial = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "group": "Свет гостиной", "value": false }),
    )
    .await;
    let partial_str = partial.to_string();
    assert!(!partial_str.contains(FAKE_TOKEN), "token leaked in reply");
    assert_eq!(partial["result"]["ok"], false);
    assert_eq!(partial["result"]["partial"], true);
    assert_eq!(partial["result"]["succeeded"], 1);
    assert_eq!(partial["result"]["failed"], 1);

    // 9. Run scenario by name.
    let scen = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_run_scenario",
        json!({ "name": "Кино" }),
    )
    .await;
    assert_eq!(scen["result"]["ok"], true);
    assert_eq!(scen["result"]["index"], "sc-movie");
    assert_eq!(hub.state.lock().await.runs, vec!["sc-movie"]);

    // 10. Clear token via configure -> explicit hub unavailable error.
    hub.reject_all.store(true, Ordering::SeqCst);
    write_frame(
        &mut stdin,
        &json!({
            "method": "configure",
            "params": { "host": hub.host(), "token": "" }
        }),
    )
    .await
    .unwrap();
    let _ = read_frame(&mut stdout).await.unwrap();

    let unavailable = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_run_scenario",
        json!({ "name": "Ночь" }),
    )
    .await;
    assert!(
        unavailable.get("error").is_some(),
        "expected explicit error when hub unconfigured: {unavailable}"
    );

    // Graceful shutdown.
    write_frame(&mut stdin, &json!({ "method": "shutdown" }))
        .await
        .unwrap();
    drop(stdin);
    let status = child.wait().await.unwrap();
    assert!(status.success());

    let logs = stderr_task.await.unwrap();
    assert!(
        !logs.contains(FAKE_TOKEN),
        "token leaked into stderr logs: {logs}"
    );
}

#[tokio::test]
async fn batch_command_respects_budget_on_silent_ws() {
    let hub = MockSprutHub::start().await;
    let lights: Vec<Value> = (101..=105)
        .map(|id| {
            json!({
                "id": id,
                "name": format!("Лампа {id}"),
                "roomId": 1,
                "online": true,
                "services": [{
                    "aId": id,
                    "sId": 2,
                    "name": "Свет",
                    "type": "Lightbulb",
                    "characteristics": [{
                        "aId": id, "sId": 2, "cId": 3,
                        "control": {
                            "name": "On", "type": "On",
                            "value": { "boolValue": true },
                            "read": true, "write": true, "events": true
                        }
                    }]
                }]
            })
        })
        .collect();
    {
        let mut st = hub.state.lock().await;
        st.custom_accessories = Some(Value::Array(lights));
        st.silent_characteristics = vec![(102, 2, 3), (103, 2, 3), (104, 2, 3), (105, 2, 3)];
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_yajarvis-spruthub"))
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn plugin");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();

    write_frame(
        &mut stdin,
        &json!({
            "method": "init",
            "params": {
                "api": API,
                "info": { "room": "Гостиная", "language": "ru" },
                "settings": { "host": hub.host(), "token": FAKE_TOKEN }
            }
        }),
    )
    .await
    .unwrap();
    let _ = read_frame(&mut stdout).await.unwrap();

    // Wait for catalog sync.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let reply = call_tool(
            &mut stdin,
            &mut stdout,
            "spruthub_search_devices",
            json!({ "room": "в гостиной", "category": "light" }),
        )
        .await;
        if reply.get("result").is_some() {
            assert_eq!(reply["result"]["count"], 5);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sync timeout: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Must return well before YaJarvis 15s tool deadline.
    let started = tokio::time::Instant::now();
    let reply = tokio::time::timeout(Duration::from_secs(14), async {
        write_frame(
            &mut stdin,
            &json!({
                "method": "tool",
                "params": {
                    "name": "spruthub_control_group",
                    "arguments": { "room": "в гостиной", "category": "свет", "value": false }
                }
            }),
        )
        .await
        .unwrap();
        read_frame(&mut stdout).await.unwrap()
    })
    .await
    .expect("batch command exceeded 14s budget before YaJarvis 15s deadline");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(14),
        "batch took too long: {elapsed:?}"
    );

    let res = &reply["result"];
    assert_eq!(res["ok"], false);
    assert_eq!(res["partial"], true);
    assert_eq!(res["total"], 5);
    assert_eq!(res["succeeded"], 1);
    assert_eq!(res["unconfirmed"], 3);
    assert_eq!(res["not_started"], 1);
    assert_eq!(res["failed"], 4);

    let st = hub.state.lock().await;
    let sent_ids: Vec<i64> = st
        .updates
        .iter()
        .map(|u| u["aId"].as_i64().unwrap())
        .collect();
    assert_eq!(sent_ids, vec![101, 102, 103, 104]);

    write_frame(&mut stdin, &json!({ "method": "shutdown" }))
        .await
        .unwrap();
    drop(stdin);
    let _ = child.wait().await;
}

#[tokio::test]
async fn decorative_lights_light_sensor_and_offline_skipping() {
    let hub = MockSprutHub::start().await;
    {
        let mut st = hub.state.lock().await;
        st.custom_accessories = Some(json!([
            {
                "id": 10,
                "name": "Люстра",
                "roomId": 1,
                "online": true,
                "services": [{
                    "aId": 10, "sId": 2, "name": "Основной свет", "type": "Lightbulb",
                    "characteristics": [{
                        "aId": 10, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                    }]
                }]
            },
            {
                "id": 95,
                "name": "Подсветка шкафа",
                "roomId": 1,
                "online": true,
                "services": [{
                    "aId": 95, "sId": 2, "name": "Лента", "type": "Lightbulb",
                    "characteristics": [{
                        "aId": 95, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                    }]
                }]
            },
            {
                "id": 7,
                "name": "Контроллер",
                "roomId": 1,
                "online": true,
                "services": [
                    {
                        "aId": 7, "sId": 18, "name": "Верхний контур", "type": "Lightbulb",
                        "characteristics": [{
                            "aId": 7, "sId": 18, "cId": 3,
                            "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                        }]
                    },
                    {
                        "aId": 7, "sId": 19, "name": "Точечные", "type": "Lightbulb",
                        "characteristics": [{
                            "aId": 7, "sId": 19, "cId": 3,
                            "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                        }]
                    }
                ]
            },
            {
                "id": 324,
                "name": "Twinkly",
                "roomId": 1,
                "online": false,
                "services": [{
                    "aId": 324, "sId": 2, "name": "Гирлянда", "type": "Lightbulb",
                    "characteristics": [{
                        "aId": 324, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                    }]
                }]
            },
            {
                "id": 308,
                "name": "Датчик движения",
                "roomId": 1,
                "online": true,
                "services": [{
                    "aId": 308, "sId": 2, "name": "Освещенность", "type": "LightSensor",
                    "characteristics": [{
                        "aId": 308, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": true }, "read": true, "write": true, "events": true }
                    }]
                }]
            },
            {
                "id": 309,
                "name": "Псевдолампа",
                "roomId": 1,
                "online": true,
                "services": [{
                    "aId": 309, "sId": 2, "name": "Не лампа", "type": "NotLightbulb",
                    "characteristics": [{
                        "aId": 309, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                    }]
                }]
            },
            {
                "id": 400,
                "name": "Бра без online",
                "roomId": 1,
                "services": [{
                    "aId": 400, "sId": 2, "name": "Свет", "type": "Lightbulb",
                    "characteristics": [{
                        "aId": 400, "sId": 2, "cId": 3,
                        "control": { "name": "On", "type": "On", "value": { "boolValue": false }, "read": true, "write": true, "events": true }
                    }]
                }]
            }
        ]));
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_yajarvis-spruthub"))
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn plugin");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();

    write_frame(
        &mut stdin,
        &json!({
            "method": "init",
            "params": {
                "api": API,
                "info": { "room": "Гостиная", "language": "ru" },
                "settings": {
                    "host": hub.host(),
                    "token": FAKE_TOKEN,
                    "decorative_lights": "95, 7:18"
                }
            }
        }),
    )
    .await
    .unwrap();
    let _ = read_frame(&mut stdout).await.unwrap();

    // Wait for catalog sync and verify LightSensor id=308 is NOT in category="light".
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let search_res = loop {
        let reply = call_tool(
            &mut stdin,
            &mut stdout,
            "spruthub_search_devices",
            json!({ "room": "гостиная", "category": "light" }),
        )
        .await;
        if reply.get("result").is_some() {
            break reply["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sync timeout: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let found_ids: Vec<i64> = search_res["devices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["device_id"].as_i64().unwrap())
        .collect();
    assert!(!found_ids.contains(&308), "LightSensor leaked into light");
    assert!(!found_ids.contains(&309), "NotLightbulb leaked into light");
    assert_eq!(found_ids.len(), 5);
    assert_eq!(hub.ws_connections.load(Ordering::SeqCst), 1);

    // Default include_decorative=false skips 95 and 7:18, includes id=400 (missing online),
    // and skips explicit offline id=324 into skipped_offline.
    let res_main = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "гостиная", "category": "light", "value": true }),
    )
    .await;
    let r = &res_main["result"];
    assert_eq!(r["ok"], true);
    assert_eq!(r["succeeded"], 3);
    assert_eq!(r["failed"], 0);
    assert_eq!(r["skipped_offline"], 1);
    assert!(
        r["message"]
            .as_str()
            .unwrap_or("")
            .contains("offline-характеристик: 1")
    );
    {
        let st = hub.state.lock().await;
        let sent: Vec<(i64, i64)> = st
            .updates
            .iter()
            .map(|u| (u["aId"].as_i64().unwrap(), u["sId"].as_i64().unwrap()))
            .collect();
        assert_eq!(sent, vec![(10, 2), (7, 19), (400, 2)]);
    }

    // Direct command: missing online (id=400) sends RPC; explicit online=false (id=324) does not.
    hub.state.lock().await.updates.clear();
    let res_unknown_online = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_set_characteristic",
        json!({ "device_id": 400, "characteristic": "On", "value": true }),
    )
    .await;
    assert_eq!(res_unknown_online["result"]["ok"], true);
    let res_explicit_offline = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_set_characteristic",
        json!({ "device_id": 324, "characteristic": "On", "value": true }),
    )
    .await;
    assert_eq!(res_explicit_offline["result"]["ok"], false);
    assert_eq!(res_explicit_offline["result"]["offline"], true);
    assert_eq!(res_explicit_offline["result"]["skipped_offline"], 1);
    {
        let st = hub.state.lock().await;
        let sent: Vec<(i64, i64)> = st
            .updates
            .iter()
            .map(|u| (u["aId"].as_i64().unwrap(), u["sId"].as_i64().unwrap()))
            .collect();
        assert_eq!(sent, vec![(400, 2)]);
    }

    // include_decorative=true includes 95 and 7:18, still skips offline 324.
    hub.state.lock().await.updates.clear();
    let res_all = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "гостиная", "category": "light", "include_decorative": true, "value": true }),
    )
    .await;
    let r2 = &res_all["result"];
    assert_eq!(r2["ok"], true);
    assert_eq!(r2["succeeded"], 5);
    assert_eq!(r2["failed"], 0);
    assert_eq!(r2["skipped_offline"], 1);
    {
        let st = hub.state.lock().await;
        let sent: Vec<(i64, i64)> = st
            .updates
            .iter()
            .map(|u| (u["aId"].as_i64().unwrap(), u["sId"].as_i64().unwrap()))
            .collect();
        assert_eq!(sent, vec![(10, 2), (95, 2), (7, 18), (7, 19), (400, 2)]);
    }

    // Clearing decorative_lights via configure switches to substring fallback without reconnect.
    hub.state.lock().await.updates.clear();
    write_frame(
        &mut stdin,
        &json!({
            "method": "configure",
            "params": {
                "host": hub.host(),
                "token": FAKE_TOKEN,
                "decorative_lights": ""
            }
        }),
    )
    .await
    .unwrap();
    let _ = read_frame(&mut stdout).await.unwrap();

    let res_fallback = call_tool(
        &mut stdin,
        &mut stdout,
        "spruthub_control_group",
        json!({ "room": "гостиная", "category": "light", "value": true }),
    )
    .await;
    let rf = &res_fallback["result"];
    assert_eq!(rf["ok"], true);
    assert_eq!(rf["succeeded"], 4);
    assert_eq!(rf["skipped_offline"], 0); // id=324 "Гирлянда" excluded by fallback substring
    assert_eq!(hub.ws_connections.load(Ordering::SeqCst), 1);
    {
        let st = hub.state.lock().await;
        let sent: Vec<(i64, i64)> = st
            .updates
            .iter()
            .map(|u| (u["aId"].as_i64().unwrap(), u["sId"].as_i64().unwrap()))
            .collect();
        assert_eq!(sent, vec![(10, 2), (7, 18), (7, 19), (400, 2)]);
    }

    write_frame(&mut stdin, &json!({ "method": "shutdown" }))
        .await
        .unwrap();
    drop(stdin);
    let _ = child.wait().await;
}
