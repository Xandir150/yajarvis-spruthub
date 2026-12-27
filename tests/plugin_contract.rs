use jarvis_plugin_sdk::{
    Value, json,
    process::{API, read_frame, write_frame},
};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

#[test]
fn manifest_matches_yajarvis_rust_contract() {
    let raw = std::fs::read_to_string("plugin.json").expect("plugin.json must exist");
    let manifest: Value = serde_json::from_str(&raw).expect("plugin.json must be valid JSON");

    let id = manifest["id"].as_str().expect("id must be string");
    assert!((2..=32).contains(&id.len()));
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    );

    assert_eq!(manifest["kind"], "rust");
    assert_eq!(manifest["api"], API);
    assert_eq!(manifest["main"], "yajarvis-spruthub");
    assert_eq!(manifest["arch"], "arm64");
    assert_eq!(manifest["category"], "home");
    assert_eq!(manifest["icon"], "home");
    assert_eq!(manifest["min_core"], "0.11.7");

    let settings = manifest["settings"]
        .as_array()
        .expect("settings must be an array");
    let host = settings
        .iter()
        .find(|s| s["key"] == "host")
        .expect("host setting missing");
    assert_eq!(host["type"], "text");

    let token = settings
        .iter()
        .find(|s| s["key"] == "token")
        .expect("token setting missing");
    assert_eq!(token["type"], "password");

    let decorative = settings
        .iter()
        .find(|s| s["key"] == "decorative_lights")
        .expect("decorative_lights setting missing");
    assert_eq!(decorative["type"], "text");
    assert_eq!(decorative["required"], false);
}

#[tokio::test]
async fn process_speaks_framed_protocol_without_env_and_redacts_token_in_stderr() {
    let fake_token_initial = "fake-token-initial-DO-NOT-LOG-9f1a";
    let fake_token_rotated = "fake-token-rotated-DO-NOT-LOG-7c2b";

    let mut child = Command::new(env!("CARGO_BIN_EXE_yajarvis-spruthub"))
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("failed to spawn plugin binary");

    let mut stdin = child.stdin.take().expect("stdin piped");
    let mut stdout = child.stdout.take().expect("stdout piped");
    let mut stderr = child.stderr.take().expect("stderr piped");

    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        stderr.read_to_end(&mut buf).await.expect("read stderr");
        String::from_utf8(buf).expect("stderr must be UTF-8")
    });

    let init_req = json!({
        "method": "init",
        "params": {
            "api": API,
            "info": { "room": "test", "language": "ru" },
            "settings": {
                "host": "192.0.2.10",
                "token": fake_token_initial
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        write_frame(&mut stdin, &init_req).await.unwrap();
        let reply = read_frame(&mut stdout).await.unwrap();
        let result = reply.get("result").expect("init reply missing result");
        assert_eq!(result["api"], API);
        assert!(result["tools"].is_array());
    })
    .await
    .expect("init timed out");

    // Saving host without changing password: core sends snapshot with existing non-empty token.
    tokio::time::timeout(Duration::from_secs(5), async {
        write_frame(
            &mut stdin,
            &json!({
                "method": "configure",
                "params": {
                    "host": "192.0.2.20",
                    "token": fake_token_initial
                }
            }),
        )
        .await
        .unwrap();
        let reply = read_frame(&mut stdout).await.unwrap();
        assert_eq!(reply.get("result"), Some(&Value::Null));
    })
    .await
    .expect("configure (keep token) timed out");

    // Rotate token via full snapshot.
    tokio::time::timeout(Duration::from_secs(5), async {
        write_frame(
            &mut stdin,
            &json!({
                "method": "configure",
                "params": {
                    "host": "192.0.2.30",
                    "token": fake_token_rotated
                }
            }),
        )
        .await
        .unwrap();
        let reply = read_frame(&mut stdout).await.unwrap();
        assert_eq!(reply.get("result"), Some(&Value::Null));
    })
    .await
    .expect("configure (rotate token) timed out");

    // Delete token in panel: core sends manifest default "" in full snapshot.
    tokio::time::timeout(Duration::from_secs(5), async {
        write_frame(
            &mut stdin,
            &json!({
                "method": "configure",
                "params": {
                    "host": "192.0.2.30",
                    "token": ""
                }
            }),
        )
        .await
        .unwrap();
        let reply = read_frame(&mut stdout).await.unwrap();
        assert_eq!(reply.get("result"), Some(&Value::Null));
    })
    .await
    .expect("configure (clear token) timed out");

    // Unhandled method returns explicit null result without corrupting stdout framing.
    tokio::time::timeout(Duration::from_secs(2), async {
        write_frame(
            &mut stdin,
            &json!({
                "method": "command",
                "params": "привет"
            }),
        )
        .await
        .unwrap();
        let reply = read_frame(&mut stdout).await.unwrap();
        assert_eq!(reply.get("result"), Some(&Value::Null));
    })
    .await
    .expect("command timed out");

    // Graceful shutdown.
    write_frame(&mut stdin, &json!({ "method": "shutdown" }))
        .await
        .unwrap();
    drop(stdin);

    let status = tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .expect("shutdown timed out")
        .expect("wait failed");
    assert!(status.success(), "expected clean exit, got {status}");

    let logs = stderr_task.await.expect("stderr task failed");
    assert!(
        logs.contains("initialized (host=192.0.2.10 token=set)"),
        "unexpected init log: {logs}"
    );
    assert!(
        logs.contains("configured (changed=true, host=192.0.2.20 token=set)"),
        "missing keep-token configure log: {logs}"
    );
    assert!(
        logs.contains("configured (changed=true, host=192.0.2.30 token=set)"),
        "missing rotate-token configure log: {logs}"
    );
    assert!(
        logs.contains("configured (changed=true, host=192.0.2.30 token=unset)"),
        "missing clear-token configure log: {logs}"
    );
    assert!(
        logs.contains("shutting down"),
        "missing shutdown log: {logs}"
    );
    assert!(
        !logs.contains(fake_token_initial),
        "initial token leaked to stderr"
    );
    assert!(
        !logs.contains(fake_token_rotated),
        "rotated token leaked to stderr"
    );
}
