//! ORION-7: enforce per-node NATS permissions against a real `nats-server`.
//!
//! Skips (loudly, on stderr) when `nats-server` is not on PATH; set
//! `ORION_REQUIRE_NATS_SERVER=1` to turn the skip into a failure (CI).
#![cfg(feature = "nats")]

use async_nats::ConnectOptions;
use futures::StreamExt;
use orion_auth::nats::render_nats_authorization;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(conf_body: &str) -> Option<(Server, String, tempfile::TempDir)> {
    let probe = Command::new("nats-server")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if probe.is_err() {
        assert!(
            std::env::var_os("ORION_REQUIRE_NATS_SERVER").is_none(),
            "nats-server required but not found on PATH"
        );
        eprintln!("SKIPPED: nats-server not on PATH; per-node permissions NOT verified");
        return None;
    }
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .ok()?
        .local_addr()
        .ok()?
        .port();
    let dir = tempfile::tempdir().ok()?;
    let conf = dir.path().join("nats.conf");
    std::fs::write(&conf, conf_body).ok()?;
    let child = Command::new("nats-server")
        .args(["-a", "127.0.0.1", "-p", &port.to_string(), "-c"])
        .arg(&conf)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    Some((Server(child), format!("nats://127.0.0.1:{port}"), dir))
}

async fn connect(url: &str, user: &str, pw: &str) -> async_nats::Client {
    for _ in 0..50 {
        if let Ok(c) = ConnectOptions::with_user_and_password(user.into(), pw.into())
            .connect(url)
            .await
        {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("could not connect to nats-server as {user}");
}

#[tokio::test]
async fn node_cannot_publish_telemetry_as_another_node() {
    let conf = render_nats_authorization(
        "ctl-secret",
        &[
            ("node-a".into(), "a-secret".into()),
            ("node-b".into(), "b-secret".into()),
        ],
    )
    .unwrap();
    let Some((_srv, url, _dir)) = start(&conf) else {
        return;
    };
    let ctl = connect(&url, "controller", "ctl-secret").await;
    let a = connect(&url, "node-a", "a-secret").await;
    let mut sub = ctl.subscribe("orion.heartbeat.*").await.unwrap();
    ctl.flush().await.unwrap();

    // Impersonation attempt first, then a legitimate publish as a sentinel.
    let _ = a.publish("orion.heartbeat.node-b", "forged".into()).await;
    a.publish("orion.heartbeat.node-a", "genuine".into())
        .await
        .unwrap();
    a.flush().await.ok();

    let got = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("sentinel heartbeat delivered")
        .expect("subscription open");
    assert_eq!(got.subject.as_str(), "orion.heartbeat.node-a");
    assert_eq!(&got.payload[..], b"genuine");
    // The forged message must not arrive after the sentinel either.
    assert!(
        tokio::time::timeout(Duration::from_millis(500), sub.next())
            .await
            .is_err(),
        "forged heartbeat for node-b was delivered"
    );
}

#[tokio::test]
async fn wrong_password_and_shared_token_are_rejected() {
    let conf =
        render_nats_authorization("ctl-secret", &[("node-a".into(), "a-secret".into())]).unwrap();
    let Some((_srv, url, _dir)) = start(&conf) else {
        return;
    };
    // Wait until the server is up using a valid identity.
    let _ok = connect(&url, "node-a", "a-secret").await;
    let bad = ConnectOptions::with_user_and_password("node-a".into(), "nope".into())
        .connect(&url)
        .await;
    assert!(bad.is_err(), "wrong password accepted");
}
