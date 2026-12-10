//! ORION-7: an enforce-mode agent must refuse to start without a per-node
//! NATS identity unless `--legacy-shared-token` is given.

use std::process::Command;

fn run(extra: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_orion-agent"))
        .args(["--node-id", "node-a", "--nats-url", "nats://127.0.0.1:1"])
        .args(extra)
        .env("ORION_CLUSTER_TOKEN", "test-cluster-token")
        .env_remove("ORION_AUTH_DISABLED")
        .env_remove("ORION_NATS_USER")
        .env_remove("ORION_NATS_PASSWORD")
        .env_remove("ORION_NATS_LEGACY_TOKEN")
        .output()
        .expect("spawn orion-agent");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn agent_refuses_without_identity() {
    let (ok, text) = run(&[]);
    assert!(!ok);
    assert!(
        text.contains("ORION_NATS_PASSWORD") && text.contains("--legacy-shared-token"),
        "got:\n{text}"
    );
    assert!(!text.contains("connecting to NATS"), "got:\n{text}");
}

#[test]
fn agent_with_legacy_flag_reaches_the_connection_attempt() {
    let (ok, text) = run(&["--legacy-shared-token"]);
    assert!(!ok);
    assert!(text.contains("connecting to NATS"), "got:\n{text}");
}

#[test]
fn agent_legacy_env_accepts_one() {
    let out = Command::new(env!("CARGO_BIN_EXE_orion-agent"))
        .args(["--node-id", "node-a", "--nats-url", "nats://127.0.0.1:1"])
        .env("ORION_CLUSTER_TOKEN", "t")
        .env("ORION_NATS_LEGACY_TOKEN", "1")
        .env_remove("ORION_NATS_PASSWORD")
        .output()
        .expect("spawn orion-agent");
    let text =
        String::from_utf8_lossy(&out.stderr).to_string() + &String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("connecting to NATS"), "got:\n{text}");
}
