//! ORION-7: an enforce-mode controller must refuse the shared NATS token
//! unless `ORION_NATS_LEGACY_TOKEN=1` / `--legacy-shared-token` is set.

use std::process::Command;

fn run(legacy: bool) -> (bool, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orion-controller"));
    cmd.args(["--bind", "127.0.0.1:0", "--store-path", "sqlite::memory:"])
        // Unreachable NATS: the identity check must come first.
        .args(["--nats-url", "nats://127.0.0.1:1"])
        .env("ORION_CLUSTER_TOKEN", "test-cluster-token")
        .env_remove("ORION_AUTH_DISABLED")
        .env_remove("ORION_NATS_USER")
        .env_remove("ORION_NATS_PASSWORD")
        .env_remove("ORION_NATS_LEGACY_TOKEN");
    if legacy {
        cmd.env("ORION_NATS_LEGACY_TOKEN", "1");
    }
    let out = cmd.output().expect("spawn orion-controller");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn controller_refuses_shared_token_without_legacy_flag() {
    let (ok, text) = run(false);
    assert!(!ok, "controller must exit non-zero");
    assert!(
        text.contains("ORION_NATS_PASSWORD") && text.contains("--legacy-shared-token"),
        "expected the identity message, got:\n{text}"
    );
    assert!(!text.contains("connecting to NATS"), "got:\n{text}");
}

#[test]
fn controller_with_legacy_flag_reaches_the_connection_attempt() {
    let (ok, text) = run(true);
    assert!(!ok, "NATS is unreachable, so it still exits non-zero");
    assert!(
        text.contains("connecting to NATS"),
        "legacy flag should get past the identity check, got:\n{text}"
    );
    assert!(!text.contains("--legacy-shared-token"), "got:\n{text}");
}
