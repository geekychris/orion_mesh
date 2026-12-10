//! ORION-6: `ORION_AUTH_DISABLED=1` must be refused when the API binds a
//! non-loopback address (it would expose unauthenticated workload execution).

use std::process::Command;

fn run(bind: &str) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_orion-controller"))
        .args(["--bind", bind, "--store-path", "sqlite::memory:"])
        // Unreachable NATS: a refusal must happen before any connection attempt.
        .args(["--nats-url", "nats://127.0.0.1:1"])
        .env("ORION_AUTH_DISABLED", "1")
        .env_remove("ORION_CLUSTER_TOKEN")
        .output()
        .expect("spawn orion-controller");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn disabled_auth_refused_on_non_loopback_bind() {
    let (ok, text) = run("0.0.0.0:0");
    assert!(!ok, "controller must exit non-zero");
    let lower = text.to_lowercase();
    assert!(
        lower.contains("orion_auth_disabled") && lower.contains("loopback"),
        "expected a refusal naming ORION_AUTH_DISABLED and loopback, got:\n{text}"
    );
    assert!(
        !text.contains("connecting to NATS"),
        "refusal must happen before connecting to NATS, got:\n{text}"
    );
}

#[test]
fn disabled_auth_refused_on_ipv6_unspecified_bind() {
    let (ok, text) = run("[::]:0");
    assert!(!ok, "controller must exit non-zero");
    let lower = text.to_lowercase();
    assert!(
        lower.contains("orion_auth_disabled") && lower.contains("loopback"),
        "expected a refusal naming ORION_AUTH_DISABLED and loopback, got:\n{text}"
    );
    assert!(!text.contains("connecting to NATS"), "got:\n{text}");
}
