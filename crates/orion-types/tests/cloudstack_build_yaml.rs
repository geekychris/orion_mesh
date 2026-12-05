//! BUILD-2I354I: cloudstack.build.yaml must follow the cloud-stack schema,
//! otherwise Jenkins pr-check runs nothing and reports SUCCESS.
//!
//! Schema: top-level keys are only stack/commands/environment/host/
//! hostSelector/siblings/flaky; `commands` is a map of single shell strings;
//! `stack` must be a known stack.

use serde_yaml_ng::Value;
use std::fs;
use std::path::Path;

const ALLOWED_KEYS: &[&str] = &[
    "stack",
    "commands",
    "environment",
    "host",
    "hostSelector",
    "siblings",
    "flaky",
];
const KNOWN_STACKS: &[&str] = &[
    "generic",
    "go-service",
    "maven-library",
    "python-library",
    "react-plugin",
    "rust-cargo",
    "spring-boot-postgres",
    "swift-apple-app",
    "swift-macos-app",
    "terraform-module",
];

#[test]
fn cloudstack_build_yaml_matches_cloud_stack_schema() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../cloudstack.build.yaml");
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let doc: Value = serde_yaml_ng::from_str(&text).expect("valid YAML");
    let map = doc.as_mapping().expect("top level must be a mapping");

    for key in map.keys() {
        let k = key.as_str().unwrap_or("<non-string>");
        assert!(ALLOWED_KEYS.contains(&k), "unknown top-level field {k:?}");
    }

    let stack = map
        .get("stack")
        .and_then(Value::as_str)
        .expect("stack missing");
    assert!(KNOWN_STACKS.contains(&stack), "unknown stack {stack:?}");

    let commands = map
        .get("commands")
        .and_then(Value::as_mapping)
        .expect("`commands:` map missing");
    for step in ["setup", "build", "test", "verify"] {
        let v = commands
            .get(step)
            .unwrap_or_else(|| panic!("commands.{step} missing"));
        assert!(
            v.is_string(),
            "commands.{step} must be a single shell string"
        );
    }

    let color = map
        .get("environment")
        .and_then(|e| e.get("env"))
        .and_then(|e| e.get("CARGO_TERM_COLOR"))
        .and_then(Value::as_str);
    assert_eq!(color, Some("always"), "environment.env.CARGO_TERM_COLOR");
}
