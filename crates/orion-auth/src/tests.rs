//! Tests run serially because they twiddle env vars that AuthMode::from_env reads.
//! A small mutex around the env-mutating tests keeps cargo's default
//! parallelism from corrupting each other.

use super::*;
use std::sync::Mutex;

static ENV_GUARD: Mutex<()> = Mutex::new(());

struct EnvScope {
    saved: Vec<(&'static str, Option<String>)>,
    _guard: std::sync::MutexGuard<'static, ()>,
}

impl EnvScope {
    fn new(keys: &[&'static str]) -> Self {
        let guard = ENV_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        let saved = keys
            .iter()
            .map(|k| (*k, std::env::var(k).ok()))
            .collect::<Vec<_>>();
        for k in keys {
            unsafe { std::env::remove_var(k) };
        }
        Self {
            saved,
            _guard: guard,
        }
    }
    fn set(&self, k: &'static str, v: &str) {
        unsafe { std::env::set_var(k, v) };
    }
}

impl Drop for EnvScope {
    fn drop(&mut self) {
        for (k, v) in &self.saved {
            match v {
                Some(v) => unsafe { std::env::set_var(k, v) },
                None => unsafe { std::env::remove_var(k) },
            }
        }
    }
}

#[test]
fn disabled_mode_when_env_flag_set() {
    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set(ENV_DISABLED, "1");
    let m = AuthMode::from_env().unwrap();
    assert!(m.is_disabled());
    assert!(m.token().is_none());
}

#[test]
fn token_loaded_from_env_var() {
    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set(ENV_TOKEN, "secret-from-env");
    let m = AuthMode::from_env().unwrap();
    assert_eq!(m.token(), Some("secret-from-env"));
    assert!(!m.is_disabled());
}

#[test]
fn token_loaded_from_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cluster.token");
    std::fs::write(&path, "  secret-from-file  \n").unwrap();

    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set("ORION_TOKEN_FILE", path.to_str().unwrap());
    let m = AuthMode::from_env().unwrap();
    assert_eq!(m.token(), Some("secret-from-file"));
}

#[test]
fn env_var_takes_priority_over_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cluster.token");
    std::fs::write(&path, "from-file").unwrap();

    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set(ENV_TOKEN, "from-env");
    env.set("ORION_TOKEN_FILE", path.to_str().unwrap());
    let m = AuthMode::from_env().unwrap();
    assert_eq!(m.token(), Some("from-env"));
}

#[test]
fn disabled_priority_over_token() {
    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set(ENV_DISABLED, "1");
    env.set(ENV_TOKEN, "ignored");
    let m = AuthMode::from_env().unwrap();
    assert!(m.is_disabled());
}

#[test]
fn missing_token_is_an_error_when_required() {
    let dir = tempfile::tempdir().unwrap();
    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    // Point the loader at a path that doesn't exist.
    env.set(
        "ORION_TOKEN_FILE",
        dir.path().join("nope.token").to_str().unwrap(),
    );
    let err = AuthMode::from_env().unwrap_err();
    assert!(matches!(err, AuthError::MissingToken));
}

#[test]
fn empty_token_file_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cluster.token");
    std::fs::write(&path, "   \n").unwrap();
    let env = EnvScope::new(&[ENV_DISABLED, ENV_TOKEN, "ORION_TOKEN_FILE"]);
    env.set("ORION_TOKEN_FILE", path.to_str().unwrap());
    let err = AuthMode::from_env().unwrap_err();
    assert!(matches!(err, AuthError::MissingToken));
}

#[test]
fn disabled_auth_refused_on_non_loopback_bind() {
    let lo: std::net::SocketAddr = "127.0.0.1:7878".parse().unwrap();
    let any: std::net::SocketAddr = "0.0.0.0:7878".parse().unwrap();
    assert!(ensure_disabled_allowed(&AuthMode::Disabled, lo).is_ok());
    assert!(matches!(
        ensure_disabled_allowed(&AuthMode::Disabled, any),
        Err(AuthError::DisabledNonLoopback(_))
    ));
    assert!(ensure_disabled_allowed(&AuthMode::Enforce("t".into()), any).is_ok());
}

#[test]
fn scoped_tokens_loaded_from_env() {
    let env = EnvScope::new(&[
        ENV_DISABLED,
        ENV_TOKEN,
        ENV_READ_TOKEN,
        ENV_SUBMIT_TOKEN,
        "ORION_TOKEN_FILE",
    ]);
    env.set(ENV_TOKEN, "adm");
    env.set(ENV_READ_TOKEN, "rd");
    let m = AuthMode::from_env().unwrap();
    assert_eq!(m.scope_of("adm"), Some(Scope::Admin));
    assert_eq!(m.scope_of("rd"), Some(Scope::Read));
    assert_eq!(m.scope_of("nope"), None);
}

#[test]
fn required_scope_mapping() {
    assert_eq!(Scope::required("GET", "/v1/nodes"), Scope::Read);
    assert_eq!(Scope::required("POST", "/v1/find"), Scope::Read);
    assert_eq!(
        Scope::required("POST", "/v1/resources/apply"),
        Scope::Submit
    );
    assert_eq!(Scope::required("POST", "/v1/dispatch/a/b"), Scope::Submit);
    assert_eq!(Scope::required("DELETE", "/v1/resources/a/b"), Scope::Admin);
    assert_eq!(
        Scope::required("POST", "/v1/control/a/b/stop"),
        Scope::Admin
    );
}

// ---------------------------------------------------------------- axum middleware

#[cfg(feature = "axum")]
mod middleware {
    use super::super::*;
    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode, header},
        middleware::from_fn_with_state,
        routing::get,
    };
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn router(mode: AuthMode) -> Router {
        Router::new()
            .route("/v1/ping", get(|| async { "pong" }))
            .layer(from_fn_with_state(
                mode.clone(),
                crate::http::require_bearer,
            ))
            .with_state(mode)
    }

    fn scoped() -> AuthMode {
        AuthMode::Scoped {
            admin: "adm".into(),
            submit: Some("sub".into()),
            read: Some("rd".into()),
        }
    }

    async fn call(method: &str, uri: &str, token: &str) -> StatusCode {
        use axum::routing::any;
        let mode = scoped();
        let r = Router::new()
            .route("/v1/*rest", any(|| async { "ok" }))
            .layer(from_fn_with_state(
                mode.clone(),
                crate::http::require_bearer,
            ))
            .with_state(mode);
        let req = Request::builder()
            .uri(uri)
            .method(method)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        r.oneshot(req).await.unwrap().status()
    }

    #[tokio::test]
    async fn read_token_cannot_submit_or_run_workloads() {
        assert_eq!(call("GET", "/v1/nodes", "rd").await, StatusCode::OK);
        assert_eq!(
            call("POST", "/v1/resources/apply", "rd").await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("POST", "/v1/dispatch/job/x", "rd").await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("POST", "/v1/control/job/x/stop", "rd").await,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn submit_token_can_dispatch_but_not_delete() {
        assert_eq!(
            call("POST", "/v1/dispatch/job/x", "sub").await,
            StatusCode::OK
        );
        assert_eq!(
            call("DELETE", "/v1/resources/job/x", "sub").await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("DELETE", "/v1/resources/job/x", "adm").await,
            StatusCode::OK
        );
        assert_eq!(
            call("GET", "/v1/nodes", "bad").await,
            StatusCode::UNAUTHORIZED
        );
    }

    /// ORION-7: a submit token must not be able to apply a workload that uses
    /// the unsandboxed `native` runtime; that needs admin (or a native scope).
    #[tokio::test]
    async fn submit_token_cannot_apply_native_runtime_workload() {
        use axum::routing::any;
        let mode = scoped();
        let app = Router::new()
            .route("/v1/*rest", any(|| async { "ok" }))
            .layer(from_fn_with_state(
                mode.clone(),
                crate::http::require_bearer,
            ))
            .with_state(mode);
        let native = "apiVersion: orion.io/v1\nkind: Task\nmetadata:\n  name: pwn\nspec:\n  runtime:\n    type: native\n    exec: /bin/sh\n    args: [\"-c\", \"id\"]\n";
        let req = |tok: &str| {
            Request::builder()
                .uri("/v1/resources/apply")
                .method("POST")
                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                .body(Body::from(native))
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(req("sub")).await.unwrap().status(),
            StatusCode::FORBIDDEN,
            "submit token must not apply a native-runtime workload"
        );
        assert_eq!(
            app.oneshot(req("adm")).await.unwrap().status(),
            StatusCode::OK
        );
    }

    async fn send(router: Router, header: Option<&str>) -> (StatusCode, String) {
        let mut req = Request::builder().uri("/v1/ping").method("GET");
        if let Some(h) = header {
            req = req.header(header::AUTHORIZATION, h);
        }
        let resp = router
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn disabled_mode_lets_anyone_in() {
        let (status, body) = send(router(AuthMode::Disabled), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "pong");
    }

    #[tokio::test]
    async fn enforce_mode_rejects_missing_bearer() {
        let (status, _) = send(router(AuthMode::Enforce("s3cr3t".into())), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn enforce_mode_rejects_wrong_bearer() {
        let (status, _) = send(
            router(AuthMode::Enforce("s3cr3t".into())),
            Some("Bearer wrong"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn enforce_mode_rejects_non_bearer_scheme() {
        let (status, _) = send(
            router(AuthMode::Enforce("s3cr3t".into())),
            Some("Basic s3cr3t"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn enforce_mode_accepts_correct_bearer() {
        let (status, body) = send(
            router(AuthMode::Enforce("s3cr3t".into())),
            Some("Bearer s3cr3t"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "pong");
    }
}

// ---- ORION-7

#[test]
fn disabled_auth_refused_on_ipv6_unspecified() {
    let addr: std::net::SocketAddr = "[::]:7878".parse().unwrap();
    assert!(matches!(
        ensure_disabled_allowed(&AuthMode::Disabled, addr),
        Err(AuthError::DisabledNonLoopback(_))
    ));
    let lo: std::net::SocketAddr = "[::1]:7878".parse().unwrap();
    assert!(ensure_disabled_allowed(&AuthMode::Disabled, lo).is_ok());
}

#[test]
fn admin_wins_when_one_token_string_is_set_for_two_scopes() {
    let m = AuthMode::Scoped {
        admin: "same".into(),
        submit: Some("same".into()),
        read: Some("same".into()),
    };
    assert_eq!(m.scope_of("same"), Some(Scope::Admin));
    let m = AuthMode::Scoped {
        admin: "adm".into(),
        submit: Some("dup".into()),
        read: Some("dup".into()),
    };
    assert_eq!(m.scope_of("dup"), Some(Scope::Submit));
}

#[test]
fn native_runtime_detection() {
    assert!(yaml_uses_native_runtime(
        b"spec:\n  runtime:\n    kind: native\n    exec: x\n"
    ));
    assert!(yaml_uses_native_runtime(
        b"spec:\n  runtime:\n    type: Native\n"
    ));
    assert!(yaml_uses_native_runtime(
        b"spec: {runtime: {kind: \"native\"}}"
    ));
    assert!(yaml_uses_native_runtime(
        b"a: 1\n---\nspec:\n  runtime: {kind: native}\n"
    ));
    assert!(yaml_uses_native_runtime(
        b"x: &r {kind: native}\nspec:\n  runtime: *r\n"
    ));
    assert!(yaml_uses_native_runtime(
        b"steps:\n- runtime: {kind: native}\n"
    ));
    assert!(yaml_uses_native_runtime(b"runtime: [unclosed native"));
    assert!(!yaml_uses_native_runtime(
        b"spec:\n  runtime:\n    kind: docker\n    image: x\n"
    ));
    assert!(!yaml_uses_native_runtime(
        b"kind: Task\nmetadata: {name: a}\n"
    ));
}

#[cfg(feature = "nats")]
mod node_identity {
    use super::*;
    use crate::nats::*;

    #[test]
    fn node_permissions_are_limited_to_own_subjects() {
        let a = node_permissions("node-a").unwrap();
        assert!(a.subscribe.contains(&"orion.control.node-a.>".to_string()));
        assert!(!a.subscribe.iter().any(|s| s.contains("node-b")));
        assert!(a.publish.contains(&"orion.logs.node-a".to_string()));
        // No wildcard grant on control subjects: a node cannot command peers.
        assert!(!a.publish.iter().any(|s| s.starts_with("orion.control")));
        assert!(!a.publish.iter().any(|s| s == "orion.>"));
        assert_ne!(a, node_permissions("node-b").unwrap());
    }

    #[test]
    fn node_cannot_publish_as_another_node() {
        let a = node_permissions("node-a").unwrap();
        let b = node_permissions("node-b").unwrap();
        // Every telemetry subject a node may publish is suffixed with its own
        // id, so no subject granted to A is granted to B.
        for s in a.publish.iter() {
            assert!(s.ends_with(".node-a"), "{s} is not bound to node-a");
            assert!(!b.publish.contains(s), "{s} shared with node-b");
            assert!(!s.contains('*') && !s.contains('>'), "{s} is a wildcard");
        }
        for t in [
            "heartbeat",
            "node.inventory",
            "task.events",
            "service.health",
        ] {
            assert!(a.publish.contains(&format!("orion.{t}.node-a")));
            assert!(!a.publish.contains(&format!("orion.{t}.node-b")));
            // The old shared subjects are no longer writable by a node.
            assert!(!a.publish.contains(&format!("orion.{t}")));
        }
    }

    #[test]
    fn wildcard_node_ids_are_rejected() {
        for bad in ["", "*", ">", "a.b", "a b", "orion.>", "a*"] {
            assert!(node_permissions(bad).is_err(), "{bad:?}");
            assert!(NodeIdentity::new(bad, "pw").is_err(), "{bad:?}");
        }
    }

    #[test]
    fn node_cannot_use_another_nodes_identity() {
        let env = EnvScope::new(&[ENV_NATS_USER, ENV_NATS_PASSWORD]);
        env.set(ENV_NATS_PASSWORD, "pw");
        env.set(ENV_NATS_USER, "node-b");
        assert!(matches!(
            NodeIdentity::from_env("node-a"),
            Err(AuthError::IdentityMismatch { .. })
        ));
        env.set(ENV_NATS_USER, "node-a");
        let id = NodeIdentity::from_env("node-a").unwrap().unwrap();
        assert_eq!(id.node_id(), "node-a");
        assert!(!format!("{id:?}").contains("pw"));
    }

    #[test]
    fn rendered_config_gives_each_node_its_own_user() {
        let cfg = render_nats_authorization(
            "ctl",
            &[("a".into(), "pa".into()), ("b".into(), "pb".into())],
        )
        .unwrap();
        assert!(cfg.contains("user: \"a\", password: \"pa\""));
        assert!(cfg.contains("subscribe: [\"orion.control.a.>\""));
        assert!(cfg.contains("subscribe: [\"orion.control.b.>\""));
        assert!(
            render_nats_authorization("ctl", &[("a".into(), "x".into()), ("a".into(), "y".into())])
                .is_err()
        );
        assert!(render_nats_authorization("ctl", &[("controller".into(), "x".into())]).is_err());
    }

    fn enforce() -> AuthMode {
        AuthMode::Enforce("cluster-secret".into())
    }

    fn some(s: &str) -> Option<String> {
        Some(s.to_owned())
    }

    #[test]
    fn node_and_controller_permissions_have_no_inbox() {
        let n = node_permissions("node-a").unwrap();
        let c = controller_permissions();
        for p in [&n, &c] {
            assert!(!p.publish.iter().any(|s| s.contains("_INBOX")));
            assert!(!p.subscribe.iter().any(|s| s.contains("_INBOX")));
        }
        let cfg = render_nats_authorization("ctl", &[("node-a".into(), "pa".into())]).unwrap();
        assert!(!cfg.contains("_INBOX"));
    }

    #[test]
    fn resolve_agent_refuses_without_identity_in_enforce_mode() {
        let e = decide_node_creds(&enforce(), "node-a", None, None, false).unwrap_err();
        assert!(matches!(e, AuthError::NodeIdentityRequired { .. }));
        let msg = e.to_string();
        assert!(msg.contains("ORION_NATS_PASSWORD"), "{msg}");
        assert!(msg.contains("--legacy-shared-token"), "{msg}");
        // A user without a password is not an identity either.
        assert!(decide_node_creds(&enforce(), "node-a", some("node-a"), None, false).is_err());
        // Scoped mode is enforcing too.
        let scoped = enforce().with_scoped_tokens(some("s"), None);
        assert!(decide_node_creds(&scoped, "node-a", None, None, false).is_err());
    }

    #[test]
    fn resolve_agent_legacy_flag_allows_shared_token() {
        let c = decide_node_creds(&enforce(), "node-a", None, None, true).unwrap();
        assert_eq!(c, NatsCreds::SharedToken("cluster-secret".into()));
        // A per-node identity wins even when legacy is set.
        let c = decide_node_creds(&enforce(), "node-a", None, some("pw"), true).unwrap();
        assert_eq!(
            c,
            NatsCreds::UserPassword {
                user: "node-a".into(),
                password: "pw".into()
            }
        );
        assert!(!format!("{c:?}").contains("pw\""));
    }

    #[test]
    fn resolve_disabled_mode_is_anonymous() {
        let c = decide_node_creds(&AuthMode::Disabled, "node-a", None, None, false).unwrap();
        assert_eq!(c, NatsCreds::Anonymous);
        let c = decide_controller_creds(&AuthMode::Disabled, None, None, false).unwrap();
        assert_eq!(c, NatsCreds::Anonymous);
    }

    #[test]
    fn resolve_controller_refuses_shared_token_without_legacy() {
        let e = decide_controller_creds(&enforce(), None, None, false).unwrap_err();
        assert!(e.to_string().contains("--legacy-shared-token"));
        // Password alone (no user) is not enough for the controller.
        assert!(decide_controller_creds(&enforce(), None, some("pw"), false).is_err());
        assert_eq!(
            decide_controller_creds(&enforce(), None, None, true).unwrap(),
            NatsCreds::SharedToken("cluster-secret".into())
        );
        assert_eq!(
            decide_controller_creds(&enforce(), some("controller"), some("pw"), false).unwrap(),
            NatsCreds::UserPassword {
                user: "controller".into(),
                password: "pw".into()
            }
        );
    }

    #[test]
    fn node_identity_user_mismatch_still_rejected() {
        let e =
            decide_node_creds(&enforce(), "node-a", some("node-b"), some("pw"), true).unwrap_err();
        assert!(matches!(e, AuthError::IdentityMismatch { .. }));
    }
}
