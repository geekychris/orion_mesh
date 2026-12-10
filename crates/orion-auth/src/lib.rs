//! Shared cluster auth — token loader + bearer middleware + NATS auth helper.
//!
//! Operating modes (chosen by [`AuthMode::from_env`]):
//! - **Enforce** — token loaded from `~/.config/orion/cluster.token` or
//!   `ORION_CLUSTER_TOKEN`. NATS connections pass it as the connection token;
//!   HTTP requests must carry `Authorization: Bearer <token>`.
//! - **Disabled** — `ORION_AUTH_DISABLED=1`. Both planes accept anything.
//!   For dev only; log a single WARN on startup.
//!
//! **Scoped tokens** (ORION-6): the cluster token is the *admin* token. Optional
//! `ORION_SUBMIT_TOKEN` (may read + apply/dispatch workloads) and
//! `ORION_READ_TOKEN` (GET-only) let operators hand out least-privilege
//! credentials for the HTTP API. See [`Scope`] and `docs/auth-design.md`.
//!
//! **Native runtime** (ORION-7): the unsandboxed `native` runtime is admin-only.
//! A submit token that applies a resource using it is refused (403), and the
//! controller refuses to dispatch a stored native workload for a non-admin
//! caller. See [`yaml_uses_native_runtime`].
//!
//! **Per-node NATS identity** (ORION-7): see [`nats::NodeIdentity`] and
//! [`nats::render_nats_authorization`]. No mTLS yet; see `docs/auth-design.md`.

use std::path::PathBuf;
use thiserror::Error;

pub const ENV_TOKEN: &str = "ORION_CLUSTER_TOKEN";
pub const ENV_DISABLED: &str = "ORION_AUTH_DISABLED";
pub const ENV_SUBMIT_TOKEN: &str = "ORION_SUBMIT_TOKEN";
pub const ENV_READ_TOKEN: &str = "ORION_READ_TOKEN";
pub const ENV_NATS_USER: &str = "ORION_NATS_USER";
pub const ENV_NATS_PASSWORD: &str = "ORION_NATS_PASSWORD";
/// Explicit opt-in to the legacy shared cluster token on NATS (ORION-7).
pub const ENV_NATS_LEGACY_TOKEN: &str = "ORION_NATS_LEGACY_TOKEN";

/// Privilege level of an HTTP credential. Ordered: `Read < Submit < Admin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    /// Read-only: GET/HEAD and the read-only `POST /v1/find` query.
    Read,
    /// Read plus applying resources and dispatching (running) workloads.
    Submit,
    /// Everything, including delete and stop/restart control.
    Admin,
}

impl Scope {
    /// Minimum scope needed for an HTTP request. Unknown mutating requests
    /// default to `Admin` (deny by default).
    pub fn required(method: &str, path: &str) -> Scope {
        match method {
            "GET" | "HEAD" | "OPTIONS" => Scope::Read,
            "POST" if path == "/v1/find" => Scope::Read,
            "POST" if path == "/v1/resources/apply" || path.starts_with("/v1/dispatch/") => {
                Scope::Submit
            }
            _ => Scope::Admin,
        }
    }
}

/// True when a YAML request body declares (anywhere) a `runtime:` block that
/// selects the unsandboxed `native` runtime. Deliberately over-inclusive: it
/// accepts both `kind:` (the real tag) and `type:` and ignores case, expands
/// YAML aliases/merge keys, scans every document, and treats an unparseable
/// body that mentions "native" as native (fail closed).
#[cfg(feature = "axum")]
pub fn yaml_uses_native_runtime(body: &[u8]) -> bool {
    use serde::Deserialize;
    use serde_yaml_ng::Value;

    fn is_native(v: &Value) -> bool {
        match v {
            Value::String(s) => s.eq_ignore_ascii_case("native"),
            Value::Mapping(m) => ["kind", "type"].iter().any(
                |k| matches!(m.get(*k), Some(Value::String(s)) if s.eq_ignore_ascii_case("native")),
            ),
            _ => false,
        }
    }
    fn walk(v: &Value) -> bool {
        match v {
            Value::Mapping(m) => m.iter().any(|(k, val)| {
                (matches!(k, Value::String(s) if s == "runtime") && is_native(val)) || walk(val)
            }),
            Value::Sequence(seq) => seq.iter().any(walk),
            Value::Tagged(t) => walk(&t.value),
            _ => false,
        }
    }

    let fail_closed = || {
        String::from_utf8_lossy(body)
            .to_ascii_lowercase()
            .contains("native")
    };
    let Ok(text) = std::str::from_utf8(body) else {
        return fail_closed();
    };
    for doc in serde_yaml_ng::Deserializer::from_str(text) {
        match Value::deserialize(doc) {
            Ok(mut v) => {
                if v.apply_merge().is_err() || walk(&v) {
                    return true;
                }
            }
            Err(_) => return fail_closed(),
        }
    }
    false
}

/// Refuse to run with auth disabled when the API is reachable off-host.
pub fn ensure_disabled_allowed(
    mode: &AuthMode,
    bind: std::net::SocketAddr,
) -> Result<(), AuthError> {
    if mode.is_disabled() && !bind.ip().is_loopback() {
        return Err(AuthError::DisabledNonLoopback(bind));
    }
    Ok(())
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error(
        "auth required but no token configured (set {ENV_TOKEN}, drop a token file, or set {ENV_DISABLED}=1 for dev)"
    )]
    MissingToken,
    #[error(
        "{ENV_DISABLED}=1 is refused when binding non-loopback address {0}: it would expose unauthenticated workload execution. Bind a loopback address (127.0.0.1) or unset {ENV_DISABLED} and configure a cluster token"
    )]
    DisabledNonLoopback(std::net::SocketAddr),
    #[error("invalid or duplicate node id {0:?} (use letters, digits, '-' and '_' only)")]
    BadNodeId(String),
    #[error("{ENV_NATS_USER}={configured:?} does not match this node's id {node:?}")]
    IdentityMismatch { configured: String, node: String },
    #[error(
        "no per-node NATS identity: set {ENV_NATS_PASSWORD} (see `orion nats-auth`){hint}, or opt in to the insecure shared cluster token with --legacy-shared-token / {ENV_NATS_LEGACY_TOKEN}=1"
    )]
    NodeIdentityRequired { hint: &'static str },
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone)]
pub enum AuthMode {
    /// Single cluster token with admin scope.
    Enforce(String),
    /// Cluster (admin) token plus optional lower-privilege tokens.
    Scoped {
        admin: String,
        submit: Option<String>,
        read: Option<String>,
    },
    Disabled,
}

impl AuthMode {
    /// Resolution order:
    /// 1. `ORION_AUTH_DISABLED=1` (or truthy) → [`AuthMode::Disabled`].
    /// 2. `ORION_CLUSTER_TOKEN=<token>` → [`AuthMode::Enforce`] with that token.
    /// 3. A token file (`$ORION_TOKEN_FILE` or `~/.config/orion/cluster.token`)
    ///    that exists and is non-empty → [`AuthMode::Enforce`] with its contents.
    /// 4. Else [`AuthError::MissingToken`].
    pub fn from_env() -> Result<Self, AuthError> {
        let mode = Self::admin_from_env()?;
        let submit = env_token(ENV_SUBMIT_TOKEN);
        let read = env_token(ENV_READ_TOKEN);
        match mode {
            AuthMode::Enforce(admin) if submit.is_some() || read.is_some() => {
                Ok(AuthMode::Scoped {
                    admin,
                    submit,
                    read,
                })
            }
            m => Ok(m),
        }
    }

    /// Layer explicitly provided (e.g. CLI flag) submit/read tokens over this
    /// mode. `None` keeps what is already configured; blank values are ignored.
    /// No effect on [`AuthMode::Disabled`].
    pub fn with_scoped_tokens(self, submit: Option<String>, read: Option<String>) -> Self {
        let clean = |t: Option<String>| t.map(|t| t.trim().to_owned()).filter(|t| !t.is_empty());
        let (submit, read) = (clean(submit), clean(read));
        match self {
            AuthMode::Enforce(admin) if submit.is_some() || read.is_some() => AuthMode::Scoped {
                admin,
                submit,
                read,
            },
            AuthMode::Scoped {
                admin,
                submit: s0,
                read: r0,
            } => AuthMode::Scoped {
                admin,
                submit: submit.or(s0),
                read: read.or(r0),
            },
            m => m,
        }
    }

    fn admin_from_env() -> Result<Self, AuthError> {
        if is_disabled() {
            tracing::warn!("{ENV_DISABLED}=1 — auth disabled. Never run this way in production.");
            return Ok(AuthMode::Disabled);
        }
        if let Ok(t) = std::env::var(ENV_TOKEN) {
            let t = t.trim();
            if !t.is_empty() {
                return Ok(AuthMode::Enforce(t.to_owned()));
            }
        }
        let path = token_path();
        match std::fs::read_to_string(&path) {
            Ok(s) => {
                let t = s.trim();
                if t.is_empty() {
                    Err(AuthError::MissingToken)
                } else {
                    Ok(AuthMode::Enforce(t.to_owned()))
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(AuthError::MissingToken),
            Err(e) => Err(AuthError::Io(e)),
        }
    }

    /// Returns the admin bearer token when enforcing.
    pub fn token(&self) -> Option<&str> {
        match self {
            AuthMode::Enforce(t) => Some(t),
            AuthMode::Scoped { admin, .. } => Some(admin),
            AuthMode::Disabled => None,
        }
    }

    /// Scope granted by a presented bearer token, if it matches any.
    pub fn scope_of(&self, presented: &str) -> Option<Scope> {
        let eq = |want: &str| ct_eq(presented.as_bytes(), want.as_bytes());
        // Evaluate every comparison (no early exit between tokens).
        match self {
            AuthMode::Disabled => Some(Scope::Admin),
            AuthMode::Enforce(a) => eq(a).then_some(Scope::Admin),
            AuthMode::Scoped {
                admin,
                submit,
                read,
            } => {
                let a = eq(admin);
                let s = submit.as_deref().map(eq).unwrap_or(false);
                let r = read.as_deref().map(eq).unwrap_or(false);
                if a {
                    Some(Scope::Admin)
                } else if s {
                    Some(Scope::Submit)
                } else if r {
                    Some(Scope::Read)
                } else {
                    None
                }
            }
        }
    }

    pub fn is_disabled(&self) -> bool {
        matches!(self, AuthMode::Disabled)
    }
}

fn env_token(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_disabled() -> bool {
    matches!(
        std::env::var(ENV_DISABLED).as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes") | Ok("YES")
    )
}

pub fn token_path() -> PathBuf {
    if let Some(p) = std::env::var_os("ORION_TOKEN_FILE") {
        return PathBuf::from(p);
    }
    if let Some(home) = std::env::var_os("HOME") {
        let mut p = PathBuf::from(home);
        p.push(".config/orion/cluster.token");
        return p;
    }
    PathBuf::from("/etc/orion/cluster.token")
}

// ---------------------------------------------------------------- axum middleware

#[cfg(feature = "axum")]
pub mod http {
    use super::{AuthMode, Scope};
    use axum::{
        body::Body,
        extract::Request,
        http::{StatusCode, header},
        middleware::Next,
        response::{IntoResponse, Response},
    };

    /// Axum middleware: enforces `Authorization: Bearer <token>` when the mode
    /// is [`AuthMode::Enforce`]. When disabled, lets everything through.
    /// Wire it in with `.layer(axum::middleware::from_fn_with_state(mode, require_bearer))`.
    pub async fn require_bearer(
        axum::extract::State(mode): axum::extract::State<AuthMode>,
        mut req: Request<Body>,
        next: Next,
    ) -> Response {
        if mode.is_disabled() {
            req.extensions_mut().insert(Scope::Admin);
            return next.run(req).await;
        }
        let got = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "));
        let Some(granted) = got.and_then(|g| mode.scope_of(g)) else {
            return reject(StatusCode::UNAUTHORIZED, "invalid bearer token");
        };
        let need = Scope::required(req.method().as_str(), req.uri().path());
        if granted < need {
            return reject(StatusCode::FORBIDDEN, "token scope insufficient");
        }
        // The unsandboxed `native` runtime is admin-only. Apply bodies are
        // inspected here; dispatch of already-stored resources is checked by
        // the controller using the granted `Scope` extension set below.
        if granted < Scope::Admin
            && req.method() == axum::http::Method::POST
            && req.uri().path() == "/v1/resources/apply"
        {
            let (parts, body) = req.into_parts();
            let Ok(bytes) = axum::body::to_bytes(body, MAX_APPLY_BODY).await else {
                return reject(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
            };
            // Parsing up to MAX_APPLY_BODY of YAML is CPU work: keep it off
            // the async worker threads. A failed join fails closed.
            let native = tokio::task::spawn_blocking(move || {
                let uses = super::yaml_uses_native_runtime(&bytes);
                (uses, bytes)
            })
            .await;
            let Ok((native, bytes)) = native else {
                return reject(StatusCode::INTERNAL_SERVER_ERROR, "apply inspection failed");
            };
            if native {
                return reject(
                    StatusCode::FORBIDDEN,
                    "the native runtime requires an admin token",
                );
            }
            req = Request::from_parts(parts, Body::from(bytes));
        }
        req.extensions_mut().insert(granted);
        next.run(req).await
    }

    /// Cap on an apply body buffered for inspection.
    const MAX_APPLY_BODY: usize = 2 * 1024 * 1024;

    fn reject(status: StatusCode, msg: &'static str) -> Response {
        (status, msg).into_response()
    }
}

// ---------------------------------------------------------------- nats helper

#[cfg(feature = "nats")]
pub mod nats {
    //! NATS auth: per-node identity (ORION-7); the shared token only with an
    //! explicit legacy opt-in.
    //!
    //! Per-node identity uses one NATS *user* per node (`user = node id`, its
    //! own secret) with subject permissions limiting it to its own control /
    //! log / metric subjects. This uses plain user+password rather than NKeys
    //! because the workspace deliberately builds async-nats without the
    //! `nkeys` feature (RUSTSEC-2026-0620 via curve25519-dalek); the server-side
    //! model (one identity + permission set per node) is the same, and the
    //! secret in `nats-server.conf` can be a bcrypt hash.
    use super::{AuthError, AuthMode};

    pub use super::{ENV_NATS_LEGACY_TOKEN, ENV_NATS_PASSWORD, ENV_NATS_USER};

    /// Which credentials a component will present to NATS.
    #[derive(Clone, PartialEq, Eq)]
    pub enum NatsCreds {
        /// No credentials (only reachable when HTTP auth is disabled: dev).
        Anonymous,
        /// The shared cluster token (explicit legacy opt-in only).
        SharedToken(String),
        /// A per-identity user and password.
        UserPassword { user: String, password: String },
    }

    impl std::fmt::Debug for NatsCreds {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                NatsCreds::Anonymous => f.write_str("Anonymous"),
                NatsCreds::SharedToken(_) => f.write_str("SharedToken(..)"),
                NatsCreds::UserPassword { user, .. } => f
                    .debug_struct("UserPassword")
                    .field("user", user)
                    .finish_non_exhaustive(),
            }
        }
    }

    impl NatsCreds {
        /// Short, secret-free name of the credential mode (for logging).
        pub fn mode_name(&self) -> &'static str {
            match self {
                NatsCreds::Anonymous => "anonymous",
                NatsCreds::SharedToken(_) => "legacy-shared-token",
                NatsCreds::UserPassword { .. } => "per-node-user-password",
            }
        }

        pub fn connect_options(&self) -> async_nats::ConnectOptions {
            match self {
                NatsCreds::Anonymous => async_nats::ConnectOptions::new(),
                NatsCreds::SharedToken(t) => async_nats::ConnectOptions::new().token(t.clone()),
                NatsCreds::UserPassword { user, password } => {
                    async_nats::ConnectOptions::with_user_and_password(
                        user.clone(),
                        password.clone(),
                    )
                }
            }
        }
    }

    /// Shared fallback decision: no per-identity credentials were given.
    fn fallback(mode: &AuthMode, legacy: bool, hint: &'static str) -> Result<NatsCreds, AuthError> {
        match mode.token() {
            // Auth disabled (loopback-only dev): there is no shared token.
            None => Ok(NatsCreds::Anonymous),
            Some(t) if legacy => {
                tracing::warn!(
                    "{ENV_NATS_LEGACY_TOKEN}: using the shared cluster token on NATS; any holder can impersonate any node"
                );
                Ok(NatsCreds::SharedToken(t.to_owned()))
            }
            Some(_) => Err(AuthError::NodeIdentityRequired { hint }),
        }
    }

    /// Decide an agent's NATS credentials. A per-node password always wins
    /// (the user is the node id; a differing `user` is rejected). Without one,
    /// enforce mode fails closed unless `legacy` is set.
    pub fn decide_node_creds(
        mode: &AuthMode,
        node_id: &str,
        user: Option<String>,
        password: Option<String>,
        legacy: bool,
    ) -> Result<NatsCreds, AuthError> {
        let Some(pw) = password else {
            return fallback(mode, legacy, "");
        };
        if let Some(user) = user
            && user != node_id
        {
            return Err(AuthError::IdentityMismatch {
                configured: user,
                node: node_id.to_owned(),
            });
        }
        let id = NodeIdentity::new(node_id, &pw)?;
        Ok(NatsCreds::UserPassword {
            user: id.node_id,
            password: id.password,
        })
    }

    /// Decide the controller's NATS credentials: `ORION_NATS_USER` +
    /// `ORION_NATS_PASSWORD` when both are set, otherwise as for agents.
    pub fn decide_controller_creds(
        mode: &AuthMode,
        user: Option<String>,
        password: Option<String>,
        legacy: bool,
    ) -> Result<NatsCreds, AuthError> {
        match (user, password) {
            (Some(user), Some(password)) => Ok(NatsCreds::UserPassword { user, password }),
            _ => fallback(mode, legacy, " and ORION_NATS_USER=controller"),
        }
    }

    /// [`decide_node_creds`] reading `ORION_NATS_USER` / `ORION_NATS_PASSWORD`.
    pub fn resolve_node_creds(
        mode: &AuthMode,
        node_id: &str,
        legacy: bool,
    ) -> Result<NatsCreds, AuthError> {
        decide_node_creds(
            mode,
            node_id,
            super::env_token(ENV_NATS_USER),
            super::env_token(ENV_NATS_PASSWORD),
            legacy,
        )
    }

    /// [`decide_controller_creds`] reading the environment.
    pub fn resolve_controller_creds(mode: &AuthMode, legacy: bool) -> Result<NatsCreds, AuthError> {
        decide_controller_creds(
            mode,
            super::env_token(ENV_NATS_USER),
            super::env_token(ENV_NATS_PASSWORD),
            legacy,
        )
    }

    /// A node's own NATS credentials.
    #[derive(Clone)]
    pub struct NodeIdentity {
        node_id: String,
        password: String,
    }

    impl std::fmt::Debug for NodeIdentity {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("NodeIdentity")
                .field("node_id", &self.node_id)
                .finish_non_exhaustive()
        }
    }

    /// A node id must be one safe NATS subject token, otherwise it could be
    /// used to smuggle wildcards into the permission set.
    pub fn validate_node_id(id: &str) -> Result<(), AuthError> {
        let ok = !id.is_empty()
            && id.len() <= 128
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
        if ok {
            Ok(())
        } else {
            Err(AuthError::BadNodeId(id.to_owned()))
        }
    }

    impl NodeIdentity {
        pub fn new(node_id: &str, password: &str) -> Result<Self, AuthError> {
            validate_node_id(node_id)?;
            if password.is_empty() {
                return Err(AuthError::MissingToken);
            }
            Ok(Self {
                node_id: node_id.to_owned(),
                password: password.to_owned(),
            })
        }

        /// `ORION_NATS_PASSWORD` for this node; `ORION_NATS_USER`, if set, must
        /// equal the node id (a node cannot present another node's identity).
        /// `Ok(None)` when no per-node password is configured (legacy token).
        pub fn from_env(node_id: &str) -> Result<Option<Self>, AuthError> {
            let Some(pw) = super::env_token(ENV_NATS_PASSWORD) else {
                return Ok(None);
            };
            if let Some(user) = super::env_token(ENV_NATS_USER)
                && user != node_id
            {
                return Err(AuthError::IdentityMismatch {
                    configured: user,
                    node: node_id.to_owned(),
                });
            }
            Self::new(node_id, &pw).map(Some)
        }

        pub fn node_id(&self) -> &str {
            &self.node_id
        }

        pub fn connect_options(&self) -> async_nats::ConnectOptions {
            async_nats::ConnectOptions::with_user_and_password(
                self.node_id.clone(),
                self.password.clone(),
            )
        }
    }

    /// Subject permissions for one NATS user.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Permissions {
        pub publish: Vec<String>,
        pub subscribe: Vec<String>,
    }

    /// What an agent may do: publish its own telemetry and subscribe only to
    /// its own control subjects.
    pub fn node_permissions(node_id: &str) -> Result<Permissions, AuthError> {
        validate_node_id(node_id)?;
        Ok(Permissions {
            publish: [
                format!("orion.heartbeat.{node_id}"),
                format!("orion.node.inventory.{node_id}"),
                format!("orion.task.events.{node_id}"),
                format!("orion.service.health.{node_id}"),
                format!("orion.logs.{node_id}"),
                format!("orion.metrics.{node_id}"),
            ]
            .into(),
            subscribe: vec![format!("orion.control.{node_id}.>")],
        })
    }

    /// The controller (and other trusted control-plane processes) may use all
    /// `orion.>` subjects.
    pub fn controller_permissions() -> Permissions {
        Permissions {
            publish: vec!["orion.>".into()],
            subscribe: vec!["orion.>".into()],
        }
    }

    fn q(s: &str) -> String {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    }

    fn list(v: &[String]) -> String {
        v.iter().map(|s| q(s)).collect::<Vec<_>>().join(", ")
    }

    fn user_block(user: &str, secret: &str, p: &Permissions) -> String {
        format!(
            "    {{ user: {}, password: {}, permissions: {{ publish: [{}], subscribe: [{}] }} }}\n",
            q(user),
            q(secret),
            list(&p.publish),
            list(&p.subscribe)
        )
    }

    /// Render the `authorization { users = [...] }` block of a nats-server
    /// config: one user per node (own permissions) plus the controller.
    /// Secrets are written verbatim, so bcrypt hashes (`$2a$...`) work.
    pub fn render_nats_authorization(
        controller_secret: &str,
        nodes: &[(String, String)],
    ) -> Result<String, AuthError> {
        let mut seen = std::collections::HashSet::new();
        let mut out = String::from("authorization {\n  users = [\n");
        out.push_str(&user_block(
            "controller",
            controller_secret,
            &controller_permissions(),
        ));
        for (id, secret) in nodes {
            if id == "controller" || !seen.insert(id.clone()) {
                return Err(AuthError::BadNodeId(id.clone()));
            }
            out.push_str(&user_block(id, secret, &node_permissions(id)?));
        }
        out.push_str("  ]\n}\n");
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
