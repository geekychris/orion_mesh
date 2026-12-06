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
//! No mTLS, no NKEYs, no per-node identity yet; see `docs/auth-design.md`.

use std::path::PathBuf;
use thiserror::Error;

pub const ENV_TOKEN: &str = "ORION_CLUSTER_TOKEN";
pub const ENV_DISABLED: &str = "ORION_AUTH_DISABLED";
pub const ENV_SUBMIT_TOKEN: &str = "ORION_SUBMIT_TOKEN";
pub const ENV_READ_TOKEN: &str = "ORION_READ_TOKEN";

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
        req: Request<Body>,
        next: Next,
    ) -> Response {
        if mode.is_disabled() {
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
        if granted >= need {
            next.run(req).await
        } else {
            reject(StatusCode::FORBIDDEN, "token scope insufficient")
        }
    }

    fn reject(status: StatusCode, msg: &'static str) -> Response {
        (status, msg).into_response()
    }
}

// ---------------------------------------------------------------- nats helper

#[cfg(feature = "nats")]
pub mod nats {
    use super::AuthMode;

    /// Build the standard NATS connect options for an OrionMesh component.
    /// When [`AuthMode::Enforce`], the cluster token is passed as the connection token.
    pub fn connect_options(mode: &AuthMode) -> async_nats::ConnectOptions {
        let opts = async_nats::ConnectOptions::new();
        match mode.token() {
            Some(t) => opts.token(t.to_owned()),
            None => opts,
        }
    }
}

#[cfg(test)]
mod tests;
