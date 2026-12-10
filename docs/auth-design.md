# Auth design (ORION-6)

## Delivered in this slice

- **Scoped HTTP tokens.** The cluster token (`ORION_CLUSTER_TOKEN` / token file)
  is the *admin* token. Optionally set `ORION_SUBMIT_TOKEN` (read + apply
  resources + dispatch workloads) and `ORION_READ_TOKEN` (GET-only, plus the
  read-only `POST /v1/find`). Anything not explicitly classified (delete,
  stop/restart, new mutating routes) requires admin. Insufficient scope → 403,
  bad/missing token → 401.
- **`ORION_AUTH_DISABLED=1` is refused on non-loopback binds.** The controller
  exits before connecting to NATS if auth is disabled and `--bind` /
  `ORION_HTTP_BIND` is not a loopback address. Default bind is `127.0.0.1:7878`
  and default auth is enforced; `orion up` keeps its dev convenience (disabled
  auth) only on its loopback default bind, and `orion up --auth` enforces.

## ORION-7: native runtime gate + per-node NATS identity

- **Native runtime is admin-only.** `require_bearer` buffers
  `POST /v1/resources/apply` bodies for non-admin tokens and returns 403 if any
  `runtime:` block selects `native` (`kind:`/`type:`, case-insensitive, aliases
  and multi-doc expanded, fail-closed on unparseable bodies mentioning
  "native"). `POST /v1/dispatch/...` of a stored native workload also needs an
  admin token (the middleware passes the granted `Scope` to the controller).
  `Workflow` steps and `Schedule` `task:` references are dispatched by the
  controller itself, so applying one with a non-admin token also requires every
  referenced Task to already exist and be non-native (403 otherwise).
  There is no separate `native` scope; admin is the only way.
- **Fail closed by default (NATS).** In enforce mode an agent refuses to
  start without a per-node identity (`ORION_NATS_PASSWORD`), and the controller
  refuses to start without `ORION_NATS_USER` + `ORION_NATS_PASSWORD`. The only
  way back to the shared cluster token is the explicit, insecure opt-in
  `--legacy-shared-token` / `ORION_NATS_LEGACY_TOKEN=1` (both components; it
  logs a warning). With `ORION_AUTH_DISABLED=1` (loopback-only dev) NATS stays
  anonymous. `orion up --auth` sets the legacy flag for its children because
  its local nats-server has no authorization block; that mode is **dev-only**
  and must not be used for a real multi-node deployment.
- **Per-node NATS identity.** One NATS user per node (`user` = node id, own
  secret) with subject permissions: publish only its own
  `orion.{heartbeat,node.inventory,task.events,service.health,logs,metrics}.<id>`
  subjects, subscribe only to `orion.control.<id>.>`. Node telemetry subjects
  now carry the node id as the last token (was the shared `orion.heartbeat`
  etc.); the controller subscribes to `orion.heartbeat.*` and so on and drops
  any message whose payload `node_id` differs from its subject, so a node
  cannot act as another node. `orion nats-auth --node a --node b` generates
  the secrets (0600 files, never printed) and the nats-server `authorization`
  block (`orion_auth::nats::render_nats_authorization`). Agents read `ORION_NATS_PASSWORD` (and optional
  `ORION_NATS_USER`, which must equal the node id); the controller uses
  `ORION_NATS_USER=controller` + `ORION_NATS_PASSWORD`.
  *Deviation:* user/password rather than NKeys/JWT, because the workspace
  builds async-nats without `nkeys` (RUSTSEC-2026-0620). Same model; NKeys can
  replace it once the advisory is fixed.
- **Settings:** controller `--submit-token` / `--read-token`
  (`ORION_SUBMIT_TOKEN` / `ORION_READ_TOKEN`); the `orion` CLI accepts the same flags.
- **Defence in depth (agent):** `--disable-native` (`ORION_DISABLE_NATIVE`)
  removes the native adapter so the node refuses native work. Not the default.
- **No request/reply.** `_INBOX.>` is not granted to any node or to the
  controller (nothing in-tree uses request/reply, and an inbox grant would let
  a node read or spoof others' replies). Add it per identity only if needed.
- **Tests:** `crates/orion-auth/tests/nats_server.rs` runs real nats-server
  permission checks; the tests are `#[ignore]`d and need `nats-server` on PATH
  (`cargo test -p orion-auth -- --ignored`); a missing broker fails them.
- **Limitation:** logs/metrics payloads are not cross-checked against the
  subject; sidecar/webhook/bridge/CLI NATS clients have no per-node identity.
- **Decisions (reviewed 2026-12-10):** user/password per node instead of
  NKeys/JWT is accepted for now, because async-nats's `nkeys` feature is held
  back by RUSTSEC-2026-0620; switching to NKeys once the advisory is fixed is a
  follow-up (below). Native stays admin-only: there is no separate `native`
  scope.

### Migration

Enforce-mode controllers and agents now refuse to start without per-node
credentials. Upgrade controller and agents together (telemetry subjects
changed; old agents are not heard by a new controller, and there is no rollback
window).

1. Run `orion nats-auth --node <id> ... --out-dir DIR`, then `include
   "nats-authorization.conf"` in nats-server.conf in place of
   `authorization { token }` (secrets may be replaced by bcrypt hashes; the
   `*.secret` files hold the plaintext).
2. Set `ORION_NATS_PASSWORD` on each agent (user = its node id); set
   `ORION_NATS_USER=controller` + `ORION_NATS_PASSWORD` on the controller.
   Other NATS clients keep working only if given their own user.
3. Optionally set `ORION_SUBMIT_TOKEN` / `ORION_READ_TOKEN`. Anyone applying
   native workloads must now use the admin token.
4. Stop-gap only: keep the old broker config and set
   `ORION_NATS_LEGACY_TOKEN=1` (or `--legacy-shared-token`) on the controller
   and every agent. This keeps the shared-token impersonation hole open.
   `--require-node-identity` / `ORION_REQUIRE_NODE_IDENTITY` no longer exist;
   fail-closed is the default.

## Follow-ups (not done)

1. **NKeys/JWT** (switch from the per-node user/password shipped in ORION-7 once RUSTSEC-2026-0620 is fixed and async-nats's `nkeys` feature can be enabled). Original note: Replace the shared NATS token with NKeys/JWT per
   node (operator → account → user), so a compromised node can be revoked and
   agents can be limited to their own subjects. 
2. **mTLS between nodes** (NATS TLS + client certs, and TLS on the controller
   API) so tokens are not sent in clear text across hosts.
3. **Secret storage.** `orion-runtime/src/secrets.rs` stores secrets as
   plaintext files. Move to an encrypted store / external secret manager, with
   file mode 0600 enforced meanwhile.
4. **Dev-build gating.** Compile `ORION_AUTH_DISABLED` out of release builds
   entirely (loopback-only refusal is the interim guard).
5. Scope enforcement on the NATS plane (the scopes here cover the HTTP API only).
