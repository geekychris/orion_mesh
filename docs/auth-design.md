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
- **Accepted defaults (needs human sign-off):** the agent still defaults to the
  shared cluster token and keeps the native adapter on; harden with
  `--require-node-identity` / `--disable-native`. Flipping these defaults would
  break existing deployments.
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
- **Defence in depth (agent):** `--require-node-identity`
  (`ORION_REQUIRE_NODE_IDENTITY`) refuses the shared-token fallback;
  `--disable-native` (`ORION_DISABLE_NATIVE`) removes the native adapter so the
  node refuses native work. Neither is the default (migration compatibility).
- **Tests:** `crates/orion-auth/tests/nats_server.rs` runs real nats-server
  permission checks; it skips loudly when `nats-server` is not on PATH
  (`ORION_REQUIRE_NATS_SERVER=1` makes the skip a failure).
- **Limitation:** the legacy shared-token mode (no `ORION_NATS_PASSWORD`)
  remains the default and has no per-node binding. Logs/metrics payloads are
  not cross-checked against the subject.
- **Deviation to accept:** no separate `native` scope (admin only), and
  user/password instead of NKeys/JWT. A person should explicitly accept these.

### Migration

1. Run `orion nats-auth --node <id> ... --out-dir DIR`, then `include
   "nats-authorization.conf"` in nats-server.conf in place of
   `authorization { token }` (secrets may be replaced by bcrypt hashes; the
   `*.secret` files hold the plaintext). Upgrade controller and agents together:
   the telemetry subjects changed, so old agents are not heard by a new
   controller.
2. Set `ORION_NATS_PASSWORD` on each agent; `ORION_NATS_USER=controller` +
   `ORION_NATS_PASSWORD` on the controller. Other components keep working only
   if given their own user.
3. Optionally set `ORION_SUBMIT_TOKEN` / `ORION_READ_TOKEN`. Anyone applying
   native workloads must now use the admin token.

## Follow-ups (not done)

1. **NKeys/JWT** (see ORION-7 above for what shipped). Original note: Replace the shared NATS token with NKeys/JWT per
   node (operator → account → user), so a compromised node can be revoked and
   agents can be limited to their own subjects. Agents currently still share
   the cluster token on NATS, which is how any node can be told to run native
   (unsandboxed) processes (`orion-runtime/src/native.rs`).
2. **mTLS between nodes** (NATS TLS + client certs, and TLS on the controller
   API) so tokens are not sent in clear text across hosts.
3. **Secret storage.** `orion-runtime/src/secrets.rs` stores secrets as
   plaintext files. Move to an encrypted store / external secret manager, with
   file mode 0600 enforced meanwhile.
4. **Dev-build gating.** Compile `ORION_AUTH_DISABLED` out of release builds
   entirely (loopback-only refusal is the interim guard).
5. Scope enforcement on the NATS plane (the scopes here cover the HTTP API only).
