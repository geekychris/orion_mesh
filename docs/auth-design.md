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

## Follow-ups (not done)

1. **Per-node identity.** Replace the shared NATS token with NKeys/JWT per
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
