# Changelog

## Isolated sessions and approved delegation batches — Unreleased

- Breaking change for opt-in isolated sessions and read-only batch children.
  Both now require `RuntimeNativeIsolationFeature` and one matching
  `RuntimeNativeBindingPrefix` token from a verified host. Use
  `RuntimeNativeIsolationBinding` to check this pair. The Worker rejects old
  protected configurations and refuses to resume protected content under a
  different or missing binding. Finish outstanding protected work before a
  downgrade. Older Workers cannot read the new encrypted assignment field.
- Preserve pending content when its assignment record is missing. An absent
  record cannot establish that a started attempt stopped. Core terminal
  acknowledgements and explicit stop checks remain available.
- Add opt-in, attempt-bound session start, read-only segmented input and
  ordered batch operations on `RuntimeContext`. Existing workers keep their
  default features and single-call behavior.
- Preserve the original queued result, lease and cancellation channel on a
  negotiated `JOIN_PENDING` response over WebSocket or HTTP. A host can return
  `ErrRuntimeStopUnconfirmed` when remote completion cannot be established.
- Reject incomplete feature combinations, malformed protected declarations
  and ambiguous duplicate fields in assignment, ready and error payloads.
  Hosts that previously advertised only part of the new feature set must
  declare the complete role or remove those optional features.

## Shared Agent discovery — Unreleased

- Add `Client.ListSharedAgents(ctx)` and the `SharedAgent` and
  `ListSharedAgentsResponse` types for reading the current User Token's
  active grants, run eligibility and optional connection status.
- Add `RuntimeContext.InteractionPolicy` and `RequestInteraction` for
  negotiated questions and approvals on a confirmed assignment. This requires
  a compatible Core with interaction support. Existing workers without the
  feature keep their previous behavior. A decision is bound to one attempt
  and its original arguments.

## Runtime WebSocket recovery after long-poll fallback — Unreleased

- The Runtime WebSocket dial now offers only `http/1.1` in TLS ALPN and no
  longer reuses the HTTP Transport's ALPN list. After a long-poll request,
  net/http adds `h2` to that shared list, so a server that prefers HTTP/2
  (for example Cloudflare) negotiated HTTP/2 and every WebSocket probe failed.
  A Worker that fell back to long-poll then never returned to WebSocket. The
  shared Transport is not modified and long-poll keeps using HTTP/2.
- Failed WebSocket probes are logged as `runtime WebSocket probe retrying`
  through the existing rate-limited retry log, without error message text.
- Consecutive WebSocket probe failures now double the delay up to 5 minutes,
  starting from the policy's `websocket_probe_interval_ms` (kept as is when it
  is already longer) or, when the policy has none, from the retry minimum with
  jitter, never above the 5-minute cap. A
  successful switch resets it. Previously the delay stayed at the interval (or
  at the retry maximum), so an unreachable WebSocket cost one full TCP and TLS
  handshake that often indefinitely. The wait ends early when another path has
  already moved the Worker off long-poll.
- In `auto` transport, a dropped WebSocket (for example close 1006 after an
  edge or network reset) is now redialed once immediately, reporting the
  same-transport `policy_forced` reason that Core accepts for WebSocket to
  WebSocket attachments. Long-poll is attached only when that redial fails, so a
  transient drop no longer moves the Worker onto long-poll. Durable state is
  resumed on whichever transport is attached; explicit `ws` and `pull` modes
  are unchanged. A WebSocket that drops within 30 seconds of activation falls
  back to long-poll without a redial, so a path that accepts and then cuts
  connections cannot cause a reconnect loop. Any redial failure other than a
  policy change falls back to long-poll instead of stopping the Worker.
- A WebSocket redial or long-poll to WebSocket switch now publishes the new
  `ready` before resuming durable state, so an Attempt continued by that resume
  sees the new Runtime attachment. Resume stops retrying once its WebSocket has
  closed. When long-poll is available as a fallback (the `auto` redial, the
  long-poll to WebSocket switch and `auto` policy rediscovery), resume over the
  new WebSocket also stops after 30 seconds of retryable failures, counted from
  the first resume request and including waits, so the Worker falls back instead
  of waiting on it; a policy-change close seen by then is still reported.
  Explicit `ws` mode keeps retrying on the same connection. A connection that closed before activation is not published.
- A `4409` session-conflict WebSocket close is retried like the
  `RUNTIME_SESSION_CONFLICT` reply, so a long-poll to WebSocket switch that
  meets it restores long-poll instead of stopping the Worker.

## Crash-safe Agent registration — Unreleased

- `EnsureAgent` with the default `EnvRegistrationStore` records a pending
  registration before redeeming a pending Agent Token, so a crash or lost
  response after Core committed can be retried with the same token instead of
  failing with 401 or a slug conflict. A record is replayed only when the API
  base, every request field, the mint parameters, the creator credential and the
  endpoint credential (fingerprints only) match exactly; otherwise the previous
  flow runs. Custom stores, the public API and normal-path requests are
  unchanged. Recovery needs a Core that replays redeemed registrations.
- Every directory `MkdirAll` can create along the configured env file path,
  as written, is now durable before a pending registration is redeemed or
  replayed. Previously only directories created by the current start were
  synced, so a start that created them and then failed (a sync error, or
  `MkdirAll` stopping at an existing symlink) left them unsynced for every
  later start, and a power loss could make the record unreachable after Core
  redeemed the token.
- Every record write and every replay syncs the record's directory and then,
  for each component of that directory's path as written, the directory that
  holds the component's entry. Each distinct directory is synced once. `.` is
  skipped and `name/..` still traverses `name`, so `base/a/b/../../link/.env`
  syncs link's target, `base`, `base/a` and `base/a/b`. Symlinks do not end the
  walk, and their targets are not followed beyond the written path. A
  relative path ends at the working directory.
- The record's own directory and the parents of directories a start creates
  are synced strictly. Any other directory on the walk is skipped, so starts
  that worked before do not fail, when it cannot be opened because of a
  permission error (EACCES or EPERM, for example a 0311 directory; its
  durability cannot be confirmed there) or when its open or sync reports a
  read-only file system (EROFS, for example a container's read-only root with
  a writable volume; nothing can have been created there). Other errors still
  fail the start with the same OS error as before; only EINVAL, ENOTSUP and
  EOPNOTSUPP are skipped everywhere, and Windows still skips directory syncs.

## Runtime Worker admission and observability — Unreleased

- A WebSocket that attached with capacity 0 during local spool backpressure is
  reattached through the existing disconnect/reconnect path once local
  admission reopens, because Core reads WebSocket capacity only at attach.
  Previously such a Session received no new work until an unrelated disconnect.
  The reattach needs restored capacity on two consecutive heartbeat checks, runs
  at most once per 30s, never happens while draining or stopping, and is atomic
  with the Drain/Stop admission fence. No
  protocol message, configuration or public API changed.
- A capacity-only WebSocket hello mismatch now reports both capacities instead
  of "attached to another session"; it is not logged during a drain.
- Session attach, WebSocket activation, resume, claim, command-poll and
  heartbeat retries log their cause: the first occurrence, then at most once per
  30s per cause. The text uses only the platform code and status, the WebSocket
  close code (never its reason), a fixed network/TLS/timeout class or the Go
  error type names; error message text is never logged. A Core drain command
  logs once.
- Runtime security-policy and certificate errors include a validated platform
  error code, for example `HTTP 403 (FORBIDDEN)`; a code outside the platform
  shape `^[A-Z][A-Z0-9_]{1,63}$` is shown as `UNRECOGNIZED_CODE`, here and in
  logs. Error types are unchanged.

## Controlled Runtime authentication — Unreleased

- Follow Core credential-scoped mTLS policy at startup and canonical recovery;
  preserve installation identity and reject authentication downgrades.
- Add offline, owner-only credential preparation with configured Node identity,
  exclusive Store lock, empty acknowledged spool and unchanged Worker epoch.
- Send exact operation ID and Hello features for administrator-authorized
  token-to-mTLS conversion or certificate rotation on Core schema 100.

## Runtime certificate renewal — Unreleased

- Keep initial enrollment on the baseline contract and send the same configured
  optional capabilities as Hello when renewing an existing certificate. Core
  still authorizes version/feature changes; renewal preserves the existing key.
- Test the production Worker security setup through signed enrollment, HTTP
  renewal and restart with a changed version/capability set over the same state.

### Runtime certificate deployment compatibility

Deployment order matters for mTLS: deploy the Core certificate-renewal
compatibility fix before switching Node or Plugin Host to the corresponding SDK.
An older Core rejects renewal requests containing approved extensions. Release
notes must pin the minimum compatible Core commit; schema 099 alone does not
identify this fix. Preserve the existing DataDir and private key during upgrade.

A retained local certificate is evidence of a prior enrollment. If Core loses
the associated binding/Node records during a database reset or restore, the SDK
does not silently downgrade the renewal request to a fresh enrollment. Restore
the matching Core identity state or use an explicit administrative recovery plan;
do not clear the DataDir or spool to bypass this mismatch.

## SDK feature synchronization — Unreleased

- Align the three SDKs on Core Run cancellation and private task recommendation
  contracts; keep task recommendation separate from the general client manifest.
- Document optional Attempt-scoped delegated result reads and the negotiated
  `delegated_run_read.v1` capability without changing the base Runtime digest.
- Register and verify existing Go APIs; no Go Runtime implementation or module
  dependency changed in this synchronization.

All notable changes to `openlinker-go` will be documented in this file.

This SDK is currently pre-1.0. Breaking changes may happen before the Core API,
runtime connector, callback, and A2A contracts are declared stable.

## [v0.2.0-rc5] - Unreleased

### Added

- Added trusted Browser execution authority to Runtime assignments, including
  execution profile, interaction policy generation, and an exact canonical
  mutation-origin scope with SHA-256 binding.
- Added Browser policy and contract evidence to typed Run responses and the
  public Core client contract fixture.

### Security

- Runtime Workers now fail closed when Browser authority is incomplete,
  broadened, non-canonical, duplicated, unsorted, or digest-mismatched.
- Browser mutation origins use the same strict HTTPS, IDNA, numeric-port, IPv4,
  and IPv6 canonicalization rules as Core and the Browser protocol. Ambiguous
  legacy IPv4 spellings and IPv4-mapped IPv6 are rejected.

## [v0.2.0-rc2] - Unreleased

### Added

- Added typed `RecommendTask` and `CancelRun` user-client methods so JSON-first
  callers do not need to duplicate Core REST transport logic.
- Added `RuntimeWorkerConfig.RequireTokenOnly`,
  `ErrRuntimeSecurityPolicyUnsupported`, and the native-runner option for hosts
  that deliberately omit mTLS and must fail closed when discovery requires it.

## [v0.2.0-rc1]

This release candidate is the breaking preview for the `v0.2.0` Runtime API
layering. Pin the exact RC tag during validation; do not depend on `main`,
`latest`, a committed local `replace`, or a vendored SDK copy.

### Added
- Added the high-level `WithAgent`, `WithFunc`, and `Native` facades over the
  canonical reliable `RuntimeWorker`, including event/progress helpers,
  assignment context, retryable failures, explicit registration, environment
  configuration, and `RunOrRegister`.
- Added creator and pending-token Agent registration clients, `AgentSpec`,
  registration policies, and a durable `.env` registration store.
- Added `RuntimeWorker`, the SDK-owned reliable worker for Runtime discovery,
  mTLS, WebSocket and HTTP pull recovery, Session lifecycle, assignment
  confirmation, lease renewal, resume, cancellation, drain, and encrypted
  durable Event/Result delivery.
- Added a strict Runtime WebSocket client that reuses the configured mTLS
  transport and Agent Token, performs `runtime.hello` / `runtime.ready`, uses a
  single writer, enforces the 4 MiB envelope limit, correlates business ACKs by
  `reply_to_message_id`, supports multi-message resume, and exposes typed
  assignment, cancellation, drain, and lease-revocation pushes.
- Added an authenticated WebSocket reachability probe for durable workers that
  use HTTP long-poll as a restricted-network fallback.
- Added a shared `example` module with focused Client, registration, Runtime,
  A2A, and webhook demos, including one example for each Runtime API layer.

### Changed

- Token-only Runtime Workers now derive a deterministic, token-scoped Node ID
  when `OPENLINKER_NODE_ID` is omitted. Explicit mTLS deployments still require
  their provisioned Node identity.
- Runtime authentication fatality is now conservative and forward-compatible:
  only enumerated permanent HTTP error and WebSocket close shapes terminate a
  Worker; unknown auth-like failures remain recoverable for DB-backed
  revalidation.
- Reconciled the high-level API-mode work with the remote reliable worker. The
  encrypted `RuntimeStore`, transport generation fencing, assignment journal,
  spool, resume, cancel, and drain implementations remain the single canonical
  state machine; the high-level APIs are facades rather than a second worker.
- Breaking: standardized every Runtime HTTP and WebSocket endpoint under
  `/api/v1/agent-runtime/*`; Runtime URLs no longer carry a protocol generation.
  The wire handshake keeps protocol version 2 and the
  `openlinker.runtime.v2` contract ID. Public Go types and methods now use
  generation-free `Runtime*` names. Pull requests after Session creation now
  carry the exact attachment generation so a replaced transport cannot mutate
  Runtime state; `call-agent` remains assignment-capability-bound. The contract
  digest is `3f84df167bbe211efdc6362ad5ec876aeedf881cbfb9677606982af63c7423e9`.
- Made Core run creation idempotent by sending `Idempotency-Key` from
  `RunAgent` and `StartAgentRun`. The SDK generates a safe random key when the
  caller does not provide one and exposes Core replay results through
  `RunResponse.Replayed`.
- Aligned `ListRunEvents` with Core's retained event-page contract. Responses
  now expose `Items` and typed retention metadata; the legacy `Events` field
  has been removed.
- Changed the recommended Agent entry point to `WithAgent(...).Run()` and the
  framework entry point to `Native(handler)`. `RuntimeWorker` remains the
  advanced managed lifecycle layer, while `NewRuntime` is reserved for callers
  that deliberately own protocol state.
- Changed the default transport to `TransportAuto`: WebSocket is preferred,
  HTTP long-poll is used only for transport availability, and authentication,
  mTLS, permission, payload, and contract errors never trigger fallback.
- Changed the default durable Runtime data directory to
  `.openlinker/runtime-<agent-id>` when an Agent ID is available. The default
  store is encrypted and persists assignment journal, Event spool, Result
  spool, Worker ID, Runtime Session identity, and resume state.
- Changed Runtime credentials to the standard `OPENLINKER_AGENT_ID` and
  `OPENLINKER_AGENT_TOKEN` names. `OPENLINKER_RUNTIME_STATE_PATH` remains only
  as a facade compatibility input; new code should use
  `OPENLINKER_RUNTIME_DATA_DIR`.
- Changed Agent registration to use Core's transport-neutral
  `connection_mode=runtime`. Legacy `runtime_ws`, `runtime_pull`, and
  `agent_node` registration inputs are normalized to `runtime`; WebSocket/HTTP
  selection remains a separate Runtime transport option.

### Removed

- Breaking: removed the `WithRuntimeToken` compatibility alias. Runtime
  clients now accept Agent credentials only through `WithAgentToken`.
- Breaking: removed the legacy heartbeat, pull claim/result, delegated-call
  API, pull/WebSocket connectors, Blades wrapper, and legacy Runtime examples.
  `Runtime` exposes strict protocol primitives, `RuntimeWorker` owns reliable
  process execution, and the new `Native` facade adapts framework handlers to
  that worker without restoring the legacy state machine.

### Compatibility

- `WithConnector`, `runtime_ws`, `runtime_pull`, and the legacy connector
  constants remain accepted by the high-level facade for the `v0.2.x`
  migration window. New code should use `WithTransportMode` with
  `TransportAuto`, `TransportWebSocket`, or `TransportHTTP`.
- `EnsureAgentRequest` remains as a deprecated registration wrapper for one
  release cycle. New code should use `AgentSpec` plus registration options.
- Runtime v1 routes, types, connectors, and fallback are not restored by this
  compatibility window.

### Migration

- Ordinary Agents: replace connector construction with
  `openlinker.WithAgent(agent).Run(ctx)`.
- Framework Agents: bind the business handler with
  `openlinker.Native(agent.Handle).Run(ctx)` and use `NativeRun` helpers for
  identity, metadata, events, progress, delegation, deadlines, and results.
- Explicit bootstrap: use `RunOrRegister` or `WithRegistration`; merely setting
  a User Token never creates platform resources.
- `openlinker-agent-layout`: let the SDK own Runtime lifecycle, transport,
  resume, and durable Store; retain Harness, trace, approval, artifact, memory,
  and business logic in layout. See
  `docs/openlinker-agent-layout-migration.zh-CN.md`.
- Downstream modules should require `v0.2.0-rc.1`, remove committed vendor
  copies, and remove temporary local `replace` directives after the RC tag is
  available through the normal Go module path.

### Rollback

- Before the RC tag is published, revert the candidate commit and rerun the
  full SDK/example/downstream test matrix.
- After publication, never move or overwrite the RC tag. Publish a newer
  `v0.2.0-rc.N` for fixes and let downstreams pin the previous verified tag if
  rollback is required.
- Preserve Runtime data directories and unacknowledged spool during rollback.
  Do not point an older binary at a newer Store format; use a separate data
  directory for the rolled-back binary.
- Rollback does not re-enable Runtime v1. If a downstream must return to a
  legacy connector, roll back that complete downstream binary and SDK version.

### Documentation

- Split Chinese documentation into dedicated `*.zh-CN.md` files and kept the
  default GitHub-facing documentation English-only.
- Strengthened the README introduction for Go SDK, AI agent registry, agent
  marketplace, A2A/MCP runtime gateway, callbacks, runtime connectors, and gRPC
  discoverability.
- Expanded the README into an English-first open-source entry point with a
  Chinese overview, install instructions, quick start, run examples, callback
  verification, runtime connectors, A2A transports, development, security, and
  contribution guidance.
- Expanded contributing, security, support, and release documents for public Go
  SDK use.
- Documented that process-level adapters belong in `openlinker-agent-node` and
  commercial Cloud APIs are outside this SDK's scope.
- Reworked the first README screen around the minimal Agent facade, documented
  the four API modes and transport orthogonality in English and Chinese, and
  added Chinese layout migration and RC release checklists.

### Repository

- Added open-source governance files, issue templates, pull request template,
  and CI workflow.
- Added Apache-2.0 license, contributing guide, security policy, code of
  conduct, and support guidance.
