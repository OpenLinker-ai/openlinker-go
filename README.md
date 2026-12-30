# openlinker-go

`openlinker-go` is the Go SDK for building and calling OpenLinker Agents. Most
Agent projects should start with the minimal facade below and let the SDK own
Runtime configuration and discovered transport security, durable state, lease, cancel, resume, reconnect,
transport switching, and graceful shutdown.

Chinese documentation: [README.zh-CN.md](./README.zh-CN.md)

## Minimal Agent Quick Start

```bash
go get github.com/OpenLinker-ai/openlinker-go@v0.2.0-rc.1
```

```go
package main

import (
	"context"
	"log"

	openlinker "github.com/OpenLinker-ai/openlinker-go"
)

type MyAgent struct{}

func (MyAgent) Run(ctx context.Context, input string) (string, error) {
	return "processed: " + input, nil
}

func main() {
	if err := openlinker.WithAgent(MyAgent{}).Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

The function form is `openlinker.WithFunc(fn).Run(ctx)`. See the runnable
[minimal Agent demo](./example/runtime/agent-generic), then use the
[example index](./example/README.md) to find one focused example per concept.

## Choose the API Mode

1. **Minimal Agent** — `WithAgent` / `WithFunc`; recommended for ordinary Go Agents.
2. **Explicit registration and run** — attach `RunOrRegister` or `WithRegistration`; registration never happens merely because a User Token exists.
3. **Native Runtime** — `Native(handler)` for metadata, events, progress, delegation, deadlines, and custom results; the SDK still owns the worker lifecycle.
4. **Managed Worker / protocol** — `NewRuntimeWorker` for advanced embedding; `NewRuntime` only for infrastructure that intentionally owns journal, lease, spool, resume, cancel, reconnect, and transport switching.

Recommended examples: [registration](./example/runtime/agent-register),
[Native events](./example/runtime/native-events),
[Managed RuntimeWorker](./example/runtime/worker-managed), and
[low-level protocol](./example/runtime/protocol-http).

## Transport Is Independent

API mode and network transport are separate choices. Minimal Agent, explicit
registration, and Native Runtime all support:

- `TransportAuto` (default): prefer WebSocket, use HTTP long-poll only for transport availability, and safely probe WebSocket recovery.
- `TransportWebSocket`: strict WebSocket only.
- `TransportHTTP`: strict HTTP long-poll only.

Authentication, transport-security, permission, payload, and contract errors never trigger
fallback. Start with [the Runtime examples](./example/runtime/README.md) and use
the low-level protocol examples only when your application intentionally owns
the Runtime lifecycle.

## Status

This SDK is pre-1.0. The package tracks the Core API and runtime contracts while
they are still stabilizing. Pin versions or commits and review `CHANGELOG.md`
before upgrading.

The SDK wraps the public Core contract in self-hosted and Hosted deployments.
Hosted authentication, service listings, orders, wallets, billing, and
marketplace-operation APIs are intentionally outside this package.

## Install

```bash
go get github.com/OpenLinker-ai/openlinker-go@v0.x.y
```

Replace `v0.x.y` with a release you have pinned.

For local development inside the parent OpenLinker workspace, use this package
directory directly.

## Open-source Architecture

The Go SDK keeps caller and Runtime credentials separate. `NewClient` wraps
User Token platform calls. `NewRuntimeWorker` discovers the Runtime origin and
its token-only or mTLS policy, then owns delivery, recovery, and durable state. Process-level
HTTP, command, Codex, and A2A adapters belong in `openlinker-agent-node`.
The `mcp_server` value describes how Core reaches an Agent; this SDK does not
currently expose a separate MCP protocol client.

```mermaid
flowchart LR
  Service["Go service / CLI / backend"] --> ClientSDK["openlinker-go Client"]
  ClientSDK -->|"REST client with OPENLINKER_USER_TOKEN"| Core["openlinker-core<br/>registry / runs / events"]
  ClientSDK -->|"A2A JSON-RPC / HTTP+JSON / gRPC"| Core
  AppHandler["Go RuntimeHandler"] --> RuntimeSDK["openlinker-go RuntimeWorker"]
  AgentNode["openlinker-agent-node<br/>optional Adapter shell"] --> RuntimeSDK
  RuntimeSDK -->|"Agent Token + discovered TLS policy / WebSocket or HTTP long-poll"| Core

  HostedBridge["Hosted execution bridge<br/>outside this SDK"] -.->|"protected Core execution APIs"| Core

  Core -->|"direct_http"| HTTPAgent["Public HTTPS Agent"]
  Core -->|"mcp_server"| MCPAgent["Remote MCP / JSON-RPC server"]
  Core -->|"Runtime assignments and cancellation"| RuntimeSDK
```

## Client Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	openlinker "github.com/OpenLinker-ai/openlinker-go"
)

func main() {
	client, err := openlinker.NewClient(
		"https://core.example.com",
		openlinker.WithUserToken("ol_user_xxx"),
	)
	if err != nil {
		log.Fatal(err)
	}

	agents, err := client.ListAgents(context.Background(), openlinker.ListAgentsParams{
		Query:        "data",
		CallableOnly: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(agents.Total)
}
```

## Agents shared with you

With a Core instance that supports sharing, call `ListSharedAgents` with a User
Token that has `agents:read`. Core returns only active grants whose ID and
version match the token's snapshot at issuance. A later grant needs a new token.

```go
shared, err := client.ListSharedAgents(context.Background())
if err != nil {
	log.Fatal(err)
}
for _, agent := range shared.Items {
	fmt.Println(agent.ID, agent.Role, agent.CanRun)
}
```

`GET /api/v1/collaboration/shared-agents` returns a non-paginated
`ListSharedAgentsResponse`. Each `SharedAgent` includes the Agent's ID, slug,
name, description, connection mode, role (`caller` or `manager`), grant ID and
version. `ConnectionStatus` is empty when omitted. For a private Runtime Agent,
`missing_feature` means it is online but lacks `collab_callers.v1`. Core reports
`CanRun` separately. Running a private Agent through a grant requires both `agents:run`
and `shared-agents:run`.

## Questions and approvals during a Run

A handler on a compatible Core can inspect `RuntimeContext.InteractionPolicy()`
after assignment confirmation. Only request a question or approval allowed by
that policy. Use `RequestInteraction(ctx, request)` with a context deadline.
The Worker negotiates the feature and checks the active attempt, lease, and
argument binding before returning a decision. Missing support, cancellation,
timeouts, or a lost attempt do not authorize a tool call. A question's answer
does not grant approval. Never infer permission from fields in the Run input.

## Isolated sessions and approved batches

These capabilities are off by default. A managed host selects them in
`RuntimeWorkerConfig.OptionalFeatures`. Core must return the matching features
and supply a trusted declaration for the current Run, attempt and fence. The
Worker rejects an unsupported protected assignment before confirmation and
cancels its handler if a required feature disappears. Ordinary assignments and
the existing single delegated call keep their original behavior.

| Host role | Features to select |
| --- | --- |
| Isolated text session | `RuntimeFreshSessionFeature` and the native isolation pair |
| Isolated text and files | Text session plus `RuntimeReadOnlyInputFeature` |
| Batch parent | `RuntimeDelegatedRunReadFeature`, `RuntimeDelegationBatchFeature`, `RuntimeDelegationJoinPendingFeature` |
| Read-only child | Batch features plus `RuntimeDelegationReadOnlyFeature` and the native isolation pair |
| Both parent and child | Read-only child features plus `RuntimeDelegationParentFeature` |

Only advertise isolated sessions or read-only children after the host has verified
that its isolated execution preserves the Agent's native instructions. If it
cannot establish this, leave those roles disabled. Include exactly one
`RuntimeNativeIsolationFeature` and one `RuntimeNativeBindingPrefix + digest`
for the entire Worker. Use a nonzero SHA-256 digest in lowercase hexadecimal
from that verified configuration. Keep instructions, credentials and run data
out of the feature list. The SDK checks the declaration and its match with Core.
The host owns the native verification.

`RuntimeNativeIsolationBinding(features)` returns the complete binding token
and `true` for an unambiguous pair. Missing, malformed, repeated or conflicting
declarations return an empty string and `false`. This helper checks only the
pair. Core still authorizes each assignment.

When upgrading, finish active protected attempts before switching Workers.
The encrypted assignment record pins the negotiated token for the attempt.
A missing or changed binding prevents resuming protected execution and sending
its stored content. Retain the store for terminal acknowledgements and stop
checks. A Worker with protected records requires a version that reads the
optional `native_binding` field.

Use `RuntimeContext.FreshSession()` for the authorized turn, audience, history and
ordered inputs. Keep root and isolation references out of prompts. Create a
private session and call `ConfirmSessionStart(ctx, sessionSHA256, channel)`
before inference. A text turn carries only `Input.message`. For materials,
call `ReceiveReadOnlyInputs(ctx, receive)`. Its callback receives the attempt
context, descriptor, byte offset and chunk. Save the chunk and its receipt
durably before returning nil. The Worker verifies segment and file digests,
acknowledges each durable range and checks final access. Consume the body at
index zero and the files in order only after the entire call succeeds. Stop
on any error. A lost read response cannot be replayed automatically.

Route `IsDelegatedBatchChild()` assignments to an isolated read-only handler.
Expose batch operations only when `CanDelegateBatch()` is true. Submit the
approved ordered plan with `DelegateBatch` and keep the same request key and
body when resuming. `GetDelegatedBatch` and `WaitDelegatedBatch` return the full
snapshot and events after a cursor. Pass zero initially and use `NextSeq` on
the next read. Waiting is bounded by 30 seconds and the live attempt.
A positive wait can advance an approved slot. After Core admits the slot or
reports a new reservation, the same live parent reuses the original request
and fetches the authorized snapshot again from the caller's cursor. The
Worker keeps the ordered input in memory only while that attempt may still
need it. A read or a zero-duration wait never dispatches work. The
Worker retains an early result on `JOIN_PENDING`, keeps its lease and rechecks
the original result until Core resolves it. Never start a replacement Worker
over the same store.

If an execution request was sent and the host cannot verify that the remote
execution ended, return `ErrRuntimeStopUnconfirmed` from the handler. The
Worker reports `STOP_UNCONFIRMED` and withholds a stopped acknowledgement.
Core owns authorization, accounting and the final outcome.

## Running Agents

Start a run and read the result:

```go
runIntentID := "replace-with-an-application-generated-intent-id"
result, err := client.RunAgent(context.Background(), openlinker.RunAgentRequest{
	AgentID:        agents.Items[0].ID,
	Input:          openlinker.JSON{"query": "Summarize this dataset"},
	IdempotencyKey: runIntentID, // Reuse for retries of this same run intent.
})
if err != nil {
	log.Fatal(err)
}
fmt.Println(result.Status)
```

`RunAgent` and `StartAgentRun` always send `Idempotency-Key`. If the field is
empty, the SDK generates a cryptographically random key for that method call.
Set `IdempotencyKey` when a retry may happen in a later invocation or process,
and reuse it only for the same run intent. `result.Replayed` reports whether
Core returned the existing run.

Stream run events:

```go
err = client.StreamRunEvents(context.Background(), result.RunID, openlinker.StreamRunEventsOptions{}, func(event openlinker.StreamRunEvent) error {
	fmt.Println(event.Event, string(event.Data))
	return nil
})
```

For retained event history, `ListRunEvents` returns `Items` plus `Meta`. The
metadata reports the requested and effective cursors, retention gaps, nullable
available-sequence bounds, terminal state, and whether the returned page
completes the stream.

## Callbacks

Platform-hosted callbacks reuse the Core run event stream and do not require a
public callback URL:

```go
result, err := client.RunAgentWithCallbacks(context.Background(), openlinker.RunAgentRequest{
	AgentID: agents.Items[0].ID,
	Input:   openlinker.JSON{"query": "Summarize this dataset"},
}, openlinker.PlatformCallbackOptions{
	EventTypes: []string{"run.message.delta"},
	OnEvent: func(event openlinker.StreamRunEvent) error {
		fmt.Println(event.Event, string(event.Data))
		return nil
	},
})
```

External webhook callbacks are available for server integrations:

```go
callback, err := openlinker.NewWebhookRunCallback(os.Getenv("OPENLINKER_CALLBACK_URL"), openlinker.WebhookRunCallbackOptions{
	Secret:     os.Getenv("OPENLINKER_CALLBACK_SECRET"),
	EventTypes: []string{"run.completed", "run.failed"},
})
```

Verify raw webhook bodies before decoding them:

```go
body, ok, err := openlinker.VerifyTaskCallbackRequest(r, os.Getenv("OPENLINKER_CALLBACK_SECRET"), 1<<20)
if err != nil || !ok {
	http.Error(w, "invalid callback", http.StatusUnauthorized)
	return
}
_ = body
```

## OpenLinker Runtime

Before the first deployment, follow the
[end-to-end RuntimeWorker runbook](./runtime-worker-end-to-end.md) to prepare the
Agent identity, Runtime Node, discovered security policy, and durable storage, then verify a real Run, cancellation and
process restart. Runtime Ready proves connectivity only; it does not prove end-to-end callability.

Most Go Agents should start with the minimal facade. It loads the standard
environment, opens the encrypted Runtime store, and runs the canonical worker:

```go
type MyAgent struct{}

func (MyAgent) Run(ctx context.Context, input string) (string, error) {
	return "processed: " + input, nil
}

if err := openlinker.WithAgent(MyAgent{}).Run(context.Background()); err != nil {
	log.Fatal(err)
}
```

Registration is explicit through `RunOrRegister` or `WithRegistration`; merely
setting a User Token never creates platform resources. Frameworks that need
assignment identity, metadata, custom events, progress, deadlines, or delegated
calls use `Native(handler)`. Infrastructure code can construct `RuntimeWorker`
directly or use the lower-level `NewRuntime` protocol client.

`RuntimeWorker` owns discovery, token-only or mTLS security, Session lifecycle, WebSocket-to-pull
recovery, assignment confirmation, lease renewal, resume, cancellation, drain,
and the encrypted assignment/Event/Result store. A handler runs only after Core
confirms the assignment.

```go
worker, err := openlinker.NewRuntimeWorker(openlinker.RuntimeWorkerConfig{
	PlatformURL: "https://openlinker.example",
	AgentID:     os.Getenv("OPENLINKER_AGENT_ID"),
	AgentToken:  os.Getenv("OPENLINKER_AGENT_TOKEN"),
	Transport:   openlinker.RuntimeTransportAuto,
	DataDir:     "/var/lib/my-agent/runtime",
	Handler: openlinker.RuntimeHandlerFunc(func(ctx context.Context, run openlinker.RuntimeContext) (openlinker.RuntimeResult, error) {
		if err := run.Emit("run.message.delta", map[string]any{"text": "working"}); err != nil {
			return openlinker.RuntimeResult{}, err
		}
		return openlinker.RuntimeResult{Output: map[string]any{"answer": 42}}, nil
	}),
})
if err != nil {
	log.Fatal(err)
}
if err := worker.Start(context.Background()); err != nil {
	log.Fatal(err)
}
```

Production workers should use the default `FileRuntimeStore` through `DataDir`,
or inject another durable `RuntimeStore`. An in-memory store is suitable only
for explicit tests. `NodeVersion` defaults to `openlinker-go/runtime-worker` and
the SDK uses platform discovery as the authority for Runtime security. A
token-only Runtime derives a stable token-scoped Node ID when `NodeID` is
omitted, and requires no certificate files. An explicit `NodeID` remains
available for an existing installation identity. When discovery requires mTLS,
the SDK generates the Node ID/private key
in `DataDir`, enrolls it with the Agent Token, and renews the 24-hour
certificate automatically. Explicit `RuntimeMTLSConfig` files remain available
only for external-PKI compatibility. `NodeVersion` can be set when the host
binary has its own enrolled version.

Hosts that intentionally do not ship mTLS support can set `RequireTokenOnly`.
If discovery later requires mTLS, `Start` and policy recovery return an error
matching `ErrRuntimeSecurityPolicyUnsupported`; they never downgrade, bypass
discovery, or partially start a session.

The canonical WebSocket endpoint is `/api/v1/agent-runtime/ws`; HTTP methods
use the `/api/v1/agent-runtime/` prefix. Protocol negotiation remains in the
handshake contract, not in public API names or URLs.

`NewRuntime` exposes the strict HTTP and WebSocket protocol client beneath the
worker. Applications that need those primitives can build on:

- `DialRuntimeWebSocket`, typed assignment/command channels, correlated ACKs,
  lease renewal, Event/Result submission, resume, and cancellation ACK
- HTTP `CreateRuntimeSession`, heartbeat, close, long-poll claim, explicit
  assignment ACK/reject, command poll, and lease renewal
- durable Event and Result submission with caller-supplied stable IDs
- resume and explicit-session cancellation command polling/acknowledgement
- assignment-scoped delegated calls with exact-body invocation proofs

`openlinker-agent-node` is an optional Adapter shell. It injects an HTTP,
command, Codex, or A2A handler into this SDK worker; it does not own a second
Runtime state machine.

API layering, registration, Native handlers, managed workers, and protocol
entry points are summarized in [the Runtime examples](./example/runtime/README.md).
The [end-to-end runbook](./runtime-worker-end-to-end.md) covers deployment and
operations.

## A2A Transports

The SDK supports OpenLinker-hosted A2A over JSON-RPC, HTTP+JSON/SSE, and gRPC.
Use JSON-RPC or HTTP+JSON for broad HTTP compatibility. Use gRPC when the Agent
Card advertises a `GRPC` interface and the caller can reach an HTTP/2 gRPC
endpoint.

```go
a2a, err := openlinker.NewA2AGRPCClient(
	"https://grpc.core.example.com",
	"research-agent",
	openlinker.WithA2AGRPCToken("ol_user_xxx"),
)
if err != nil {
	log.Fatal(err)
}
defer a2a.Close()
```

gRPC is an A2A transport binding. It does not replace OpenLinker Runtime.


## Core Surface

Application-side calls:

- `ListAgents`
- `ListSharedAgents`
- `GetAgent`
- `GetAgentCard`
- `RunAgent`
- `RunAgentWithCallbacks`
- `StartAgentRun`
- `StartAgentRunWithCallbacks`
- `RecommendTask`
- `GetRun`
- `CancelRun`
- `ListRunEvents`
- `ListRunArtifacts`
- `ListRunMessages`
- `StreamRunEvents`

A2A helpers:

- JSON-RPC / HTTP+JSON: `A2AClient`
- gRPC: `A2AGRPCClient`

## Optional delegated result reads

Set `RuntimeWorkerConfig.OptionalFeatures` to
`[]string{RuntimeDelegatedRunReadFeature}` to request delegated result reads.
Within a confirmed Handler, check `run.CanReadDelegatedRuns()` before calling
`run.ReadDelegatedRun(ctx, childRunID)`. The result contains status, dispatch state,
output and error fields. Core verifies the current Attempt capability and direct
child ownership. Legacy assignments return `ErrRuntimeDelegationUnsupported`;
reads stop when the Attempt is canceled or already finished. The base Runtime
contract digest and required features remain unchanged.

`Client.CancelRun` requests Core cancellation; inspect `CancelState` and the later
Run status before treating it as terminal. `Client.RecommendTask` creates a private
Core task with `tasks:create`. Their existing implementations are now recorded in
the client and narrow `contracts/core-tasks.v1.json` manifests; optional Runtime
reads are recorded in `contracts/core-runtime-delegation.json`.

## Development

```bash
gofmt -w .
go test ./...
```

## Security

Keep user tokens, agent tokens, callback secrets, and push credentials out of
logs and public issue reports. Use `OPENLINKER_USER_TOKEN` with `NewClient` and
`OPENLINKER_AGENT_TOKEN` with `NewRuntimeWorker`. Protect the Runtime client key
and its encrypted spool key separately. Verify webhook signatures before trusting
callback bodies. Report vulnerabilities through [SECURITY.md](./SECURITY.md).

## Contributing

Read [CONTRIBUTING.md](./CONTRIBUTING.md) before opening a pull request.

## Support and Releases

- Help and issue guidance: [SUPPORT.md](./SUPPORT.md)
- Release checklist: [RELEASE.md](./RELEASE.md)
- Notable changes: [CHANGELOG.md](./CHANGELOG.md)
- Conduct expectations: [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md)

## License

Apache-2.0. See [LICENSE](./LICENSE).

### Controlled authentication migration

Core schema 100 can authorize an existing token-only identity to use mTLS.
`RuntimeWorker` follows the authenticated, credential-scoped security policy,
keeps its existing Node/Agent/Worker identity and refuses authentication downgrade
or credential-bearing redirects. The server remains the authorization authority.
`PrepareRuntimeCredential` is an offline, owner-only preparation API for a stopped
installation with an acknowledged empty spool. It takes explicit DataDir,
NodeID, AgentID and WorkerID, plus the independently read ConfiguredNodeID (or
AgentToken for the token-derived default). A mismatch is rejected before writing
a key. Preparation preserves the Worker epoch and emits only a public
CSR and key fingerprint. Never expose the stored private key to a model process.
An admin operation is still required; preparation alone does not switch modes.
