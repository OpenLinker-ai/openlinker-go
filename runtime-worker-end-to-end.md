# Run a RuntimeWorker from start to finish

[简体中文](runtime-worker-end-to-end.zh-CN.md)

This guide covers the complete path for a managed `openlinker-go`
`RuntimeWorker`: platform resources, Runtime Node identity, discovered transport security, Agent identity,
durable local state, a real Run, cancellation, restart, and Kubernetes
deployment.

A `Runtime Ready` log proves only that the connection is ready. A deployment
is ready only after all three checks pass:

```text
Connection: Runtime Ready
    ↓
Execution: a real Run succeeds and Core accepts its Events and Result
    ↓
Reliability: cancellation works and a process or Pod restart keeps durable state
```

## Three separate identities

| Identity | Typical value | Used for | Created by |
| --- | --- | --- | --- |
| User | User Token or login JWT | Create Runs, read results, manage Agents | User or administrator |
| Agent | Agent ID and Agent Token | Select the Agent that receives work | Agent registration |
| Runtime Node | Node ID; certificate/key only when policy requires mTLS | Select the machine connecting to Runtime | SDK/Core or operator |

Do not mix them:

- A User Token is not a worker credential.
- Platform discovery decides whether Runtime is token-only or requires mTLS.
- Agent auto-registration and Runtime Node enrollment are separate operations.
- A Node ID is not a Pod ID, host name, or SDK Worker ID.

## Choose the right SDK entry

Most Go Agents should use:

```go
openlinker.WithAgent(agent).Run(ctx)
```

Frameworks that need task metadata, Events, progress, child Agent calls, and
custom Results should use:

```go
openlinker.Native(handler).Run(ctx)
```

Use `NewRuntimeWorker` directly only when infrastructure code must select the
store, capacity, logger, or process lifecycle. All three entries use the same
reliable Runtime worker underneath.

## 1. Check Core

```bash
export OPENLINKER_API_BASE='https://openlinker.example'
curl -fsS "$OPENLINKER_API_BASE/readyz"
```

Confirm that `ready` is true and `mode` is `normal`. Restore Core first if
it reports hard maintenance, a member that is not ready, or HTTP 503. A TLS
listener by itself does not mean Core allows new Runtime Sessions.

## 2. Prepare the Agent

For an existing production Agent, obtain:

```text
OPENLINKER_AGENT_ID=<Agent UUID>
OPENLINKER_AGENT_TOKEN=<active Agent Token>
```

Do not put a User Token in a long-running production Pod.

For a local first run, the high-level API can create or reuse an Agent:

```go
err := openlinker.WithAgent(agent).RunOrRegister(
    ctx,
    openlinker.AgentSpec{
        Slug:       "my-agent",
        Name:       "My Agent",
        Visibility: "private",
    },
)
```

The first registration needs a User Token. Save the returned Agent registration
and remove the User Token from later worker starts. `NewRuntimeWorker` never
creates an Agent implicitly.

## 3. Use the discovered Runtime security policy

Normal workers set `OPENLINKER_API_BASE` and let the SDK fetch
`/.well-known/openlinker.json`. If the manifest declares `mtls_required=false`,
the worker uses the Agent Token plus stable Node and Agent IDs and does not load
certificate files. If it declares `mtls_required=true`, SDK-managed enrollment
generates a private key in `DataDir`, obtains a short-lived certificate, and
renews it automatically.

Explicit certificate files are an external-PKI compatibility mode. A Core
operator can issue them in a trusted administration environment:

A Core operator runs the node-issuance command in a trusted administration
environment:

```bash
/app/api runtime-node issue \
  --ca-cert /secure/runtime-client-ca.crt \
  --ca-key /secure/runtime-client-ca.key \
  --display-name my-runtime-node \
  --node-version openlinker-go/runtime-worker \
  --capacity 1 \
  --valid-for 8760h \
  --cert-out /secure/runtime-node.crt \
  --key-out /secure/runtime-node.key
```

An external-PKI worker needs the complete group:

- the Node ID returned by Core;
- `runtime-node.crt`;
- `runtime-node.key`;
- the Runtime server CA certificate.

Never distribute the Runtime Client CA private key to an Agent machine.

The registered Node version must exactly match the worker's `NodeVersion`.
The default managed worker reports:

```text
openlinker-go/runtime-worker
```

If your code sets `NodeVersion` to another value, issue the Node with that
exact value. The Node capacity must be at least the total capacity of workers
using that Node identity.

Check that the certificate is current, has client-auth usage, and contains the
expected Node ID in its URI SAN.

## 4. Configure the worker

```bash
export OPENLINKER_API_BASE='https://openlinker.example'

export OPENLINKER_NODE_ID='11111111-1111-4111-8111-111111111111'
export OPENLINKER_AGENT_ID='22222222-2222-4222-8222-222222222222'
export OPENLINKER_AGENT_TOKEN='<read from a secret store>'

export OPENLINKER_RUNTIME_TRANSPORT='auto'
export OPENLINKER_RUNTIME_CAPACITY='1'
export OPENLINKER_RUNTIME_DATA_DIR='/var/lib/my-agent/runtime'
```

Do not set `OPENLINKER_RUNTIME_BASE` in normal production configuration. It is
an advanced routing override and platform discovery still remains authoritative
for the security policy. Set
`OPENLINKER_RUNTIME_SERVER_NAME` only when certificate verification needs an
explicit server-name override.

Do not put Tokens in an image, Git, an ordinary ConfigMap, command history, or
logs.

## 5. Prepare durable local state

```bash
install -d -m 700 /var/lib/my-agent/runtime
chmod 600 /run/openlinker/runtime-node.key
```

The default file store keeps:

- stable Worker identity and increasing Session epoch;
- task journal and input;
- encrypted pending Event and Result records;
- resume state and the encryption key.

Use a private persistent volume, not a container layer or `emptyDir`. One data
directory may be opened by only one worker process. Do not delete its identity,
journal, key, or pending records to fix an error. Migrate or replace the
directory only through an operator procedure after confirming no work needs to
resume.

## 6. Implement and run the handler

```go
package main

import (
    "context"
    "errors"
    "log"

    openlinker "github.com/OpenLinker-ai/openlinker-go"
)

func main() {
    config, err := openlinker.LoadRuntimeWorkerConfig()
    if err != nil {
        log.Fatal(err)
    }
    config.Handler = openlinker.RuntimeHandlerFunc(handle)
    config.OnReady = func(ready openlinker.RuntimeReadyPayload) {
        log.Printf("runtime ready: core=%s attachment=%s",
            ready.CoreInstanceID, ready.AttachmentID)
    }

    worker, err := openlinker.NewRuntimeWorker(config)
    if err != nil {
        log.Fatal(err)
    }
    if err := worker.Run(context.Background()); err != nil &&
        !errors.Is(err, context.Canceled) {
        log.Fatal(err)
    }
}

func handle(
    ctx context.Context,
    run openlinker.RuntimeContext,
) (openlinker.RuntimeResult, error) {
    if err := run.Emit("run.message.delta", map[string]any{
        "text": "started",
    }); err != nil {
        return openlinker.RuntimeResult{}, err
    }
    select {
    case <-ctx.Done():
        return openlinker.RuntimeResult{}, ctx.Err()
    default:
    }
    return openlinker.RuntimeResult{
        Status: "success",
        Output: map[string]any{"input": run.Input, "text": "done"},
    }, nil
}
```

The handler starts only after Core confirms the task. Cancellation and deadline
reach the handler through `ctx`. Events are made durable before upload. The
Result remains in durable pending delivery until Core acknowledges it.

A `RuntimeWorker` is single-use. Build a new instance after `Run` returns.

## 7. Verify a real Run

Use a User Token or login session, never the Agent Token, to create a Run:

```bash
export OPENLINKER_USER_TOKEN='<read from a secret store>'
export OPENLINKER_IDEMPOTENCY_KEY="runtime-check-$(date +%s)"

curl -fsS -X POST \
  "$OPENLINKER_API_BASE/api/v1/runs" \
  -H "Authorization: Bearer $OPENLINKER_USER_TOKEN" \
  -H "Idempotency-Key: $OPENLINKER_IDEMPOTENCY_KEY" \
  -H 'Content-Type: application/json' \
  --data "{\"agent_id\":\"$OPENLINKER_AGENT_ID\",\"input\":{\"text\":\"runtime check\"}}"
```

Confirm that:

- the task reaches the handler;
- Events appear in order;
- the Run ends successfully with the expected output;
- the worker receives the Result ACK and clears its pending record.

## 8. Verify cancellation

Start work that stays active long enough to cancel, then call the Run cancel
endpoint with the User Token. Confirm that the handler's context is canceled,
the Run reaches canceled semantics, and the worker can accept a later task.

An external process started by the handler must also receive cancellation and
be reaped by the application.

## 9. Verify restart and resume

Keep the same data directory and test:

1. a normal stop and restart;
2. a process kill while an Event or Result is waiting for ACK;
3. a restart while Core still remembers the previous Session.

The worker must reuse its Worker identity, advance its Session epoch, replay
durable records with the same IDs, and never run a handler twice after it has
crossed the durable started boundary.

## Check optional session and batch handling

Run these checks from the SDK module with the same Go toolchain used to build
the host. They use local HTTP and WebSocket peers and temporary encrypted
stores. Each run requires independent store directories.

```sh
go test -count=1 -v -run '^TestRuntime(Protected|Fresh|DelegationBatch|Join|Optional)' .
GOWORK=off go test -count=1 -v -run '^TestRuntime(Protected|Fresh|DelegationBatch|Join|Optional)' .
```

For host acceptance, repeat the following checks on a compatible test Core
over both WebSocket and HTTP pull. Use synthetic messages and separate host
identities. Record the module versions, transport, attempt identities, request
counts and outcomes. Omit credentials, prompts, history and file contents.

1. Connect with ordinary features only. An ordinary assignment must still
   work. A protected assignment requires every feature for the selected
   [host role](README.md#isolated-sessions-and-approved-batches).
2. Use a new isolated session and a second authorized turn. Confirm the
   private session fingerprint with Core. Check the actual provider request
   for the expected history and absence of information from other roots.
3. Send a text body and a file larger than one MiB. Compare the ordered bytes
   at the host and the provider. Drop a range response and verify that the
   host stops. Drop an acknowledgement and verify that the original range
   receipt can be retried without fetching the bytes again.
4. Approve a two-slot plan and disconnect after Core accepts it. Reconnect
   with the same worker. Verify that the original key and body resolve to one
   batch and a failed slot is still visible. While a wait is outstanding,
   issue a separate read and cancel the parent. Verify the response contains
   no result from the canceled attempt.
5. Submit an early parent result. Keep the original spool until a terminal
   acknowledgement or explicit revocation. Check ongoing lease renewal while
   attached and compare result IDs and event sequences after reconnection.
   A failed stop with code `STOP_UNCONFIRMED` must retain the unresolved work
   in Core until the control plane establishes what happened.

## Kubernetes checklist

- Put public addresses, Node ID, transport, capacity, and file paths in a
  ConfigMap.
- Put the Agent Token and any external-PKI private key in Secrets.
- Use a persistent volume for the Runtime data directory.
- Do not share one data directory between replicas.
- Run as non-root and preserve directory mode `0700` and private file mode
  `0600`.
- Use `fsGroupChangePolicy: OnRootMismatch` when a group is required; avoid
  recursive permission changes that make private files group-readable.
- Mount external-PKI files read-only when that compatibility mode is used.
- On shutdown, stop accepting new work and allow enough time for active work
  and pending delivery to finish.

## Final acceptance

- Core is ready and not in maintenance.
- Agent ID, Agent Token, Node ID, and Node version agree; when mTLS is required, the certificate SAN also agrees.
- Tokens and private keys are absent from images, Git, logs, and ConfigMaps.
- The data directory is private, durable, and locked by one worker.
- Runtime Ready succeeds.
- A real Run succeeds and its output is visible.
- Cancellation reaches the handler and any child process.
- Restart preserves identity and reliable pending delivery.

See [the Runtime examples](example/runtime/README.md) for minimal, Native,
managed, and low-level protocol code.
