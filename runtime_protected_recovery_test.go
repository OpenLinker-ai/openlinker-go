package openlinker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestRuntimeProtectedCurrentHeartbeatNarrowsAndRetirementStaysClosed(t *testing.T) {
	client := newFakeRuntimeClient()
	node := newRuntimeWorkerForTest("", client, nil)
	node.store = openRuntimeStoreForTest(t, t.TempDir())
	ready := client.readyPayload()
	ready.Features = append(ready.Features, RuntimeFreshSessionFeature, nativeMarkerTest, nativeTokenTest)
	node.setRuntimeReady(ready)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	protection := &runtimeProtection{features: []string{RuntimeFreshSessionFeature}, nativeBinding: nativeTokenTest}
	active := &activeRuntimeAttempt{protection: protection, ctx: ctx, cancel: cancel}
	node.active = map[string]*activeRuntimeAttempt{testAttemptID: active}
	client.heartbeatFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		return client.readyPayload(), nil
	}
	if err := node.heartbeatOnce(t.Context()); err != nil || ctx.Err() == nil || !active.lostProtection.Load() || protection.permitted(node.ready) {
		t.Fatal("current heartbeat did not withdraw active permission", err)
	}
	client.heartbeatFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		node.setRuntimeReady(nil)
		return ready, nil
	}
	if err := node.heartbeatOnce(t.Context()); err != nil || node.ready != nil {
		t.Fatal("heartbeat revived a retired attachment", err)
	}
}

func TestRuntimeProtectedCancelDistinguishesDurableMetadata(t *testing.T) {
	for _, key := range []string{"ordinary", "fresh_session", "delegation_batch"} {
		t.Run(key, func(t *testing.T) {
			store := openRuntimeStoreForTest(t, t.TempDir())
			id := persistStartedAssignmentForTest(t, store, "cancel-recovered-raw-result")
			payload := runtimeTestAssignmentPayload(id)
			if key != "ordinary" {
				raw, err := json.Marshal(map[string]any{runtimeAuthorityMetadataKey: map[string]any{key: map[string]any{"role": "child"}}})
				if err != nil {
					t.Fatal(err)
				}
				payload.Metadata = raw
			}
			if err := store.StoreAssignmentPayload(payload); err != nil {
				t.Fatal(err)
			}
			if _, err := store.AppendResult(id, "success", json.RawMessage(`{"answer":42}`)); err != nil {
				t.Fatal(err)
			}
			client := newFakeRuntimeClient()
			var final RuntimeRunCancelAckPayload
			client.cancelAckFn = func(_ context.Context, r RuntimeRunCancelAckPayload) (*RuntimeRunCancellationState, error) {
				final = r
				return &RuntimeRunCancellationState{CancellationID: r.CancellationID, CancelState: r.CancelState, ErrorCode: r.ErrorCode}, nil
			}
			node := runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
			node.handleCancelCommand(runtimeCancelCommandForTest(id))
			_, err := store.Assignment(id.AssignmentMessageID)
			if key == "ordinary" {
				if final.CancelState != RuntimeCancelStopped || !errors.Is(err, ErrAssignmentNotFound) {
					t.Fatalf("ordinary task was not retired after stopped ACK: %s, %v", final.CancelState, err)
				}
			} else if final.CancelState != RuntimeCancelFailed || final.ErrorCode != runtimeStopUnconfirmedCode || err != nil {
				t.Fatalf("missing stop evidence retired a protected assignment: %s, %v", final.CancelState, err)
			}
		})
	}
}
