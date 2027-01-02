package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func optionalJoinWorker(t *testing.T, mode RuntimeTransportMode) *optionalWorkerSite {
	t.Helper()
	p := newOptionalWorkerSite(t, mode, RuntimeDelegatedRunReadFeature, "delegation_batch.v1", "delegation_join_pending.v1")
	p.configure = optionalBatchParent
	return p
}

func TestRuntimeJoinWorkerCancellationAndRestart(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, action := range []string{"restart", "cancel"} {
			t.Run(string(mode)+"/"+action, func(t *testing.T) {
				p := optionalJoinWorker(t, mode)
				var calls atomic.Int32
				handler := func(context.Context, RuntimeContext) (RuntimeResult, error) {
					calls.Add(1)
					return RuntimeResult{Output: map[string]any{"answer": "retained"}}, nil
				}
				p.result = func(result RuntimeRunResultPayload, n int32) any {
					if n == 1 {
						if action == "cancel" {
							p.cancelPending.Store(true)
						}
						return optionalPending(result, 3500)
					}
					return nil
				}
				stop := p.start(handler)
				first := optionalAwait(t, p.submitted)
				if first.Status != "success" {
					t.Fatal("legitimate negotiated assignment failed before pending state")
				}
				if action == "cancel" {
					optionalAwait(t, p.stopped)
					p.awaitEmpty()
					if p.results.Load() != 1 {
						t.Fatal("cancellation republished an unconfirmed result")
					}
				} else {
					stop()
					p.start(handler)
					second := optionalAwait(t, p.submitted)
					a, _ := json.Marshal(first)
					b, _ := json.Marshal(second)
					if !bytes.Equal(a, b) || p.resumed.Load() != 1 || p.attachment.Load() != 2 {
						t.Fatal("restarted session did not upload exact original spool")
					}
					p.awaitEmpty()
				}
				if calls.Load() != 1 {
					t.Fatal("replayed an already started handler")
				}
			})
		}
	}
}

func TestRuntimeJoinSpoolDoesNotBlockAnotherAttempt(t *testing.T) {
	store, err := OpenFileRuntimeStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	client := newFakeRuntimeClient()
	worker := newRuntimeWorkerForTest(t.TempDir(), client, nil)
	worker.store = store
	worker.runtimeCtx = context.Background()
	worker.OptionalFeatures = []string{RuntimeDelegatedRunReadFeature, "delegation_batch.v1", "delegation_join_pending.v1"}
	worker.ready = client.readyPayload()
	worker.ready.Features = append(worker.ready.Features, worker.OptionalFeatures...)
	worker.spoolAllowed = map[string]spoolPermission{}
	var parentID string
	var parentResultID string
	var ordinaryID string
	for i := 1; i <= 2; i++ {
		offer := assignedRunForHello(worker.runtimeHello())
		offer.AttemptIdentity.RunID = runtimeSDKTestUUID(i * 10)
		offer.AttemptIdentity.AttemptID = runtimeSDKTestUUID(i*10 + 1)
		offer.AttemptIdentity.LeaseID = runtimeSDKTestUUID(i*10 + 2)
		if i == 1 {
			optionalBatchParent(offer)
			parentID = offer.AttemptIdentity.AttemptID
		} else {
			ordinaryID = offer.AttemptIdentity.AttemptID
		}
		local, err := worker.localAttemptIdentity(offer.AttemptIdentity)
		if err != nil {
			t.Fatal(err)
		}
		payload := runtimeTestAssignmentPayload(local)
		payload.Metadata, _ = json.Marshal(offer.Metadata)
		payload.AgentInvocationToken = delegatedTestToken()
		if err = store.CreateAssignment(testAssignmentRecord(local)); err != nil {
			t.Fatal(err)
		}
		if err = store.StoreAssignmentPayload(payload); err != nil {
			t.Fatal(err)
		}
		for _, state := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
			if _, err := store.AdvanceAssignment(local.AssignmentMessageID, state); err != nil {
				t.Fatal(err)
			}
		}
		if err := worker.persistRunResult(&activeRuntimeAttempt{identity: local}, RuntimeResult{Status: "success", Output: map[string]any{"ok": true}}); err != nil {
			t.Fatal(err)
		}
		worker.allowSpool(local.AttemptID, spoolPermission{events: true, result: true})
		if i == 1 {
			result, err := store.PendingResult(parentID)
			if err != nil {
				t.Fatal(err)
			}
			parentResultID = result.ResultID
		}
	}
	var checks int
	deadline := time.Now().UTC().Add(30 * time.Second)
	respond := func(id string, until time.Time) {
		client.resultFn = func(_ context.Context, req RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
			if req.AttemptIdentity.AttemptID != parentID {
				return successfulResultACK(req.ResultID), nil
			}
			checks++
			raw, _ := json.Marshal(map[string]any{"code": "JOIN_PENDING", "message": "join_pending", "retryable": true, "result_id": id, "retry_after_ms": 900, "check_by": until})
			var body RuntimeErrorBody
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Fatal(err)
			}
			return nil, &Error{StatusCode: 409, Code: "JOIN_PENDING", Details: body}
		}
	}
	respond(runtimeSDKTestUUID(91), deadline)
	if err = worker.flushDurableSpool(); !errors.Is(err, ErrRuntimeProtocolMismatch) {
		t.Fatalf("unrelated result was not rejected: %v", err)
	}
	respond(parentResultID, deadline)
	ready := worker.ready
	worker.ready = client.readyPayload()
	if err = worker.flushDurableSpool(); !errors.Is(err, ErrRuntimeProtocolMismatch) {
		t.Fatalf("unnegotiated pending receipt accepted: %v", err)
	}
	worker.ready = ready
	if err = worker.flushDurableSpool(); err != nil {
		t.Fatal(err)
	}
	if _, err = store.PendingResult(ordinaryID); !errors.Is(err, ErrSpoolRecordNotFound) && !errors.Is(err, ErrAssignmentNotFound) {
		t.Fatalf("unrelated result remained blocked: %v", err)
	}
	if _, err = store.PendingResult(parentID); err != nil {
		t.Fatal("pending result was acknowledged")
	}
	worker.allowSpool(parentID, spoolPermission{events: true, result: true})
	if err = worker.flushDurableSpool(); err != nil || checks != 3 {
		t.Fatalf("spurious wakeup or reattachment reset pending delay: %v, %d", err, checks)
	}
	time.Sleep(950 * time.Millisecond)
	respond(parentResultID, deadline.Add(time.Minute))
	if err = worker.flushDurableSpool(); !errors.Is(err, ErrRuntimeProtocolMismatch) {
		t.Fatalf("pending deadline was extended: %v", err)
	}
	if _, err = store.PendingResult(parentID); err != nil {
		t.Fatal("malformed receipt removed pending result")
	}
}
