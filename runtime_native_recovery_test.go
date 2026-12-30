package openlinker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func nativeReadyTest(c *fakeRuntimeClient, features []string) *RuntimeReadyPayload {
	ready := c.readyPayload()
	ready.Features = append(ready.Features, features...)
	return ready
}

func TestRuntimeNativeRestartAfterLostAck(t *testing.T) {
	for _, next := range []string{"same", "changed", "legacy", "new-server-old-proof"} {
		t.Run(next, func(t *testing.T) {
			dir := t.TempDir()
			offer := append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest)
			c := newFakeRuntimeClient()
			c.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
				return nativeReadyTest(c, offer), nil
			}
			var claimed atomic.Bool
			c.claimFn = func(ctx context.Context, _ int, _ RuntimeClaimRequest) (*RuntimeRunAssignedPayload, error) {
				if claimed.CompareAndSwap(false, true) {
					a := assignedRunForHello(c.helloSnapshot())
					nativeOfferTest(a, "child")
					return a, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			beforeAck := make(chan struct{})
			var once sync.Once
			c.ackFn = func(ctx context.Context, _ RuntimeAssignmentAckPayload) (*RuntimeAssignmentConfirmedPayload, error) {
				once.Do(func() { close(beforeAck) })
				<-ctx.Done()
				return nil, ctx.Err()
			}
			var calls atomic.Int32
			handler := testRuntimeHandlerFunc(func(_ context.Context, _ any, r RuntimeContext) (any, error) {
				calls.Add(1)
				if !r.IsDelegatedBatchChild() {
					t.Error("child resumed with different role")
				}
				return RuntimeJSONMap{"protected": true}, nil
			})
			first := newRuntimeWorkerForTest(dir, c, handler)
			first.OptionalFeatures = offer
			done := startRuntimeWorkerForTest(first)
			waitForTestSignal(t, beforeAck, 3*time.Second, "unanswered ACK")
			stopRuntimeWorkerForTest(t, first, done)
			if calls.Load() != 0 {
				t.Fatal("executed before confirmation")
			}
			if next == "legacy" {
				dir = t.TempDir()
				store := openRuntimeStoreForTest(t, dir)
				id := runtimeTestAttemptIdentity(store.Identity())
				if err := store.CreateAssignment(testAssignmentRecord(id)); err != nil {
					t.Fatal(err)
				}
				payload := nativeLegacyPayloadTest(t, id, "child")
				if err := store.StoreAssignmentPayload(payload); err != nil {
					t.Fatal(err)
				}
				for _, s := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed} {
					if _, err := store.AdvanceAssignment(id.AssignmentMessageID, s); err != nil {
						t.Fatal(err)
					}
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			}
			second := newFakeRuntimeClient()
			negotiated := offer
			if next == "changed" || next == "new-server-old-proof" {
				negotiated = append(nativeRolesTest("child"), nativeMarkerTest, nativeSecondTest)
			}
			second.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
				return nativeReadyTest(second, negotiated), nil
			}
			second.resumeFn = func(_ context.Context, req RuntimeResumePayload) (*RuntimeResumeResponse, error) {
				if len(req.Attempts) != 1 {
					return nil, errors.New("unexpected resume count")
				}
				lease := time.Now().Add(time.Minute).UTC()
				return &RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{{AttemptIdentity: req.Attempts[0].AttemptIdentity, Decision: RuntimeResumeContinue, LeaseExpiresAt: &lease, AllowedActions: []RuntimeResumeAction{RuntimeActionContinueExecution, RuntimeActionUploadEvents, RuntimeActionUploadResult}}}}, nil
			}
			results := make(chan RuntimeRunResultPayload, 1)
			second.resultFn = func(_ context.Context, r RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
				results <- r
				return successfulResultACK(r.ResultID), nil
			}
			worker := newRuntimeWorkerForTest(dir, second, handler)
			worker.OptionalFeatures = negotiated
			if next == "new-server-old-proof" {
				worker.OptionalFeatures = offer
			}
			stopped := startRuntimeWorkerForTest(worker)
			defer stopRuntimeWorkerForTest(t, worker, stopped)
			r := optionalAwait(t, results)
			if next == "same" {
				if calls.Load() != 1 || r.Output["protected"] != true {
					t.Fatal("matching recovery did not execute exactly once")
				}
			} else if calls.Load() != 0 || r.Status != "failed" || r.Output != nil || r.Error == nil || r.Error.ErrorCode != "RUNTIME_REQUIRED_FEATURE_MISSING" {
				t.Fatal("an unproven or changed binding was allowed to restart a protected attempt")
			}
		})
	}
}

func nativeLegacyPayloadTest(t *testing.T, id AttemptIdentity, role string) DurableAssignmentPayload {
	t.Helper()
	payload := runtimeTestAssignmentPayload(id)
	a := &RuntimeRunAssignedPayload{AttemptIdentity: sdkAttemptIdentity(id), Metadata: RuntimeJSONMap{}}
	nativeOfferTest(a, role)
	var err error
	payload.Metadata, err = json.Marshal(a.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	if a.Input != nil {
		payload.Input, err = json.Marshal(a.Input)
		if err != nil {
			t.Fatal(err)
		}
	}
	return payload
}

func TestRuntimeNativeProtectedSpool(t *testing.T) {
	for _, kind := range []string{"root", "files", "child", "parent", "ordinary"} {
		for _, scenario := range []string{"legacy", "changed", "same", "file-feature-lost", "acked", "revoked", "event", "repair", "stopped", "failure-message"} {
			if scenario == "file-feature-lost" && kind != "files" {
				continue
			}
			t.Run(kind+"/"+scenario, func(t *testing.T) {
				dir := t.TempDir()
				store := openRuntimeStoreForTest(t, dir)
				id := runtimeTestAttemptIdentity(store.Identity())
				if err := store.CreateAssignment(testAssignmentRecord(id)); err != nil {
					t.Fatal(err)
				}
				payload := nativeLegacyPayloadTest(t, id, kind)
				protected := kind != "parent" && kind != "ordinary"
				if protected && scenario != "legacy" {
					wire, _ := json.Marshal(payload)
					var data map[string]json.RawMessage
					if err := json.Unmarshal(wire, &data); err != nil {
						t.Fatal(err)
					}
					data["native_binding"], _ = json.Marshal(nativeTokenTest)
					wire, _ = json.Marshal(data)
					if err := json.Unmarshal(wire, &payload); err != nil {
						t.Fatal(err)
					}
				}
				if err := store.StoreAssignmentPayload(payload); err != nil {
					t.Fatal(err)
				}
				for _, state := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
					if _, err := store.AdvanceAssignment(id.AssignmentMessageID, state); err != nil {
						t.Fatal(err)
					}
				}
				node := runtimeWorkerForTerminalCleanupTest(store, newFakeRuntimeClient(), id.AttemptID)
				active := &activeRuntimeAttempt{identity: id}
				event := scenario == "event" || scenario == "repair"
				if event {
					if err := node.persistRuntimeEvent(active, "protected.progress", map[string]any{"private": true}); err != nil {
						t.Fatal(err)
					}
				}
				result := RuntimeResult{Status: "success", Output: RuntimeJSONMap{"private": true}}
				if scenario == "stopped" || scenario == "failure-message" {
					result = RuntimeResult{Status: "failed", Error: &RuntimeHandlerError{Code: runtimeStopUnconfirmedCode, Message: "remote execution stop is unconfirmed"}}
					if scenario == "failure-message" {
						result.Error.Message = "private handler message"
					}
				}
				if err := node.persistRunResult(active, result); err != nil {
					t.Fatal(err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				store = openRuntimeStoreForTest(t, dir)
				client := newFakeRuntimeClient()
				node = runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
				features := []string{}
				if kind != "ordinary" {
					features = nativeRolesTest(kind)
				}
				if protected {
					token := nativeSecondTest
					if scenario == "same" || scenario == "file-feature-lost" {
						token = nativeTokenTest
					}
					features = append(features, nativeMarkerTest, token)
				}
				node.OptionalFeatures = features
				if scenario == "file-feature-lost" {
					features = append(nativeRolesTest("root"), nativeMarkerTest, nativeTokenTest)
				}
				node.setRuntimeReady(nativeReadyTest(client, features))
				var events, results int
				client.eventFn = func(_ context.Context, v RuntimeRunEventPayload) (*RuntimeRunEventAckPayload, error) {
					events++
					return &RuntimeRunEventAckPayload{ClientEventID: v.ClientEventID, ClientEventSeq: v.ClientEventSeq, Sequence: 1}, nil
				}
				client.resultFn = func(_ context.Context, r RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
					results++
					return successfulResultACK(r.ResultID), nil
				}
				client.resumeFn = func(_ context.Context, req RuntimeResumePayload) (*RuntimeResumeResponse, error) {
					if len(req.Attempts) != 1 || req.Attempts[0].PendingResultID == "" {
						return nil, errors.New("incomplete resume")
					}
					action := RuntimeResumeUploadSpool
					if scenario == "acked" {
						action = RuntimeResumeResultAcked
					}
					if scenario == "revoked" {
						action = RuntimeResumeRevoked
					}
					r := RuntimeResumeAcceptedPayload{AttemptIdentity: req.Attempts[0].AttemptIdentity, Decision: action, AllowedActions: []RuntimeResumeAction{RuntimeActionUploadEvents, RuntimeActionUploadResult}}
					return &RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{r}}, nil
				}
				if err := node.resumeDurableState(t.Context()); err != nil {
					t.Fatal(err)
				}
				if scenario == "repair" {
					record, err := store.Assignment(id.AssignmentMessageID)
					if err != nil {
						t.Fatal(err)
					}
					err = node.replayMissingEvents(record, []RuntimeEventRange{{Start: 1, End: 1}})
					if protected {
						if events != 0 || err == nil {
							t.Fatal("missing-event repair bypassed a withdrawn isolation proof")
						}
						return
					}
					if err != nil || events != 1 {
						t.Fatal("ordinary event repair failed")
					}
					return
				}
				if err := node.flushDurableSpool(); err != nil {
					t.Fatal(err)
				}
				_, err := store.Assignment(id.AssignmentMessageID)
				if scenario == "acked" || scenario == "revoked" {
					if !errors.Is(err, ErrAssignmentNotFound) || events != 0 || results != 0 {
						t.Error("terminal disposition not honored")
					}
				} else if protected && scenario != "same" && scenario != "stopped" {
					if err != nil || events != 0 || results != 0 {
						t.Error("protected spool leaked or discarded before authorized disposal")
					}
				} else if !errors.Is(err, ErrAssignmentNotFound) || results != 1 || event != (events == 1) {
					t.Error("permitted spool work was not acknowledged")
				}
			})
		}
	}
}
