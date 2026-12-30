package openlinker

import (
	"context"
	"errors"
	"os"
	"testing"
)

func TestRuntimeNativeMissingOrdinaryCannotRetire(t *testing.T) {
	for _, role := range []string{"ordinary", "child"} {
		for _, state := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted, AssignmentStateFinished} {
			t.Run(role+"/"+string(state), func(t *testing.T) {
				dir := t.TempDir()
				store := openRuntimeStoreForTest(t, dir)
				id := runtimeTestAttemptIdentity(store.Identity())
				if err := store.CreateAssignment(testAssignmentRecord(id)); err != nil {
					t.Fatal(err)
				}
				data := nativeLegacyPayloadTest(t, id, role)
				if err := store.StoreAssignmentPayload(data); err != nil {
					t.Fatal(err)
				}
				for _, at := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
					if _, err := store.AdvanceAssignment(id.AssignmentMessageID, at); err != nil {
						t.Fatal(err)
					}
					if state == at {
						break
					}
				}
				client := newFakeRuntimeClient()
				node := runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
				if state == AssignmentStateFinished {
					if err := node.persistRunResult(&activeRuntimeAttempt{identity: id}, RuntimeResult{Status: "success", Output: RuntimeJSONMap{"payload": true}}); err != nil {
						t.Fatal(err)
					}
				}
				path := store.assignmentPayloadPath(id.AttemptID, id.AssignmentMessageID)
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				store = openRuntimeStoreForTest(t, dir)
				node = runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
				node.Handler = RuntimeHandlerFunc(func(context.Context, RuntimeContext) (RuntimeResult, error) {
					t.Error("missing assignment ran again")
					return RuntimeResult{}, nil
				})
				node.setRuntimeReady(client.readyPayload())
				client.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
					return &RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{{AttemptIdentity: sdkAttemptIdentity(id), Decision: RuntimeResumeContinue, AllowedActions: []RuntimeResumeAction{RuntimeActionContinueExecution}}}}, nil
				}
				if err := node.resumeDurableState(t.Context()); err == nil {
					t.Fatal("resume accepted without assignment")
				}
				if _, err := store.Assignment(id.AssignmentMessageID); err != nil {
					t.Fatal("missing record retired by continuation")
				}
				if state == AssignmentStateStarted || state == AssignmentStateFinished {
					var final RuntimeRunCancelAckPayload
					client.cancelAckFn = func(_ context.Context, r RuntimeRunCancelAckPayload) (*RuntimeRunCancellationState, error) {
						final = r
						return &RuntimeRunCancellationState{CancellationID: r.CancellationID, CancelState: r.CancelState, ErrorCode: r.ErrorCode}, nil
					}
					node.handleCancelCommand(runtimeCancelCommandForTest(id))
					if final.CancelState != RuntimeCancelFailed || final.ErrorCode != runtimeStopUnconfirmedCode {
						t.Error("absence of a handler was reported as a confirmed stop")
					}
					if _, err := store.Assignment(id.AssignmentMessageID); err != nil {
						t.Fatal("unknown stop retired local execution")
					}
				}
			})
		}
	}
}

func TestRuntimeNativeMissingAssignment(t *testing.T) {
	for _, action := range []string{"result", "event", "repair", "stop", "acked", "revoked"} {
		t.Run(action, func(t *testing.T) {
			dir := t.TempDir()
			store := openRuntimeStoreForTest(t, dir)
			id := runtimeTestAttemptIdentity(store.Identity())
			if err := store.CreateAssignment(testAssignmentRecord(id)); err != nil {
				t.Fatal(err)
			}
			payload := nativeLegacyPayloadTest(t, id, "child")
			payload.NativeBinding = nativeTokenTest
			if err := store.StoreAssignmentPayload(payload); err != nil {
				t.Fatal(err)
			}
			for _, s := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
				if _, err := store.AdvanceAssignment(id.AssignmentMessageID, s); err != nil {
					t.Fatal(err)
				}
			}
			client := newFakeRuntimeClient()
			node := runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
			active := &activeRuntimeAttempt{identity: id}
			if action == "event" || action == "repair" {
				if err := node.persistRuntimeEvent(active, "run.progress", RuntimeJSONMap{"private": true}); err != nil {
					t.Fatal(err)
				}
			}
			result := RuntimeResult{Status: "success", Output: RuntimeJSONMap{"private": true}}
			if action == "stop" {
				result = RuntimeResult{Status: "failed", Error: &RuntimeHandlerError{Code: "STOP_UNCONFIRMED", Message: "remote execution stop is unconfirmed"}}
			}
			if err := node.persistRunResult(active, result); err != nil {
				t.Fatal(err)
			}
			path := store.assignmentPayloadPath(id.AttemptID, id.AssignmentMessageID)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			store = openRuntimeStoreForTest(t, dir)
			node = runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
			node.setRuntimeReady(client.readyPayload())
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
					return nil, errors.New("missing local receipt")
				}
				decision := RuntimeResumeUploadSpool
				if action == "acked" {
					decision = RuntimeResumeResultAcked
				}
				if action == "revoked" {
					decision = RuntimeResumeRevoked
				}
				return &RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{{AttemptIdentity: sdkAttemptIdentity(id), Decision: decision, AllowedActions: []RuntimeResumeAction{RuntimeActionUploadEvents, RuntimeActionUploadResult}}}}, nil
			}
			if err := node.resumeDurableState(t.Context()); err != nil {
				t.Fatal(err)
			}
			if action == "repair" {
				entry, err := store.Assignment(id.AssignmentMessageID)
				if err != nil {
					t.Fatal(err)
				}
				if err := node.replayMissingEvents(entry, []RuntimeEventRange{{Start: 1, End: 1}}); !errors.Is(err, ErrRuntimeFeatureUnavailable) {
					t.Errorf("replay allowed without proof: %v", err)
				}
			} else if err := node.flushDurableSpool(); err != nil {
				t.Fatal(err)
			}
			if events != 0 || (action == "stop") != (results == 1) {
				t.Error("unknown assignment was treated as ordinary or lost stop disposition")
			}
			_, err := store.Assignment(id.AssignmentMessageID)
			switch action {
			case "stop", "acked", "revoked":
				if !errors.Is(err, ErrAssignmentNotFound) {
					t.Fatal("terminal receipt blocked")
				}
			default:
				if err != nil {
					t.Fatal("held assignment disappeared")
				}
			}
		})
	}
}
