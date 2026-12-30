package openlinker

import (
	"context"
	"errors"
	"testing"
)

type nativeEventSwitch struct {
	RuntimeClient
	rotate func()
}

func (c nativeEventSwitch) AppendRuntimeEvent(ctx context.Context, request RuntimeRunEventPayload) (*RuntimeRunEventAckPayload, error) {
	c.rotate()
	return c.RuntimeClient.AppendRuntimeEvent(ctx, request)
}

func TestRuntimeNativeResumeDuringSpoolHandoff(t *testing.T) {
	for _, action := range []RuntimeResumeAction{RuntimeActionUploadEvents, RuntimeActionUploadResult} {
		for _, decision := range []string{"same", "narrowed", "revoked", "acked"} {
			if action == RuntimeActionUploadEvents && decision == "acked" {
				continue
			}
			t.Run(string(action)+"/"+decision, func(t *testing.T) {
				store := openRuntimeStoreForTest(t, t.TempDir())
				id := runtimeTestAttemptIdentity(store.Identity())
				if err := store.CreateAssignment(testAssignmentRecord(id)); err != nil {
					t.Fatal(err)
				}
				payload := nativeLegacyPayloadTest(t, id, "child")
				payload.NativeBinding = nativeTokenTest
				if err := store.StoreAssignmentPayload(payload); err != nil {
					t.Fatal(err)
				}
				for _, state := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
					if _, err := store.AdvanceAssignment(id.AssignmentMessageID, state); err != nil {
						t.Fatal(err)
					}
				}
				client := newFakeRuntimeClient()
				node := runtimeWorkerForTerminalCleanupTest(store, client, id.AttemptID)
				node.OptionalFeatures = append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest)
				node.setRuntimeReady(nativeReadyTest(client, node.OptionalFeatures))
				active := &activeRuntimeAttempt{identity: id}
				if action == RuntimeActionUploadEvents {
					if err := node.persistRuntimeEvent(active, "run.progress", RuntimeJSONMap{"private": true}); err != nil {
						t.Fatal(err)
					}
				}
				if err := node.persistRunResult(active, RuntimeResult{Status: "success", Output: RuntimeJSONMap{"private": true}}); err != nil {
					t.Fatal(err)
				}
				transport := newSwitchingRuntimeClient(client)
				start, _, _ := transport.beginTransition(RuntimeTransportSwitchingPull)
				if !transport.activateIfCurrent(start, RuntimeTransportPull, client) {
					t.Fatal("initial attach failed")
				}
				defer transport.stop()
				client.resumeFn = func(_ context.Context, request RuntimeResumePayload) (*RuntimeResumeResponse, error) {
					if len(request.Attempts) != 1 || request.Attempts[0].PendingResultID == "" {
						return nil, errors.New("resume lost pending result")
					}
					response := RuntimeResumeAcceptedPayload{AttemptIdentity: sdkAttemptIdentity(id), Decision: RuntimeResumeUploadSpool, AllowedActions: []RuntimeResumeAction{action}}
					switch decision {
					case "narrowed":
						other := RuntimeActionUploadEvents
						if action == other {
							other = RuntimeActionUploadResult
						}
						response.AllowedActions = []RuntimeResumeAction{other}
					case "revoked":
						response.Decision = RuntimeResumeRevoked
						response.AllowedActions = []RuntimeResumeAction{RuntimeActionStopExecution, RuntimeActionClearSpool}
					case "acked":
						response.Decision = RuntimeResumeResultAcked
						response.AllowedActions = []RuntimeResumeAction{RuntimeActionClearSpool}
					}
					return &RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{response}}, nil
				}
				rotations, calls := 0, 0
				rotate := func() {
					rotations++
					next, _, _ := transport.beginTransition(RuntimeTransportConnectingWS)
					ready := nativeReadyTest(client, node.OptionalFeatures)
					ready.AttachmentID = runtimeSDKTestUUID(67)
					if err := node.resumeRuntimeAttachment(t.Context(), client, ready); err != nil {
						t.Fatal(err)
					}
					if !transport.activateIfCurrent(next, RuntimeTransportWebSocket, client) {
						t.Fatal("reattach failed")
					}
				}
				client.eventFn = func(_ context.Context, r RuntimeRunEventPayload) (*RuntimeRunEventAckPayload, error) {
					calls++
					return &RuntimeRunEventAckPayload{ClientEventID: r.ClientEventID, ClientEventSeq: r.ClientEventSeq, Sequence: 1}, nil
				}
				client.resultFn = func(_ context.Context, r RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
					calls++
					return successfulResultACK(r.ResultID), nil
				}
				if action == RuntimeActionUploadEvents {
					node.runtimeClient = nativeEventSwitch{transport, rotate}
				} else {
					node.runtimeClient = nativeRotatingClient{transport, rotate}
				}
				node.allowSpool(id.AttemptID, spoolPermission{events: action == RuntimeActionUploadEvents, result: action == RuntimeActionUploadResult})
				err := node.flushDurableSpool()
				if rotations != 1 || calls != 0 && decision != "same" || calls != 1 && decision == "same" {
					t.Errorf("handoff forwarded an unauthorized action or lost an authorized one: rotations=%d forwarded=%d", rotations, calls)
				}
				if err != nil {
					t.Fatal(err)
				}
				_, pending := store.PendingResult(id.AttemptID)
				wantPending := decision == "narrowed" || decision == "same" && action == RuntimeActionUploadEvents
				if wantPending != (pending == nil) {
					t.Fatal("incorrect durable disposition after handoff")
				}
			})
		}
	}
}
