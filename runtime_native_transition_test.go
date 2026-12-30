package openlinker

import (
	"context"
	"errors"
	"testing"
	"time"
)

type nativeRotatingClient struct {
	RuntimeClient
	rotate func()
}

func (client nativeRotatingClient) FinalizeRuntimeResult(ctx context.Context, r RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
	client.rotate()
	return client.RuntimeClient.FinalizeRuntimeResult(ctx, r)
}

func TestRuntimeNativeAcknowledgeRetry(t *testing.T) {
	store := openRuntimeStoreForTest(t, t.TempDir())
	client := newFakeRuntimeClient()
	node := newRuntimeWorkerForTest("", client, nil)
	node.store = store
	node.runtimeCtx = t.Context()
	node.reservations = make(map[string]struct{})
	node.OptionalFeatures = append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest)
	node.setRuntimeReady(nativeReadyTest(client, node.OptionalFeatures))
	offer := assignedRunForHello(node.runtimeHello())
	nativeOfferTest(offer, "child")
	node.beginAssignment(offer.AttemptIdentity.AttemptID)
	defer node.endAssignment(offer.AttemptIdentity.AttemptID)
	tries := 0
	client.ackFn = func(context.Context, RuntimeAssignmentAckPayload) (*RuntimeAssignmentConfirmedPayload, error) {
		tries++
		if tries == 1 {
			node.setRuntimeReady(nativeReadyTest(client, append(nativeRolesTest("child"), nativeMarkerTest, nativeSecondTest)))
			return nil, ErrRuntimeTransportSwitching
		}
		return nil, &Error{Code: "RUNTIME_REQUIRED_FEATURE_MISSING"}
	}
	err := node.handleClaimedAssignment(offer)
	if !errors.Is(err, ErrRuntimeFeatureUnavailable) || tries != 1 {
		t.Fatalf("assignment retried without original proof: %d %v", tries, err)
	}
	records, err := store.Assignments()
	if err != nil || len(records) != 1 || records[0].State != AssignmentStateACKSent {
		t.Fatal("unanswered assignment was discarded or started")
	}
}

func TestRuntimeNativeChangedDuringResultHandoff(t *testing.T) {
	store := openRuntimeStoreForTest(t, t.TempDir())
	client := newFakeRuntimeClient()
	switching := newSwitchingRuntimeClient(client)
	epoch, _, _ := switching.beginTransition(RuntimeTransportSwitchingPull)
	if !switching.activateIfCurrent(epoch, RuntimeTransportPull, client) {
		t.Fatal("cannot attach")
	}
	defer switching.stop()
	node := newRuntimeWorkerForTest("", client, nil)
	node.store = store
	node.spoolAllowed = make(map[string]spoolPermission)
	node.active = make(map[string]*activeRuntimeAttempt)
	node.runtimeCtx = t.Context()
	node.reservations = make(map[string]struct{})
	node.OptionalFeatures = append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest)
	node.setRuntimeReady(nativeReadyTest(client, node.OptionalFeatures))
	offer := assignedRunForHello(node.runtimeHello())
	nativeOfferTest(offer, "child")
	node.beginAssignment(offer.AttemptIdentity.AttemptID)
	defer node.endAssignment(offer.AttemptIdentity.AttemptID)
	client.ackFn = func(context.Context, RuntimeAssignmentAckPayload) (*RuntimeAssignmentConfirmedPayload, error) {
		return nil, &Error{Code: "RUNTIME_REQUIRED_FEATURE_MISSING"}
	}
	if err := node.handleClaimedAssignment(offer); err == nil {
		t.Fatal("missing synthetic ack loss")
	}
	id, err := node.localAttemptIdentity(offer.AttemptIdentity)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []AssignmentState{AssignmentStateConfirmed, AssignmentStateStarted} {
		if _, err := store.AdvanceAssignment(id.AssignmentMessageID, state); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.persistRunResult(&activeRuntimeAttempt{identity: id}, RuntimeResult{Status: "success", Output: RuntimeJSONMap{"secret": true}}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	client.resultFn = func(_ context.Context, r RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
		calls++
		return successfulResultACK(r.ResultID), nil
	}
	rotated := false
	node.runtimeClient = nativeRotatingClient{RuntimeClient: switching, rotate: func() {
		next, _, _ := switching.beginTransition(RuntimeTransportConnectingWS)
		ready := nativeReadyTest(client, append(nativeRolesTest("child"), nativeMarkerTest, nativeSecondTest))
		ready.AttachmentID = runtimeSDKTestUUID(100)
		node.setRuntimeReady(ready)
		rotated = switching.activateIfCurrent(next, RuntimeTransportWebSocket, client)
	}}
	node.allowSpool(id.AttemptID, spoolPermission{events: true, result: true})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	node.runtimeCtx = ctx
	if err := node.flushDurableSpool(); err != nil && !errors.Is(err, ErrRuntimeFeatureUnavailable) {
		t.Fatal(err)
	}
	if !rotated || calls != 0 {
		t.Fatal("new transport acquired stale protected result")
	}
	if _, err := store.PendingResult(id.AttemptID); err != nil {
		t.Fatal("held result was lost")
	}
}
