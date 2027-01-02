package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestRuntimeProtectedUncertainReadCannotReplayBelowWorker(t *testing.T) {
	var attempts []bool
	transport := sdkRoundTripper(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		attempts = append(attempts, r.GetBody != nil)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("{}"))}, nil
	})
	client, err := NewRuntime("https://core.example.test", WithAgentToken("ol_agent_fixture"), WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		t.Fatal(err)
	}
	ready := newFakeRuntimeClient().readyPayload()
	client.attachmentID = ready.AttachmentID
	ctx := context.Background()
	id := AttemptIdentity{AttemptID: testAttemptID, RunID: testRunID}
	attempt := &activeRuntimeAttempt{ctx: ctx, identity: id, leaseExpiresAt: time.Now().Add(time.Minute)}
	runtime := &RuntimeWorker{runtimeClient: client, ready: ready, active: map[string]*activeRuntimeAttempt{id.AttemptID: attempt}}
	call := &runtimeProtectedCall{worker: runtime, attempt: attempt, handler: ctx, protection: &runtimeProtection{}}
	for _, action := range []string{"read", "ack"} {
		if _, err := call.exchange(ctx, "readonly-inputs", map[string]string{"action": action}, action == "ack"); err != nil {
			t.Fatal(err)
		}
	}
	if len(attempts) != 2 || attempts[0] || !attempts[1] {
		t.Fatalf("reconstructible request bodies (read, ack) = %v", attempts)
	}
}

func TestRuntimeProtectedLargeFenceExact(t *testing.T) {
	features := []string{RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature}
	ready := newFakeRuntimeClient().readyPayload()
	ready.Features = append(ready.Features, features...)
	const fence int64 = 1 << 53
	for _, expected := range []int64{fence, fence + 1} {
		a := assignedRunForHello(runtimeTestHello())
		a.AttemptIdentity.FencingToken = expected
		optionalBatchParent(a)
		a.Metadata[runtimeAuthorityMetadataKey].(map[string]any)["delegation_batch"].(map[string]any)["fencing_token"] = fence + 1
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		var offer RuntimeRunAssignedPayload
		if err := decodeRuntimeResponse(bytes.NewReader(raw), &offer); err != nil {
			t.Fatal(err)
		}
		protection, err := runtimeProtectedAssignment(offer, features, ready)
		if (err == nil && protection != nil) != (expected == fence+1) {
			t.Errorf("rounded fencing token accepted or exact fence lost for %d", expected)
		}
	}
}
