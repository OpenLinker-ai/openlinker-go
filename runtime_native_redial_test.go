package openlinker

import (
	"context"
	"testing"
)

func TestRuntimeWebSocketRedialCancelsProtectedWorkWithoutMatchingIsolation(t *testing.T) {
	roles := nativeRolesTest("child")
	for name, sample := range map[string]struct {
		features []string
		lost     bool
	}{
		"same":    {features: []string{nativeMarkerTest, nativeTokenTest}},
		"changed": {features: []string{nativeMarkerTest, nativeSecondTest}, lost: true},
		"missing": {lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newRedialTestHarness(t)
			harness.node.runtimeDialer = &fakeRuntimeTransportDialer{connections: []RuntimeDuplexClient{harness.secondWS}}
			store := openRuntimeStoreForTest(t, t.TempDir())
			harness.node.store = store
			harness.second.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
				return nativeReadyTest(harness.second, append(nativeRolesTest("child"), sample.features...)), nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			active := &activeRuntimeAttempt{ctx: ctx, cancel: cancel, protection: &runtimeProtection{role: "child", nativeBinding: nativeTokenTest, features: roles}}
			harness.node.active = map[string]*activeRuntimeAttempt{testAttemptID: active}
			reason := harness.node.runtimeFallbackReason(runtimeFallbackSameTransportReconnect)
			if _, _, err := harness.node.dialAndResumeWebSocket(t.Context(), reason, true); err != nil {
				t.Fatal(err)
			}
			if active.lostProtection.Load() != sample.lost || (ctx.Err() != nil) != sample.lost {
				t.Fatalf("lost=%t canceled=%t want=%t", active.lostProtection.Load(), ctx.Err() != nil, sample.lost)
			}
		})
	}
}
