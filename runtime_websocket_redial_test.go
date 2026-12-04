package openlinker

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const redialTestCoreInstanceID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

type redialTestHarness struct {
	node        *RuntimeWorker
	firstWS     *fakeRuntimeDuplex
	secondWS    *fakeRuntimeDuplex
	second      *fakeRuntimeClient
	dialer      *fakeRuntimeTransportDialer
	pullCreates atomic.Int32
	runDone     chan error
	dataDir     string
}

func newRedialTestHarness(t *testing.T) *redialTestHarness {
	t.Helper()
	harness := &redialTestHarness{runDone: make(chan error, 1)}
	pull := newFakeRuntimeClient()
	pull.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		harness.pullCreates.Add(1)
		return pull.readyPayload(), nil
	}
	pull.resumeFn = func(_ context.Context, request RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		return uploadSpoolDecisions(request), nil
	}
	first := newFakeRuntimeClient()
	first.resumeFn = pull.resumeFn
	harness.firstWS = newFakeRuntimeDuplex(first)
	harness.second = newFakeRuntimeClient()
	harness.second.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		ready := harness.second.readyPayload()
		ready.CoreInstanceID = redialTestCoreInstanceID
		return ready, nil
	}
	harness.secondWS = newFakeRuntimeDuplex(harness.second)
	harness.dialer = &fakeRuntimeTransportDialer{connections: []RuntimeDuplexClient{harness.firstWS, harness.secondWS}}
	harness.dataDir = t.TempDir()
	harness.node = newRuntimeWorkerForTest(harness.dataDir, pull, testRuntimeHandlerFunc(func(context.Context, any, RuntimeContext) (any, error) {
		return RuntimeJSONMap{"unused": true}, nil
	}))
	harness.node.Transport = RuntimeTransportAuto
	harness.node.runtimeDialer = harness.dialer
	harness.node.webSocketRedialMinimumUptime = time.Nanosecond
	return harness
}

func (harness *redialTestHarness) start(t *testing.T) {
	t.Helper()
	go func() { harness.runDone <- harness.node.Start(context.Background()) }()
	waitForRuntimeTransport(t, harness.node, RuntimeTransportWebSocketActive)
}

func (harness *redialTestHarness) addPendingAssignment(t *testing.T) {
	t.Helper()
	store, err := OpenFileRuntimeStore(harness.dataDir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	identity := testAttemptIdentity(store.Identity(), "redial")
	if err = store.CreateAssignment(testAssignmentRecord(identity)); err != nil {
		t.Fatalf("create assignment: %v", err)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
}

func uploadSpoolDecisions(request RuntimeResumePayload) *RuntimeResumeResponse {
	decisions := make([]RuntimeResumeAcceptedPayload, len(request.Attempts))
	for index, attempt := range request.Attempts {
		decisions[index] = RuntimeResumeAcceptedPayload{
			AttemptIdentity: attempt.AttemptIdentity,
			Decision:        RuntimeResumeUploadSpool,
		}
	}
	return &RuntimeResumeResponse{Decisions: decisions}
}

func requireWorkerStillRunning(t *testing.T, runDone <-chan error) {
	t.Helper()
	select {
	case err := <-runDone:
		t.Fatalf("RuntimeWorker exited instead of falling back to long-poll: %v", err)
	default:
	}
}

func TestRuntimeWebSocketRedialFallsBackWhenConnectionClosesDuringResume(t *testing.T) {
	harness := newRedialTestHarness(t)
	var resumeCalls atomic.Int32
	harness.second.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		resumeCalls.Add(1)
		harness.secondWS.disconnect(errors.New("edge reset during resume"))
		return nil, errors.New("runtime WebSocket is closed")
	}
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	requireWorkerStillRunning(t, harness.runDone)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if got := resumeCalls.Load(); got != 1 {
		t.Fatalf("resume calls on the closed WebSocket = %d, want 1", got)
	}
}

func TestRuntimeWebSocketRedialFallsBackWhenResumeKeepsFailing(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.node.webSocketResumeRetryBudget = time.Second
	var resumeCalls atomic.Int32
	harness.second.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		resumeCalls.Add(1)
		return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "resume is unavailable"}
	}
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	requireWorkerStillRunning(t, harness.runDone)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if resumeCalls.Load() < 2 {
		t.Fatalf("resume calls = %d, want retries before the fallback", resumeCalls.Load())
	}
}

func TestRuntimeWebSocketRedialResumeBudgetCoversRetryWaits(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.node.webSocketResumeRetryBudget = 50 * time.Millisecond
	harness.node.RetryMinimum = time.Hour
	harness.node.RetryMaximum = time.Hour
	harness.second.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "resume is unavailable"}
	}
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
}

func TestRuntimeExplicitWebSocketResumeKeepsRetryingOnTheSameConnection(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.node.Transport = RuntimeTransportWebSocket
	harness.node.webSocketResumeRetryBudget = time.Millisecond
	var resumeCalls atomic.Int32
	harness.second.resumeFn = func(_ context.Context, request RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		if resumeCalls.Add(1) < 4 {
			return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "resume is unavailable"}
		}
		return uploadSpoolDecisions(request), nil
	}
	var dials atomic.Int32
	harness.dialer.onDial = func(context.Context) { dials.Add(1) }
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	deadline := time.Now().Add(3 * time.Second)
	for resumeCalls.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := resumeCalls.Load(); got < 4 {
		t.Fatalf("resume calls on the reconnected WebSocket = %d, want at least 4", got)
	}
	waitForRuntimeTransport(t, harness.node, RuntimeTransportWebSocketActive)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if got := dials.Load(); got != 2 {
		t.Fatalf("WebSocket dials = %d, want the explicit ws reconnect to keep resuming on one connection", got)
	}
}

func TestRuntimePolicyRediscoveryResumeBudgetFallsBackToPull(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.node.webSocketResumeRetryBudget = 50 * time.Millisecond
	var resumeCalls atomic.Int32
	harness.second.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		resumeCalls.Add(1)
		return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "resume is unavailable"}
	}
	harness.addPendingAssignment(t)
	node := harness.node
	node.store = openRuntimeStoreForTest(t, harness.dataDir)
	node.transport = newSwitchingRuntimeClient(node.runtimeClient)
	node.transportOrder = []RuntimeTransportMode{RuntimeTransportWebSocket, RuntimeTransportPull}
	node.runtimeCtx = context.Background()
	node.spoolAllowed = make(map[string]spoolPermission)
	harness.dialer.connections = []RuntimeDuplexClient{harness.secondWS}
	done := make(chan error, 1)
	go func() {
		_, err := node.startRuntimeTransport(context.Background(), true)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("policy rediscovery transport: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("policy rediscovery kept retrying resume on the WebSocket instead of falling back to long-poll")
	}
	if kind, _, _ := node.transport.snapshot(); kind != RuntimeTransportPull {
		t.Fatalf("transport after the resume budget = %q, want long-poll", kind)
	}
	if got := resumeCalls.Load(); got < 2 {
		t.Fatalf("resume calls on the rediscovered WebSocket = %d, want retries within the budget", got)
	}
}

func TestRuntimeResumeBudgetExpiryKeepsThePolicyCloseSignal(t *testing.T) {
	node := newRuntimeWorkerForTest(t.TempDir(), newFakeRuntimeClient(), testRuntimeHandlerFunc(func(context.Context, any, RuntimeContext) (any, error) {
		return RuntimeJSONMap{"unused": true}, nil
	}))
	node.RetryMinimum = time.Hour
	node.RetryMaximum = time.Hour
	store := openRuntimeStoreForTest(t, t.TempDir())
	node.store = store
	identity := testAttemptIdentity(store.Identity(), "policy")
	if err := store.CreateAssignment(testAssignmentRecord(identity)); err != nil {
		t.Fatal(err)
	}
	client := newFakeRuntimeClient()
	connection := newFakeRuntimeDuplex(client)
	client.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "private upstream diagnostic"}
	}
	node.jitter = func(value time.Duration) time.Duration {
		connection.disconnect(&websocket.CloseError{Code: websocket.ClosePolicyViolation, Text: runtimePolicyChangedMessage})
		return value
	}
	err := node.resumeDurableStateWithin(context.Background(), connection, true, time.Second)
	if !runtimePolicyRecoverySignal(err) {
		t.Fatalf("resume error after the budget = %v, want the policy change close to stay visible", err)
	}
	if strings.Contains(err.Error(), "private upstream diagnostic") {
		t.Fatalf("resume error after the budget leaked the server diagnostic: %v", err)
	}
}

func TestRuntimeResumeOnAPolicyClosedConnectionReportsOnlyTheClose(t *testing.T) {
	node := newRuntimeWorkerForTest(t.TempDir(), newFakeRuntimeClient(), testRuntimeHandlerFunc(func(context.Context, any, RuntimeContext) (any, error) {
		return RuntimeJSONMap{"unused": true}, nil
	}))
	store := openRuntimeStoreForTest(t, t.TempDir())
	node.store = store
	identity := testAttemptIdentity(store.Identity(), "policy-closed")
	if err := store.CreateAssignment(testAssignmentRecord(identity)); err != nil {
		t.Fatal(err)
	}
	client := newFakeRuntimeClient()
	connection := newFakeRuntimeDuplex(client)
	client.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		connection.disconnect(&websocket.CloseError{Code: websocket.ClosePolicyViolation, Text: runtimePolicyChangedMessage})
		return nil, &Error{StatusCode: 503, Code: "SERVICE_UNAVAILABLE", Message: "private upstream diagnostic"}
	}
	err := node.resumeDurableStateWithin(context.Background(), connection, true, time.Hour)
	if !runtimePolicyRecoverySignal(err) {
		t.Fatalf("resume error on a policy-closed connection = %v, want the policy change close", err)
	}
	if strings.Contains(err.Error(), "private upstream diagnostic") {
		t.Fatalf("resume error on a policy-closed connection leaked the server diagnostic: %v", err)
	}
}

func TestRuntimeWebSocketRedialPublishesReadyBeforeResume(t *testing.T) {
	harness := newRedialTestHarness(t)
	var observed atomic.Value
	harness.second.resumeFn = func(_ context.Context, request RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		harness.node.stateMu.RLock()
		ready := harness.node.ready
		harness.node.stateMu.RUnlock()
		if ready != nil {
			observed.Store(ready.CoreInstanceID)
		}
		return uploadSpoolDecisions(request), nil
	}
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	deadline := time.Now().Add(3 * time.Second)
	for observed.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	waitForRuntimeTransport(t, harness.node, RuntimeTransportWebSocketActive)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if got, _ := observed.Load().(string); got != redialTestCoreInstanceID {
		t.Fatalf("ready CoreInstanceID seen by resume = %q, want the redialed attachment %q", got, redialTestCoreInstanceID)
	}
}

func TestRuntimeWebSocketRedialDoesNotPublishAClosedConnection(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.second.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		ready := harness.second.readyPayload()
		ready.CoreInstanceID = redialTestCoreInstanceID
		harness.secondWS.disconnect(errors.New("closed right after ready"))
		return ready, nil
	}
	var dials atomic.Int32
	harness.dialer.onDial = func(context.Context) { dials.Add(1) }
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	requireWorkerStillRunning(t, harness.runDone)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if harness.pullCreates.Load() < 1 {
		t.Fatal("long-poll was not attached after the redialed WebSocket closed before activation")
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("WebSocket dials = %d, want 2: the closed redial must not be published and redialed again", got)
	}
}

func TestRuntimeWebSocketRedialFallsBackOnSessionConflictClose(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.second.resumeFn = func(context.Context, RuntimeResumePayload) (*RuntimeResumeResponse, error) {
		harness.secondWS.disconnect(&websocket.CloseError{Code: 4409, Text: "RUNTIME_SESSION_CONFLICT"})
		return nil, &websocket.CloseError{Code: 4409, Text: "RUNTIME_SESSION_CONFLICT"}
	}
	harness.addPendingAssignment(t)
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	requireWorkerStillRunning(t, harness.runDone)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
}

func TestRuntimeWebSocketDropSoonAfterActivationFallsBackWithoutRedial(t *testing.T) {
	harness := newRedialTestHarness(t)
	harness.node.webSocketRedialMinimumUptime = time.Hour
	var dials atomic.Int32
	harness.dialer.onDial = func(context.Context) { dials.Add(1) }
	harness.start(t)
	harness.firstWS.disconnect(errors.New("edge reset"))
	waitForRuntimeTransport(t, harness.node, RuntimeTransportPullActive)
	stopRuntimeWorkerTest(t, harness.node, harness.runDone)
	if got := dials.Load(); got != 1 {
		t.Fatalf("WebSocket dials = %d, want only the initial dial when the connection dropped right after activation", got)
	}
}

func TestRuntimeAttachConflictCloseFrameIsRetryable(t *testing.T) {
	if !runtimeAttachErrorIsRetryable(&websocket.CloseError{Code: RuntimeWSCloseSessionConflict, Text: "RUNTIME_SESSION_CONFLICT"}) {
		t.Fatal("a 4409 close frame is not treated like the RUNTIME_SESSION_CONFLICT reply")
	}
	if runtimeAttachErrorIsRetryable(&websocket.CloseError{Code: RuntimeWSCloseAuthenticationFailed}) {
		t.Fatal("an authentication close frame was treated as a retryable attach conflict")
	}
}

func TestRuntimeProbeWaitEndsWhenTransportLeavesLongPoll(t *testing.T) {
	node := &RuntimeWorker{transport: newSwitchingRuntimeClient(nil)}
	epoch, _, _ := node.transport.beginTransition(RuntimeTransportSwitchingPull)
	if !node.transport.activateIfCurrent(epoch, RuntimeTransportPull, newFakeRuntimeClient()) {
		t.Fatal("activate long-poll")
	}
	revision, _, _, _ := node.runtimePolicyTransportSnapshot()
	waited := make(chan bool, 1)
	started := time.Now()
	go func() { waited <- node.waitForWebSocketProbe(context.Background(), time.Minute, revision) }()
	time.Sleep(50 * time.Millisecond)
	epoch, _, _ = node.transport.beginTransition(RuntimeTransportSwitchingWS)
	if !node.transport.activateIfCurrent(epoch, RuntimeTransportWebSocket, newFakeRuntimeDuplex(newFakeRuntimeClient())) {
		t.Fatal("activate WebSocket")
	}
	select {
	case probe := <-waited:
		if probe {
			t.Fatal("probe wait asked for a probe after the transport left long-poll")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("probe wait kept sleeping after the transport left long-poll")
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("probe wait returned after %s", elapsed)
	}

	idle := &RuntimeWorker{transport: newSwitchingRuntimeClient(nil)}
	epoch, _, _ = idle.transport.beginTransition(RuntimeTransportSwitchingPull)
	idle.transport.activateIfCurrent(epoch, RuntimeTransportPull, newFakeRuntimeClient())
	revision, _, _, _ = idle.runtimePolicyTransportSnapshot()
	if !idle.waitForWebSocketProbe(context.Background(), 20*time.Millisecond, revision) {
		t.Fatal("probe wait did not ask for a probe after the delay on long-poll")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if idle.waitForWebSocketProbe(ctx, time.Minute, revision) {
		t.Fatal("probe wait asked for a probe after cancellation")
	}
}

func TestRuntimeWebSocketProbeDelayBacksOffWithoutPolicyIntervalAndCapsJitter(t *testing.T) {
	node := &RuntimeWorker{
		RetryMinimum: 250 * time.Millisecond,
		RetryMaximum: 15 * time.Second,
		jitter:       func(value time.Duration) time.Duration { return value },
	}
	if got := node.webSocketProbeDelay(0); got != 250*time.Millisecond {
		t.Fatalf("first probe delay = %s, want the retry minimum", got)
	}
	if got := node.webSocketProbeDelay(7); got != 32*time.Second {
		t.Fatalf("probe delay after 7 failures = %s, want backoff beyond the retry maximum", got)
	}
	if got := node.webSocketProbeDelay(100); got != runtimeWebSocketProbeBackoffMaximum {
		t.Fatalf("probe delay after many failures = %s, want %s", got, runtimeWebSocketProbeBackoffMaximum)
	}
	node.jitter = func(value time.Duration) time.Duration { return value * 6 / 5 }
	if got := node.webSocketProbeDelay(100); got != runtimeWebSocketProbeBackoffMaximum {
		t.Fatalf("jittered probe delay = %s, want it capped at %s", got, runtimeWebSocketProbeBackoffMaximum)
	}
	if got := node.webSocketProbeDelay(0); got != 300*time.Millisecond {
		t.Fatalf("jittered first probe delay = %s, want jitter applied below the cap", got)
	}
	node.policyProbeInterval = 15 * time.Second
	if got := node.webSocketProbeDelay(0); got != 15*time.Second {
		t.Fatalf("probe delay with a policy interval = %s, want no jitter", got)
	}
	slow := &RuntimeWorker{
		RetryMinimum: 10 * time.Minute,
		RetryMaximum: 10 * time.Minute,
		jitter:       func(value time.Duration) time.Duration { return value },
	}
	if got := slow.webSocketProbeDelay(0); got != runtimeWebSocketProbeBackoffMaximum {
		t.Fatalf("probe delay from a 10 minute retry minimum = %s, want the %s cap", got, runtimeWebSocketProbeBackoffMaximum)
	}
}
