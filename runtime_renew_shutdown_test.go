package openlinker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeShutdownWaitsForPendingLeaseRenewal(t *testing.T) {
	client := newFakeRuntimeClient()
	client.createFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
		ready := client.readyPayload()
		ready.LeaseTTLSeconds = 1
		return ready, nil
	}
	var claimed atomic.Bool
	client.claimFn = func(ctx context.Context, _ int, _ RuntimeClaimRequest) (*RuntimeRunAssignedPayload, error) {
		if claimed.CompareAndSwap(false, true) {
			return assignedRunForHello(client.helloSnapshot()), nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	client.renewFn = func(ctx context.Context, _ RuntimeLeaseRenewPayload) (*RuntimeLeaseRenewedPayload, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return nil, ctx.Err()
	}
	client.resultFn = func(context.Context, RuntimeRunResultPayload) (*RuntimeRunResultAckPayload, error) {
		return nil, errors.New("transient")
	}
	dataDir := t.TempDir()
	worker := newRuntimeWorkerForTest(dataDir, client, RuntimeHandlerFunc(func(context.Context, RuntimeContext) (RuntimeResult, error) {
		return RuntimeResult{Output: map[string]any{"ok": true}}, nil
	}))
	done := startRuntimeWorkerForTest(worker)
	optionalAwait(t, entered)
	worker.requestStop()
	optionalAwait(t, canceled)
	select {
	case <-done:
		t.Fatal("worker closed storage while renewal was still using the attempt")
	case <-time.After(125 * time.Millisecond):
	}
	unblock()
	if err := optionalAwait(t, done); err != nil {
		t.Fatal(err)
	}
	restored := openRuntimeStoreForTest(t, dataDir)
	if _, err := restored.PendingResult(testAttemptID); err != nil {
		t.Fatal("shutdown lost a pending result", err)
	}
}
