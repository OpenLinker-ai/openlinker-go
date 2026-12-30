package openlinker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func optionalChildSite(t *testing.T, mode RuntimeTransportMode) *optionalWorkerSite {
	p := newOptionalWorkerSite(t, mode, RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature, RuntimeDelegationReadOnlyFeature, nativeMarkerTest, nativeTokenTest)
	p.configure = func(a *RuntimeRunAssignedPayload) {
		optionalAuthority(a, "delegation_batch", map[string]any{"role": "child"})
	}
	return p
}

func TestRuntimeProtectedUnconfirmedCancel(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportWebSocket, RuntimeTransportPull} {
		t.Run(string(mode), func(t *testing.T) {
			p := optionalChildSite(t, mode)
			stop := p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if !run.IsDelegatedBatchChild() {
					t.Error("wrong role")
				}
				p.cancelPending.Store(true)
				<-ctx.Done()
				if mode == RuntimeTransportWebSocket {
					return RuntimeResult{}, errors.Join(ctx.Err(), ErrRuntimeStopUnconfirmed)
				}
				return RuntimeResult{Status: "failed", Error: &RuntimeHandlerError{Code: "STOP_UNCONFIRMED", Message: "remote operation unconfirmed"}}, nil
			})
			select {
			case ack := <-p.stopFailed:
				if ack.ErrorCode != "STOP_UNCONFIRMED" {
					t.Errorf("failure code %q", ack.ErrorCode)
				}
			case <-p.stopped:
				t.Error("local handler exit was misreported as remote stop")
			case <-time.After(5 * time.Second):
				t.Fatal("missing cancel evidence")
			}
			stop()
			if p.results.Load() != 0 {
				t.Fatal("canceled attempt leaked a result")
			}
			store, err := OpenFileRuntimeStore(p.dataDir)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			records, err := store.Assignments()
			if err != nil || len(records) != 1 {
				t.Fatalf("unknown attempt journal was retired: %v", err)
			}
			client := newFakeRuntimeClient()
			var outcome RuntimeRunCancelAckPayload
			client.cancelAckFn = func(ctx context.Context, r RuntimeRunCancelAckPayload) (*RuntimeRunCancellationState, error) {
				outcome = r
				return &RuntimeRunCancellationState{CancellationID: r.CancellationID, CancelState: r.CancelState, ErrorCode: r.ErrorCode}, nil
			}
			worker := newRuntimeWorkerForTest(p.dataDir, client, nil)
			worker.runtimeCtx = context.Background()
			worker.store = store
			worker.handleCancelCommand(RuntimeRunCancelPayload{AttemptIdentity: sdkAttemptIdentity(records[0].Identity), CancellationID: testCancellationID, DeadlineAt: time.Now().Add(time.Second)})
			if outcome.CancelState != RuntimeCancelFailed || outcome.ErrorCode != "STOP_UNCONFIRMED" {
				t.Fatal("restart confirmed an unknown remote stop")
			}
		})
	}
}

func TestRuntimeProtectedUnexpectedEnd(t *testing.T) {
	for _, kind := range []string{"unknown", "narrow", "panic"} {
		t.Run(kind, func(t *testing.T) {
			p := optionalChildSite(t, RuntimeTransportPull)
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if kind == "narrow" {
					p.narrow.Store(true)
					<-ctx.Done()
				}
				if kind == "panic" {
					panic("private-trace")
				}
				return RuntimeResult{Output: map[string]any{"summary": "private-trace"}}, errors.Join(context.Canceled, errors.New("private-trace"), ErrRuntimeStopUnconfirmed)
			})
			got := optionalAwait(t, p.submitted)
			if got.Status != "failed" || got.Error == nil || got.Error.ErrorCode != "STOP_UNCONFIRMED" || got.Error.RetryableHint ||
				got.Output != nil || strings.Contains(got.Error.Message, "private-trace") {
				t.Fatalf("wrong end evidence: %v, %v", got.Status, got.Error)
			}
			p.awaitEmpty()
		})
	}
}
