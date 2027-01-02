package openlinker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeProtectedSessionsEnforceReceipts(t *testing.T) {
	for _, kind := range []string{"text", "files"} {
		t.Run(kind, func(t *testing.T) {
			p := newOptionalWorkerSite(t, RuntimeTransportPull, RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature, nativeMarkerTest, nativeTokenTest)
			var inputs [][]byte
			if kind == "files" {
				inputs = [][]byte{[]byte("body"), []byte("file")}
			}
			p.configure = func(a *RuntimeRunAssignedPayload) { optionalFresh(a, inputs...) }
			optionalSessionExchange(p, inputs, kind, new(atomic.Int32))
			var handled atomic.Bool
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if kind == "files" {
					if err := run.ConfirmSessionStart(ctx, optionalDigest([]byte("private session")), "node_readonly_v1"); err != nil {
						return RuntimeResult{}, err
					}
				}
				handled.Store(true)
				if err := run.Emit("protected.progress", map[string]any{"state": "premature"}); err == nil {
					t.Error("accepted unverified event")
				}
				return RuntimeResult{Output: map[string]any{"summary": "forbidden-response"}}, nil
			})
			got := optionalAwait(t, p.submitted)
			if !handled.Load() || p.events.Load() != 0 || got.Status != "failed" || got.Output != nil || got.Error == nil || got.Error.ErrorCode != "RUNTIME_SESSION_UNCONFIRMED" {
				t.Errorf("successful output released before trusted start or input verification: status=%s", got.Status)
			}
			p.awaitEmpty()
		})
	}
}

func TestRuntimeProtectedMultiCapabilityWorker(t *testing.T) {
	for _, kind := range []string{"text", "child", "parent"} {
		t.Run(kind, func(t *testing.T) {
			p := newOptionalWorkerSite(t, RuntimeTransportPull, RuntimeFreshSessionFeature, RuntimeInteractionFeature, RuntimeQuestionFeature, RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature, RuntimeDelegationReadOnlyFeature, RuntimeDelegationParentFeature, nativeMarkerTest, nativeTokenTest)
			optionalSessionExchange(p, nil, "text", new(atomic.Int32))
			p.configure = func(a *RuntimeRunAssignedPayload) {
				if kind == "text" {
					optionalFresh(a)
					return
				}
				optionalAuthority(a, "delegation_batch", map[string]any{"role": kind})
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if _, err := run.RequestInteraction(ctx, RuntimeInteractionRequest{}); !errors.Is(err, ErrRuntimeInteractionUnsupported) || run.InteractionPolicy().CanWait {
					return RuntimeResult{}, errors.New("unexpected dynamic authority")
				}
				if kind == "text" {
					if err := run.ConfirmSessionStart(ctx, optionalDigest([]byte("private session")), "node_readonly_v1"); err != nil {
						return RuntimeResult{}, err
					}
				}
				return RuntimeResult{Output: map[string]any{"ok": true}}, nil
			})
			select {
			case got := <-p.submitted:
				if got.Output["ok"] != true {
					t.Errorf("trusted route failed: %v", got.Error)
				}
			case <-p.rejected:
				t.Error("independent capabilities rejected")
			case <-time.After(5 * time.Second):
				t.Fatal("ordinary question capability prevented protected dispatch")
			}
			p.awaitEmpty()
		})
	}
}
