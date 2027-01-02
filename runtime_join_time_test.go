package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeJoinUsesCoreTimeWithConcurrentAttempt(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, skew := range []time.Duration{-90 * time.Second, -time.Second, -50 * time.Millisecond, 0, 50 * time.Millisecond, time.Second, 90 * time.Second} {
			t.Run(string(mode)+"/"+skew.String(), func(t *testing.T) {
				t.Parallel()
				p := optionalJoinWorker(t, mode)
				p.companion = true
				p.configure = func(offer *RuntimeRunAssignedPayload) {
					optionalBatchParent(offer)
					offer.RunDeadlineAt = time.Now().UTC().Add(10*time.Minute + skew)
					offer.AttemptDeadlineAt = offer.RunDeadlineAt
				}
				ordinary := make(chan struct{})
				release := make(chan struct{})
				var parentCalls, ordinaryCalls, pending, ordinarySent atomic.Int32
				var checkBy, last time.Time
				var first []byte
				var mu sync.Mutex
				p.result = func(result RuntimeRunResultPayload, _ int32) any {
					if result.AttemptIdentity.RunID == runtimeSDKTestUUID(901) {
						if result.Status != "success" || result.Output["type"] != "ordinary" {
							t.Error("ordinary result changed")
						}
						ordinarySent.Add(1)
						return nil
					}
					mu.Lock()
					defer mu.Unlock()
					now := time.Now().UTC()
					raw, err := json.Marshal(result)
					if err != nil || result.Status != "success" || result.Output["type"] != "parent" {
						t.Error("parent result changed")
					}
					n := pending.Add(1)
					if n == 1 {
						first = raw
						window := time.Minute
						if skew <= 0 {
							window = 420 * time.Millisecond
						}
						checkBy = now.Add(skew + window)
					} else if !bytes.Equal(first, raw) || now.Sub(last) < 200*time.Millisecond {
						t.Error("pending result was replaced or resubmitted without the requested delay")
					}
					last = now
					if n <= 2 {
						return map[string]any{"code": "JOIN_PENDING", "message": "join_pending", "retryable": true, "result_id": result.ResultID, "retry_after_ms": 250, "check_by": checkBy}
					}
					if n == 3 {
						close(release)
					}
					if skew <= 0 {
						return RuntimeRunResultAckPayload{ResultID: result.ResultID, Classification: RuntimeResultNonRetryableFailure, RunStatus: RuntimeRunFailed, DispatchState: RuntimeDispatchTerminal}
					}
					return nil
				}
				p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
					if run.RunID == runtimeSDKTestUUID(901) {
						if ordinaryCalls.Add(1) == 1 {
							close(ordinary)
						}
						select {
						case <-ctx.Done():
							t.Error("clock skew canceled the ordinary attempt")
							return RuntimeResult{}, ctx.Err()
						case <-release:
							return RuntimeResult{Output: map[string]any{"type": "ordinary"}}, nil
						}
					}
					parentCalls.Add(1)
					select {
					case <-ctx.Done():
						return RuntimeResult{}, ctx.Err()
					case <-ordinary:
						return RuntimeResult{Output: map[string]any{"type": "parent"}}, nil
					}
				})
				for range 4 {
					select {
					case <-p.submitted:
					case <-time.After(5 * time.Second):
						t.Fatalf("worker failed to process both assignments, parent uploads %d, ordinary %d", pending.Load(), ordinarySent.Load())
					}
				}
				p.awaitEmpty()
				if parentCalls.Load() != 1 || ordinaryCalls.Load() != 1 || ordinarySent.Load() != 1 || pending.Load() != 3 || p.heartbeats.Load()+p.leases.Load() == 0 {
					t.Fatalf("unexpected execution parent=%d ordinary=%d ordinary uploads=%d parent uploads=%d", parentCalls.Load(), ordinaryCalls.Load(), ordinarySent.Load(), pending.Load())
				}
			})
		}
	}
}
