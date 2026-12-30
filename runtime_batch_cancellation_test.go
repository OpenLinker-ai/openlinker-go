package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type runtimeBatchWaitingContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *runtimeBatchWaitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestRuntimeBatchWaitersKeepIndependentCancellation(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, scenario := range []string{"cancel", "deadline", "accepted", "revoked", "follower", "denied"} {
			t.Run(string(mode)+"/"+scenario, func(t *testing.T) {
				p := optionalJoinWorker(t, mode)
				req := optionalBatchRequest()
				req.MinParallel, req.MaxParallel = 1, 1
				saved, _ := json.Marshal(req)
				var sends atomic.Int32
				var advanced atomic.Bool
				entered, release := make(chan struct{}), make(chan struct{})
				p.exchange = func(w http.ResponseWriter, r *http.Request) {
					packet := optionalReadBatch(p, r)
					current := runtimeProgressView("admitted", 3)
					switch packet.Action {
					case "delegate_batch":
						if !bytes.Equal(saved, packet.Request) {
							t.Error("original batch inputs changed")
						}
						switch sends.Add(1) {
						case 1:
							current = runtimeProgressView("reserved", 2)
						case 2:
							close(entered)
							select {
							case <-release:
								if scenario == "denied" {
									http.Error(w, "forbidden", http.StatusForbidden)
									return
								}
								advanced.Store(true)
								current = runtimeProgressView("running", 4)
							case <-r.Context().Done():
								return
							}
						case 3:
							if scenario != "cancel" && scenario != "deadline" {
								t.Error("retried without authority or after success")
							}
							advanced.Store(true)
							current = runtimeProgressView("running", 4)
						default:
							t.Error("duplicate batch submission")
							w.WriteHeader(409)
							return
						}
					case "get_delegated_batch", "wait_delegated_batch":
						var cursor runtimeBatchReadRequest
						if json.Unmarshal(packet.Request, &cursor) != nil || cursor.AfterSeq != 2 || cursor.BatchRef != optionalBatchRef {
							t.Error("batch read cursor changed")
						}
						if advanced.Load() {
							current = runtimeProgressView("running", 4)
							if scenario == "revoked" {
								current["pending_stop"] = true
								current["state"] = "stopping"
							}
						}
					default:
						t.Error("unexpected action")
						w.WriteHeader(400)
						return
					}
					_ = json.NewEncoder(w).Encode(current)
				}
				p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
					fail := func(reason string) (RuntimeResult, error) {
						t.Error(reason)
						return RuntimeResult{}, errors.New(reason)
					}
					ctx, finish := context.WithTimeout(ctx, 4*time.Second)
					defer finish()
					if _, err := run.DelegateBatch(ctx, req); err != nil {
						return fail("initial submission failed")
					}
					current, err := run.GetDelegatedBatch(ctx, optionalBatchRef, 2)
					if err != nil {
						return fail("missing admission")
					}
					req.Children[1].Input["message"] = "edited after authorization"
					duration := 3 * time.Second
					if scenario == "deadline" {
						duration = 450 * time.Millisecond
					}
					leader, cancel := context.WithTimeout(ctx, duration)
					defer cancel()
					done := make(chan error, 1)
					go func() { _, err := run.WaitDelegatedBatch(leader, optionalBatchRef, 2, 1800); done <- err }()
					select {
					case <-entered:
					case <-ctx.Done():
						return fail("missing admission flight")
					}
					type result struct {
						view *RuntimeDelegatedBatch
						err  error
					}
					join := func(parent context.Context) <-chan result {
						child := &runtimeBatchWaitingContext{Context: parent, waiting: make(chan struct{})}
						ready := make(chan result, 1)
						go func() { v, e := run.protected.advance(child, current, 2); ready <- result{v, e} }()
						select {
						case <-child.waiting:
						case <-ctx.Done():
							t.Error("pending submission was not shared")
						}
						return ready
					}
					first, second := join(ctx), join(ctx)
					drop, leave := context.WithCancel(ctx)
					inactive := join(drop)
					leave()
					if !errors.Is((<-inactive).err, context.Canceled) || sends.Load() != 2 {
						return fail("a waiting caller could not independently leave")
					}
					switch scenario {
					case "follower", "denied":
						close(release)
					case "deadline":
					default:
						advanced.Store(scenario == "accepted" || scenario == "revoked")
						cancel()
					}
					ownerErr := <-done
					switch scenario {
					case "follower":
						if ownerErr != nil {
							return fail("follower cancellation reached owner")
						}
					case "denied":
						if ownerErr == nil {
							return fail("server denial lost")
						}
					case "deadline":
						if !errors.Is(ownerErr, context.DeadlineExceeded) {
							return fail("owner missed its deadline")
						}
					default:
						if !errors.Is(ownerErr, context.Canceled) {
							return fail("owner missed its cancellation")
						}
					}
					for _, ch := range []<-chan result{first, second} {
						got := <-ch
						if scenario == "denied" {
							if got.err == nil || got.view != nil {
								return fail("healthy observer lost a real denial")
							}
							continue
						}
						if got.err != nil || got.view == nil || got.view.NextSeq != 4 || got.view.PendingStop != (scenario == "revoked") {
							return fail("an independent waiter inherited the first caller's cancellation")
						}
					}
					if scenario != "denied" {
						now, e := run.WaitDelegatedBatch(ctx, optionalBatchRef, 2, 1200)
						if e != nil || now.NextSeq != 4 {
							return fail("public wait did not recover the same batch")
						}
					}
					return RuntimeResult{Output: map[string]any{"verified": true}}, nil
				})
				result := optionalAwait(t, p.submitted)
				p.awaitEmpty()
				expected := int32(2)
				if scenario == "cancel" || scenario == "deadline" {
					expected = 3
				}
				if result.Output["verified"] != true || sends.Load() != expected {
					t.Errorf("submitted %d times, wanted %d", sends.Load(), expected)
				}
			})
		}
	}
}
