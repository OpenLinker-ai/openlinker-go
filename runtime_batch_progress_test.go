package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func runtimeProgressView(state string, seq int) map[string]any {
	view := optionalBatchView()
	view["state"], view["next_seq"], view["revision"] = "running", seq, seq
	slot := map[string]any{"slot": "first", "state": state}
	if state == "running" {
		slot["run_id"] = runtimeSDKTestUUID(9)
	}
	view["slots"].([]any)[1] = slot
	view["events"] = []any{map[string]any{"seq": seq, "slot": "first", "state": state}}
	return view
}

func TestRuntimeBatchAdvancesWithOriginalInput(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, scenario := range []string{"parallel", "denied", "revoked", "other", "zero", "altered", "reserved"} {
			t.Run(string(mode)+"/"+scenario, func(t *testing.T) {
				p := optionalJoinWorker(t, mode)
				original := optionalBatchRequest()
				original.MinParallel = 1
				original.MaxParallel = 1
				body, _ := json.Marshal(original)
				var submissions, waits, reads atomic.Int32
				resumed := make(chan struct{}, 1)
				allow := make(chan struct{})
				p.exchange = func(w http.ResponseWriter, r *http.Request) {
					m := optionalReadBatch(p, r)
					var view map[string]any
					switch m.Action {
					case "delegate_batch":
						if !bytes.Equal(m.Request, body) {
							t.Error("resubmitted mutated input")
						}
						switch submissions.Add(1) {
						case 1:
							view = runtimeProgressView("reserved", 2)
						case 2:
							if scenario == "parallel" {
								resumed <- struct{}{}
								select {
								case <-allow:
								case <-r.Context().Done():
									return
								}
							}
							if scenario == "denied" {
								w.WriteHeader(http.StatusForbidden)
								_, _ = w.Write([]byte(`{"error":"forbidden"}`))
								return
							}
							view = runtimeProgressView("running", 4)
						default:
							t.Error("repeated the same admission")
							w.WriteHeader(409)
							return
						}
					case "wait_delegated_batch", "get_delegated_batch":
						var cursor runtimeBatchReadRequest
						if json.Unmarshal(m.Request, &cursor) != nil || cursor.AfterSeq != 2 {
							t.Error("cursor changed")
						}
						view = runtimeProgressView("admitted", 3)
						if m.Action == "wait_delegated_batch" {
							waits.Add(1)
							switch scenario {
							case "reserved":
								view = runtimeProgressView("reserved", 3)
							case "altered":
								view["slots"].([]any)[0].(map[string]any)["slot"] = "changed"
							case "other":
								view["batch_ref"] = cursor.BatchRef
							case "revoked":
								view["pending_stop"] = true
								view["state"] = "stopping"
							}
						} else if reads.Add(1) > 1 {
							view = runtimeProgressView("running", 4)
						}
					default:
						t.Error("unexpected action")
						w.WriteHeader(400)
						return
					}
					_ = json.NewEncoder(w).Encode(view)
				}
				p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
					ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
					defer cancel()
					first, err := run.DelegateBatch(ctx, original)
					if err != nil {
						return RuntimeResult{}, err
					}
					original.Children[1].Input["message"] = "edited"
					original.Children[0].Slot = "new"
					first.Slots[1].Slot = "also-edited"
					if _, err = run.GetDelegatedBatch(ctx, optionalBatchRef, 2); err != nil || submissions.Load() != 1 {
						return RuntimeResult{}, errors.New("read submitted a batch")
					}
					ref, timeout := optionalBatchRef, int64(1500)
					if scenario == "other" {
						ref = runtimeSDKTestUUID(990)
					}
					if scenario == "zero" {
						timeout = 0
					}
					poll := func() error {
						result, e := run.WaitDelegatedBatch(ctx, ref, 2, timeout)
						switch scenario {
						case "denied", "altered":
							if e == nil || result != nil {
								return errors.New("unsafe response returned")
							}
							return nil
						case "parallel", "reserved":
							if e == nil && (result == nil || result.NextSeq != 4 || result.Slots[1].State != "running" || len(result.Events) != 1 || result.Events[0].Seq != 4) {
								return errors.New("tail did not start")
							}
						}
						return e
					}
					if scenario == "parallel" {
						done := make(chan error, 6)
						for i := 0; i < 6; i++ {
							go func() { done <- poll() }()
						}
						select {
						case <-resumed:
						case <-ctx.Done():
							return RuntimeResult{}, ctx.Err()
						case <-done:
							return RuntimeResult{}, errors.New("wait did not supply the approved input")
						}
						for waits.Load() != 6 && ctx.Err() == nil {
							time.Sleep(time.Millisecond)
						}
						if ctx.Err() != nil {
							return RuntimeResult{}, errors.New("blocked other waits")
						}
						close(allow)
						for i := 0; i < 6; i++ {
							if e := <-done; e != nil {
								return RuntimeResult{}, e
							}
						}
					} else if e := poll(); e != nil {
						return RuntimeResult{}, e
					}
					return RuntimeResult{Output: map[string]any{"verified": true}}, nil
				})
				result := optionalAwait(t, p.submitted)
				p.awaitEmpty()
				want := int32(1)
				if scenario == "parallel" || scenario == "denied" || scenario == "reserved" {
					want = 2
				}
				if result.Output["verified"] != true || submissions.Load() != want {
					t.Fatalf("unexpected progress or authority. submissions=%d want=%d, error=%v", submissions.Load(), want, result.Error)
				}
			})
		}
	}
}
