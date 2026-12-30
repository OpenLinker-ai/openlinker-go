package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const optionalBatchRef = "c807fa8e-b0f0-49ed-98f9-dfd7e43a43cd"

func optionalBatchRequest() RuntimeDelegateBatchRequest {
	return RuntimeDelegateBatchRequest{
		RequestKey: "approve-1", MinParallel: 2, MaxParallel: 2, Join: "all",
		Children: []RuntimeDelegateBatchChild{
			{Slot: "second", TargetRef: testTargetAgentID, Input: map[string]any{"message": "  第二问\n原文 🪺 "}},
			{Slot: "first", TargetRef: runtimeTestTargetAgentID, Input: map[string]any{"message": "e\u0301 <first>"}},
		},
	}
}

func optionalBatchView() map[string]any {
	return map[string]any{
		"batch_ref": optionalBatchRef, "revision": 3, "state": "failed", "join": "all", "pending_stop": false, "next_seq": 3,
		"slots": []any{
			map[string]any{"slot": "second", "state": "succeeded", "run_id": runtimeSDKTestUUID(8), "output": map[string]any{"summary": "exact"}},
			map[string]any{"slot": "first", "state": "failed", "run_id": runtimeSDKTestUUID(9), "error_code": "child_failed"},
		},
		"events": []any{map[string]any{"seq": 3, "slot": "first", "state": "failed"}},
	}
}

type optionalBatchInput struct {
	Action          string                 `json:"action"`
	AttemptIdentity RuntimeAttemptIdentity `json:"attempt_identity"`
	Request         json.RawMessage        `json:"request"`
}

func optionalReadBatch(p *optionalWorkerSite, r *http.Request) optionalBatchInput {
	var m optionalBatchInput
	raw, err := io.ReadAll(r.Body)
	if err != nil || decodeStrictJSON(raw, &m) != nil || m.AttemptIdentity != assignedRunForHello(*p.current.Load()).AttemptIdentity ||
		r.URL.Path != "/api/v1/agent-runtime/runs/"+testRunID+"/delegation-batches" || r.Header.Get(runtimeInvocationHeader) != "" || r.Header.Get(runtimeInvocationProofHeader) != "" {
		p.t.Error("batch request used the wrong identity or trusted channel")
	}
	return m
}

func TestRuntimeDelegationBatchConsumer(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := optionalJoinWorker(t, mode)
			waiting := make(chan struct{}, 1)
			finishWait := make(chan struct{})
			var calls atomic.Int32
			p.exchange = func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				m := optionalReadBatch(p, r)
				var read map[string]any
				if err := json.Unmarshal(m.Request, &read); err != nil {
					t.Error("invalid batch request")
					return
				}
				switch m.Action {
				case "delegate_batch":
					var want any
					if err := json.Unmarshal([]byte(`{"request_key":"approve-1","join":"all","min_parallel":2,"max_parallel":2,"children":[{"slot":"second","target_ref":"`+testTargetAgentID+`","input":{"message":"  第二问\n原文 🪺 "}},{"slot":"first","target_ref":"`+runtimeTestTargetAgentID+`","input":{"message":"e\u0301 <first>"}}]}`), &want); err != nil || !reflect.DeepEqual(read, want) {
						t.Error("worker changed approved inputs, order or limits")
					}
				case "get_delegated_batch":
					if !reflect.DeepEqual(read, map[string]any{"batch_ref": optionalBatchRef, "after_seq": float64(0)}) {
						t.Error("get changed cursor")
					}
				case "wait_delegated_batch":
					timeout, ok := read["timeout_ms"].(float64)
					if !ok || timeout <= 0 || timeout >= 2800 || len(read) != 3 || read["batch_ref"] != optionalBatchRef || read["after_seq"] != float64(2) {
						t.Error("wait ignored the caller's deadline or cursor")
					}
					waiting <- struct{}{}
					select {
					case <-finishWait:
					case <-r.Context().Done():
						return
					}
				default:
					t.Error("unexpected batch action")
				}
				_ = json.NewEncoder(w).Encode(optionalBatchView())
			}
			held := make(chan RuntimeContext, 1)
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				held <- run
				if !run.CanDelegateBatch() || run.IsDelegatedBatchChild() || run.FreshSession() != nil || !run.CanReadDelegatedRuns() || run.Metadata[runtimeAuthorityMetadataKey] != nil {
					return RuntimeResult{}, errors.New("incorrect parent scope")
				}
				run.AttemptIdentity.FencingToken = 200
				run.RunID = runtimeTestResultID
				run.Authority.RuntimeAttachmentID = runtimeTestResultID
				view, err := run.DelegateBatch(ctx, optionalBatchRequest())
				if err != nil {
					return RuntimeResult{}, err
				}
				if view.BatchRef != optionalBatchRef || view.Revision != 3 || view.Join != "all" || view.PendingStop || view.State != "failed" || view.NextSeq != 3 ||
					len(view.Slots) != 2 || view.Slots[0].Slot != "second" || view.Slots[0].Output["summary"] != "exact" || view.Slots[1].ErrorCode != "child_failed" ||
					len(view.Events) != 1 || view.Events[0].Seq != 3 || view.Events[0].Slot != "first" {
					return RuntimeResult{}, errors.New("mixed outcome changed")
				}
				waitCtx, cancel := context.WithTimeout(ctx, 2800*time.Millisecond)
				defer cancel()
				waitDone := make(chan error, 1)
				go func() {
					view, err := run.WaitDelegatedBatch(waitCtx, optionalBatchRef, 2, 30000)
					if err == nil && (view == nil || view.State != "failed") {
						err = errors.New("invalid wait snapshot")
					}
					waitDone <- err
				}()
				select {
				case <-waiting:
				case <-waitCtx.Done():
					return RuntimeResult{}, errors.New("wait did not reach Core")
				}
				getCtx, stop := context.WithTimeout(ctx, time.Second)
				_, err = run.GetDelegatedBatch(getCtx, optionalBatchRef, 0)
				stop()
				close(finishWait)
				if err != nil {
					return RuntimeResult{}, err
				}
				if err = <-waitDone; err != nil {
					return RuntimeResult{}, err
				}
				return RuntimeResult{Output: map[string]any{"verified": true}}, nil
			})
			got := optionalAwait(t, p.submitted)
			if got.Output["verified"] != true {
				t.Fatalf("trusted batch path failed: %v", got.Error)
			}
			p.awaitEmpty()
			old := optionalAwait(t, held)
			if old.CanDelegateBatch() {
				t.Fatal("retired attempt still offers delegation")
			}
			if result, err := old.GetDelegatedBatch(context.Background(), optionalBatchRef, 0); err == nil || result != nil {
				t.Fatal("retired parent received a private result")
			}
			if calls.Load() != 3 {
				t.Fatalf("expected one call per action, got %d", calls.Load())
			}
		})
	}
}

func TestRuntimeDelegationBatchRequiresCanonicalRef(t *testing.T) {
	for _, ref := range []string{"group-1", "00000000-0000-0000-0000-000000000000", strings.ToUpper(optionalBatchRef)} {
		t.Run(ref, func(t *testing.T) {
			p := optionalJoinWorker(t, RuntimeTransportPull)
			var calls atomic.Int32
			p.exchange = func(w http.ResponseWriter, r *http.Request) {
				request := optionalReadBatch(p, r)
				calls.Add(1)
				if request.Action != "delegate_batch" {
					t.Error("invalid group ID reached Core")
				}
				view := optionalBatchView()
				view["batch_ref"] = ref
				_ = json.NewEncoder(w).Encode(view)
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				for _, get := range []func() (*RuntimeDelegatedBatch, error){
					func() (*RuntimeDelegatedBatch, error) { return run.GetDelegatedBatch(ctx, ref, 0) },
					func() (*RuntimeDelegatedBatch, error) { return run.WaitDelegatedBatch(ctx, ref, 0, 10) },
					func() (*RuntimeDelegatedBatch, error) { return run.DelegateBatch(ctx, optionalBatchRequest()) },
				} {
					if view, err := get(); view != nil || !errors.Is(err, ErrRuntimeProtocolMismatch) {
						t.Error("invalid group ID exposed to caller")
					}
				}
				return RuntimeResult{Output: map[string]any{"ok": true}}, nil
			})
			if got := optionalAwait(t, p.submitted); got.Output["ok"] != true || calls.Load() != 1 {
				t.Errorf("unexpected network calls for invalid group ID: %d", calls.Load())
			}
			p.awaitEmpty()
		})
	}
}

func TestRuntimeDelegationBatchSummaryAndFailureBounds(t *testing.T) {
	for _, test := range []struct {
		name, summary, code string
		accepted            bool
	}{
		{"boundary", strings.Repeat("界", 16000), "child_failed", true},
		{"blank", "\n\t ", "child_failed", false},
		{"nul", "ok\x00hidden", "child_failed", false},
		{"long", strings.Repeat("界", 16001), "child_failed", false},
		{"wrong-code", "ok", "child_denied", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := optionalJoinWorker(t, RuntimeTransportPull)
			p.exchange = func(w http.ResponseWriter, r *http.Request) {
				optionalReadBatch(p, r)
				view := optionalBatchView()
				slots := view["slots"].([]any)
				slots[0].(map[string]any)["output"] = map[string]any{"summary": test.summary}
				slots[1].(map[string]any)["error_code"] = test.code
				_ = json.NewEncoder(w).Encode(view)
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				got, err := run.GetDelegatedBatch(ctx, optionalBatchRef, 0)
				if test.accepted {
					if err != nil || got == nil || got.Slots[0].Output["summary"] != test.summary {
						return RuntimeResult{}, errors.New("valid summary changed")
					}
				} else if got != nil || !errors.Is(err, ErrRuntimeProtocolMismatch) {
					return RuntimeResult{}, errors.New("invalid batch returned")
				}
				return RuntimeResult{Output: map[string]any{"verified": true}}, nil
			})
			if got := optionalAwait(t, p.submitted); got.Output["verified"] != true {
				t.Fatalf("incorrect slot validation: %v", got.Error)
			}
			p.awaitEmpty()
		})
	}
}

func TestRuntimeDelegationBatchRejectsInvalidInputsAndPrivateOutputs(t *testing.T) {
	p := optionalJoinWorker(t, RuntimeTransportPull)
	var calls atomic.Int32
	badReplies := []string{"cross-batch", "unknown", "duplicate", "unrecognized-state", "mixed", "foreign-output", "foreign-error", "raw-error", "removed-slot", "unordered", "missing-pending", "cursor", "alien-event", "missing-state", "timestamp", "duplicate-run", "denied", "missing-output", "missing-summary", "old-event", "disordered-events"}
	p.exchange = func(w http.ResponseWriter, r *http.Request) {
		m := optionalReadBatch(p, r)
		n := int(calls.Add(1))
		if n > len(badReplies) {
			t.Error("unexpected invalid input reached network")
			w.WriteHeader(400)
			return
		}
		view := optionalBatchView()
		slots := view["slots"].([]any)
		one, two := slots[0].(map[string]any), slots[1].(map[string]any)
		switch badReplies[n-1] {
		case "cross-batch":
			view["batch_ref"] = runtimeSDKTestUUID(72)
		case "unknown":
			view["other"] = "private-field"
		case "duplicate":
			raw, _ := json.Marshal(view)
			_, _ = fmt.Fprintf(w, `{"state":"succeeded",%s`, raw[1:])
			return
		case "unrecognized-state":
			view["state"] = "inconsistent"
		case "mixed":
			view["state"] = "succeeded"
		case "foreign-output":
			one["output"] = map[string]any{"credential": "private-field"}
		case "missing-output":
			delete(one, "output")
		case "missing-summary":
			one["output"] = map[string]any{}
		case "old-event":
			view["events"] = []any{map[string]any{"seq": 0, "slot": "first", "state": "running"}}
		case "disordered-events":
			view["events"] = append(view["events"].([]any), map[string]any{"seq": 2, "slot": "first", "state": "running"})
		case "foreign-error":
			two["error_code"] = "private-field"
		case "raw-error":
			two["error_message"] = "private-field"
		case "removed-slot":
			view["slots"] = slots[:1]
		case "unordered":
			slots[1], slots[0] = slots[0], slots[1]
			if m.Action != "delegate_batch" {
				t.Error("slot order test must bind request")
			}
		case "missing-pending":
			delete(view, "pending_stop")
		case "cursor":
			view["next_seq"] = 0
		case "alien-event":
			view["events"] = []any{map[string]any{"seq": 3, "state": "failed", "slot": "foreign"}}
		case "missing-state":
			delete(one, "state")
		case "timestamp":
			one["started_at"] = "2026-12-28T00:00:02Z"
			one["finished_at"] = "2026-12-28T00:00:01Z"
		case "duplicate-run":
			two["run_id"] = one["run_id"]
		case "denied":
			w.WriteHeader(403)
			view = map[string]any{"error": RuntimeErrorBody{Code: "FORBIDDEN", Message: "private-field"}}
		}
		_ = json.NewEncoder(w).Encode(view)
	}
	p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
		for name, mutate := range map[string]func(*RuntimeDelegateBatchRequest){
			"bad-key":  func(r *RuntimeDelegateBatchRequest) { r.RequestKey = "x\ny" },
			"long-key": func(r *RuntimeDelegateBatchRequest) { r.RequestKey = strings.Repeat("x", 129) },
			"single":   func(r *RuntimeDelegateBatchRequest) { r.Children = r.Children[:1] },
			"too-many": func(r *RuntimeDelegateBatchRequest) {
				r.Children = append(r.Children, r.Children[0], r.Children[1], r.Children[0])
			},
			"min":            func(r *RuntimeDelegateBatchRequest) { r.MinParallel = 0 },
			"max":            func(r *RuntimeDelegateBatchRequest) { r.MaxParallel = 3 },
			"inverted":       func(r *RuntimeDelegateBatchRequest) { r.MaxParallel = 1 },
			"wrong-join":     func(r *RuntimeDelegateBatchRequest) { r.Join = "any" },
			"same-slot":      func(r *RuntimeDelegateBatchRequest) { r.Children[0].Slot = "first" },
			"wrong-slot":     func(r *RuntimeDelegateBatchRequest) { r.Children[0].Slot = "slot.x" },
			"same-target":    func(r *RuntimeDelegateBatchRequest) { r.Children[1].TargetRef = r.Children[0].TargetRef },
			"invalid-target": func(r *RuntimeDelegateBatchRequest) { r.Children[1].TargetRef = "missing" },
			"missing":        func(r *RuntimeDelegateBatchRequest) { r.Children[1].Input = nil },
			"nul":            func(r *RuntimeDelegateBatchRequest) { r.Children[1].Input["message"] = "a\x00b" },
			"oversize":       func(r *RuntimeDelegateBatchRequest) { r.Children[1].Input["message"] = strings.Repeat("文", 4001) },
			"credentials":    func(r *RuntimeDelegateBatchRequest) { r.Children[1].Input["actor"] = "claim" },
		} {
			req := optionalBatchRequest()
			mutate(&req)
			if got, err := run.DelegateBatch(ctx, req); got != nil || err == nil || calls.Load() != 0 {
				return RuntimeResult{}, fmt.Errorf("invalid %s reached host", name)
			}
		}
		for _, n := range []int64{-1, 30001} {
			if _, err := run.WaitDelegatedBatch(ctx, optionalBatchRef, 0, n); err == nil {
				return RuntimeResult{}, errors.New("unbounded wait")
			}
		}
		for _, n := range []int64{-1, 9007199254740992} {
			if _, err := run.GetDelegatedBatch(ctx, optionalBatchRef, n); err == nil {
				return RuntimeResult{}, errors.New("bad cursor")
			}
		}
		if _, err := run.GetDelegatedBatch(ctx, "../other", 0); err == nil || calls.Load() != 0 {
			return RuntimeResult{}, errors.New("invalid read reached network")
		}
		for _, name := range badReplies {
			var view *RuntimeDelegatedBatch
			var err error
			if name == "unordered" {
				view, err = run.DelegateBatch(ctx, optionalBatchRequest())
			} else {
				view, err = run.GetDelegatedBatch(ctx, optionalBatchRef, 0)
			}
			if view != nil || err == nil || strings.Contains(err.Error(), "private-field") {
				return RuntimeResult{}, fmt.Errorf("untrusted result accepted or disclosed: %s", name)
			}
		}
		return RuntimeResult{Output: map[string]any{"denied": true}}, nil
	})
	got := optionalAwait(t, p.submitted)
	if got.Output["denied"] != true || int(calls.Load()) != len(badReplies) {
		t.Fatalf("batch validation failed: %v (%d calls)", got.Error, calls.Load())
	}
	p.awaitEmpty()
}

func TestRuntimeDelegationBatchReconnect(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := optionalJoinWorker(t, mode)
			var requests atomic.Int32
			first := make(chan []byte, 1)
			p.exchange = func(w http.ResponseWriter, r *http.Request) {
				m := optionalReadBatch(p, r)
				if requests.Add(1) == 1 {
					first <- m.Request
					if mode == RuntimeTransportWebSocket {
						_ = p.socket.Load().Close()
						select {
						case <-r.Context().Done():
						case <-time.After(time.Second):
						}
					} else {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
					}
					return
				}
				if requests.Load() != 2 || !bytes.Equal(<-first, m.Request) {
					t.Error("retry changed the original approved key or plan")
				}
				_ = json.NewEncoder(w).Encode(optionalBatchView())
			}
			var handlers atomic.Int32
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				handlers.Add(1)
				ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
				defer cancel()
				result, err := run.DelegateBatch(ctx, optionalBatchRequest())
				if err != nil {
					return RuntimeResult{}, err
				}
				return RuntimeResult{Output: map[string]any{"group": result.BatchRef}}, nil
			})
			got := optionalAwait(t, p.submitted)
			if got.Output["group"] != optionalBatchRef || requests.Load() != 2 || handlers.Load() != 1 {
				t.Fatalf("same-attempt recovery failed: %v, requests=%d", got.Error, requests.Load())
			}
			if mode == RuntimeTransportWebSocket && (p.resumed.Load() != 1 || p.attachment.Load() != 2) {
				t.Fatal("missing refreshed attachment and resume")
			}
			p.awaitEmpty()
		})
	}
}

func TestRuntimeDelegationBatchCancelLongWait(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := optionalJoinWorker(t, mode)
			canceled := make(chan bool, 1)
			p.exchange = func(w http.ResponseWriter, r *http.Request) {
				_ = optionalReadBatch(p, r)
				p.cancelPending.Store(true)
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
					t.Error("cancel did not stop wait transport")
				}
				_ = json.NewEncoder(w).Encode(optionalBatchView())
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				view, err := run.WaitDelegatedBatch(context.Background(), optionalBatchRef, 0, 30000)
				canceled <- view == nil && err != nil
				return RuntimeResult{}, err
			})
			if !optionalAwait(t, canceled) {
				t.Fatal("released private output on cancellation")
			}
			optionalAwait(t, p.stopped)
			p.awaitEmpty()
			if p.results.Load() != 0 {
				t.Error("canceled attempt sent a result")
			}
		})
	}
}
