package openlinker

import (
	"context"
	"encoding/json"
	"time"
)

const runtimeBatchMaxCursor int64 = 9007199254740991

type RuntimeDelegateBatchRequest struct {
	RequestKey  string                      `json:"request_key"`
	MinParallel int                         `json:"min_parallel"`
	MaxParallel int                         `json:"max_parallel"`
	Join        string                      `json:"join"`
	Children    []RuntimeDelegateBatchChild `json:"children"`
}

type RuntimeDelegateBatchChild struct {
	Slot      string         `json:"slot"`
	TargetRef string         `json:"target_ref"`
	Input     map[string]any `json:"input"`
}

type RuntimeDelegatedBatch struct {
	BatchRef    string                       `json:"batch_ref"`
	Revision    int64                        `json:"revision"`
	State       string                       `json:"state"`
	Join        string                       `json:"join"`
	Slots       []RuntimeDelegatedBatchSlot  `json:"slots"`
	PendingStop bool                         `json:"pending_stop"`
	NextSeq     int64                        `json:"next_seq"`
	Events      []RuntimeDelegatedBatchEvent `json:"events,omitempty"`
}

type RuntimeDelegatedBatchSlot struct {
	Slot       string         `json:"slot"`
	State      string         `json:"state"`
	RunID      string         `json:"run_id,omitempty"`
	StartedAt  *time.Time     `json:"started_at,omitempty"`
	FinishedAt *time.Time     `json:"finished_at,omitempty"`
	Output     map[string]any `json:"output,omitempty"`
	ErrorCode  string         `json:"error_code,omitempty"`
}

type RuntimeDelegatedBatchEvent struct {
	Seq   int64  `json:"seq"`
	Slot  string `json:"slot"`
	State string `json:"state"`
}

type runtimeBatchReadRequest struct {
	BatchRef  string `json:"batch_ref"`
	AfterSeq  int64  `json:"after_seq"`
	TimeoutMS *int64 `json:"timeout_ms,omitempty"`
}

func (run RuntimeContext) CanDelegateBatch() bool {
	return run.protected != nil && run.protected.protection.role == "parent" && run.protected.attachment() != ""
}

func (run RuntimeContext) IsDelegatedBatchChild() bool {
	return run.protected != nil && run.protected.protection.role == "child"
}

func (run RuntimeContext) DelegateBatch(ctx context.Context, request RuntimeDelegateBatchRequest) (*RuntimeDelegatedBatch, error) {
	if !run.CanDelegateBatch() {
		return nil, ErrRuntimeFeatureUnavailable
	}
	if request.Join != "all" || len(request.Children) < 2 || len(request.Children) > 4 ||
		request.MinParallel < 1 || request.MinParallel > request.MaxParallel || request.MaxParallel > len(request.Children) ||
		len(request.RequestKey) > 128 || validateDelegatedIdempotencyKey(request.RequestKey) != nil {
		return nil, ErrRuntimeProtocolMismatch
	}
	slots := make([]string, len(request.Children))
	targets := map[string]bool{}
	names := map[string]bool{}
	for i, child := range request.Children {
		message, ok := child.Input["message"].(string)
		if !ok || len(child.Input) != 1 || !runtimeProtectedText(message, 4000) || !runtimeOptionalRef(child.Slot, 32) ||
			!runtimeUUID(child.TargetRef) || targets[child.TargetRef] || names[child.Slot] {
			return nil, ErrRuntimeProtocolMismatch
		}
		slots[i] = child.Slot
		targets[child.TargetRef] = true
		names[child.Slot] = true
	}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, ErrRuntimeProtocolMismatch
	}
	view, err := run.protected.exchangeBatch(ctx, "delegate_batch", json.RawMessage(body), "", 0, slots)
	if err != nil {
		return nil, err
	}
	if err = run.protected.progress.retain(view, body, slots); err != nil {
		return nil, err
	}
	return view, nil
}

func (run RuntimeContext) GetDelegatedBatch(ctx context.Context, batchRef string, afterSeq int64) (*RuntimeDelegatedBatch, error) {
	return run.readDelegatedBatch(ctx, batchRef, afterSeq, nil)
}

func (run RuntimeContext) WaitDelegatedBatch(ctx context.Context, batchRef string, afterSeq, timeoutMS int64) (*RuntimeDelegatedBatch, error) {
	if timeoutMS < 0 || timeoutMS > 30000 {
		return nil, ErrRuntimeProtocolMismatch
	}
	return run.readDelegatedBatch(ctx, batchRef, afterSeq, &timeoutMS)
}

func (run RuntimeContext) readDelegatedBatch(ctx context.Context, batchRef string, afterSeq int64, timeoutMS *int64) (*RuntimeDelegatedBatch, error) {
	if !run.CanDelegateBatch() {
		return nil, ErrRuntimeFeatureUnavailable
	}
	if !runtimeUUID(batchRef) || afterSeq < 0 || afterSeq > runtimeBatchMaxCursor {
		return nil, ErrRuntimeProtocolMismatch
	}
	if ctx == nil {
		return nil, ErrRuntimeAttemptUnavailable
	}
	action := "get_delegated_batch"
	if timeoutMS != nil {
		action = "wait_delegated_batch"
		remaining := time.Until(run.protected.deadline(ctx)).Milliseconds()
		if remaining <= 0 {
			return nil, context.DeadlineExceeded
		}
		*timeoutMS = min(*timeoutMS, max(0, remaining-200))
	}
	request := runtimeBatchReadRequest{BatchRef: batchRef, AfterSeq: afterSeq, TimeoutMS: timeoutMS}
	view, err := run.protected.exchangeBatch(ctx, action, request, batchRef, afterSeq, run.protected.progress.order(batchRef))
	if err != nil || timeoutMS == nil || *timeoutMS <= 0 {
		return view, err
	}
	return run.protected.advance(ctx, view, afterSeq)
}

func (call *runtimeProtectedCall) exchangeBatch(ctx context.Context, action string, request any, batchRef string, afterSeq int64, slots []string) (*RuntimeDelegatedBatch, error) {
	body := struct {
		Action   string                 `json:"action"`
		Identity RuntimeAttemptIdentity `json:"attempt_identity"`
		Request  any                    `json:"request"`
	}{action, sdkAttemptIdentity(call.attempt.identity), request}
	raw, err := call.exchange(ctx, "delegation-batches", body, true)
	if err != nil {
		return nil, err
	}
	var view RuntimeDelegatedBatch
	if decodeStrictJSON(raw, &view) != nil || !view.valid(raw, batchRef, afterSeq, slots) {
		return nil, ErrRuntimeProtocolMismatch
	}
	if ctx.Err() != nil || call.attachment() == "" {
		return nil, ErrRuntimeAttemptUnavailable
	}
	return &view, nil
}

func (view *RuntimeDelegatedBatch) valid(raw json.RawMessage, batchRef string, afterSeq int64, slots []string) bool {
	if !runtimeExactFields(raw, []string{"batch_ref", "revision", "state", "join", "slots", "pending_stop", "next_seq"}, "events") ||
		!runtimeUUID(view.BatchRef) || batchRef != "" && view.BatchRef != batchRef ||
		view.Revision < 1 || view.NextSeq < 1 || view.NextSeq > runtimeBatchMaxCursor ||
		view.Join != "all" || len(view.Slots) < 2 || len(view.Slots) > 4 || slots != nil && len(view.Slots) != len(slots) {
		return false
	}
	switch view.State {
	case "reserved", "running", "stopping", "succeeded", "failed", "canceled":
	default:
		return false
	}
	var fields struct {
		Slots  []json.RawMessage `json:"slots"`
		Events []json.RawMessage `json:"events"`
	}
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	names := map[string]bool{}
	runs := map[string]bool{}
	allSucceeded := true
	for i, s := range view.Slots {
		if !s.valid(fields.Slots[i]) || names[s.Slot] || slots != nil && slots[i] != s.Slot {
			return false
		}
		names[s.Slot] = true
		if s.RunID != "" {
			if runs[s.RunID] {
				return false
			}
			runs[s.RunID] = true
		}
		allSucceeded = allSucceeded && s.State == "succeeded"
	}
	if view.State == "succeeded" && (!allSucceeded || view.PendingStop) {
		return false
	}
	previous := afterSeq
	for i, e := range view.Events {
		if !runtimeExactFields(fields.Events[i], []string{"seq", "slot", "state"}) ||
			!names[e.Slot] || !runtimeBatchSlotState(e.State) || e.Seq <= previous || e.Seq > view.NextSeq {
			return false
		}
		previous = e.Seq
	}
	return true
}

func (slot RuntimeDelegatedBatchSlot) valid(raw json.RawMessage) bool {
	if !runtimeExactFields(raw, []string{"slot", "state"}, "run_id", "started_at", "finished_at", "output", "error_code") ||
		!runtimeOptionalRef(slot.Slot, 32) || !runtimeBatchSlotState(slot.State) ||
		slot.RunID != "" && !runtimeUUID(slot.RunID) ||
		slot.StartedAt != nil && slot.StartedAt.IsZero() || slot.FinishedAt != nil && slot.FinishedAt.IsZero() ||
		slot.StartedAt != nil && slot.FinishedAt != nil && slot.FinishedAt.Before(*slot.StartedAt) {
		return false
	}
	if slot.State == "succeeded" {
		summary, ok := slot.Output["summary"].(string)
		return ok && len(slot.Output) == 1 && runtimeProtectedText(summary, 16000) && slot.ErrorCode == ""
	}
	if slot.Output != nil {
		return false
	}
	switch slot.State {
	case "failed", "denied", "canceled", "unknown":
		return slot.ErrorCode == "" || slot.ErrorCode == "child_"+slot.State
	default:
		return slot.ErrorCode == ""
	}
}

func runtimeBatchSlotState(state string) bool {
	switch state {
	case "reserved", "admitted", "starting", "running", "unknown", "stop_requested", "succeeded", "failed", "denied", "canceled":
		return true
	}
	return false
}
