package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
)

type runtimeBatchProgress struct {
	mu       sync.Mutex
	ref      string
	body     json.RawMessage
	slots    []string
	revision int64
	pending  *runtimeBatchSubmission
	closed   bool
}

type runtimeBatchSubmission struct {
	done        chan struct{}
	err         error
	interrupted bool
}

func (p *runtimeBatchProgress) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.body = nil
	p.slots = nil
}

func batchNeedsInput(view *RuntimeDelegatedBatch, reserved bool) bool {
	if view.PendingStop || view.State != "reserved" && view.State != "running" {
		return false
	}
	for _, slot := range view.Slots {
		if slot.RunID == "" && (slot.State == "admitted" || reserved && slot.State == "reserved") {
			return true
		}
	}
	return false
}

func (p *runtimeBatchProgress) retain(view *RuntimeDelegatedBatch, body json.RawMessage, slots []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrRuntimeAttemptUnavailable
	}
	if p.ref != "" && (p.ref != view.BatchRef || !slices.Equal(p.slots, slots) || p.body != nil && !bytes.Equal(p.body, body)) {
		return ErrRuntimeProtocolMismatch
	}
	if view.Revision < p.revision {
		return nil
	}
	p.ref = view.BatchRef
	p.slots = slots
	p.revision = view.Revision
	p.body = nil
	if batchNeedsInput(view, true) {
		p.body = body
	}
	return nil
}

func (p *runtimeBatchProgress) order(ref string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ref != ref {
		return nil
	}
	return p.slots
}

func (call *runtimeProtectedCall) advance(ctx context.Context, view *RuntimeDelegatedBatch, after int64) (*RuntimeDelegatedBatch, error) {
	p := &call.progress
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrRuntimeAttemptUnavailable
		}
		if p.ref != view.BatchRef {
			p.mu.Unlock()
			return view, nil
		}
		if !batchNeedsInput(view, view.NextSeq > after) {
			if view.Revision >= p.revision && !batchNeedsInput(view, true) {
				p.body = nil
				p.revision = view.Revision
			}
			p.mu.Unlock()
			return view, nil
		}
		slots := p.slots
		body := p.body
		flight := p.pending
		submit := flight == nil && body != nil && view.Revision >= p.revision
		if submit {
			flight = &runtimeBatchSubmission{done: make(chan struct{})}
			p.pending = flight
		}
		p.mu.Unlock()
		if submit {
			current, err := call.exchangeBatch(ctx, "delegate_batch", body, view.BatchRef, 0, slots)
			if err == nil {
				err = p.retain(current, body, slots)
			}
			p.mu.Lock()
			flight.err = err
			flight.interrupted = ctx.Err() != nil && errors.Is(err, ctx.Err())
			p.pending = nil
			close(flight.done)
			p.mu.Unlock()
		} else if flight != nil {
			select {
			case <-flight.done:
			case <-call.handler.Done():
				return nil, ErrRuntimeAttemptUnavailable
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if flight != nil && flight.err != nil && (submit || !flight.interrupted) {
			return nil, flight.err
		}
		req := runtimeBatchReadRequest{BatchRef: view.BatchRef, AfterSeq: after}
		fresh, err := call.exchangeBatch(ctx, "get_delegated_batch", req, view.BatchRef, after, slots)
		if err != nil || flight == nil || !flight.interrupted {
			return fresh, err
		}
		view = fresh
	}
}
