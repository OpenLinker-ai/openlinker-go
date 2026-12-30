package openlinker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

type runtimeProtectedClient interface {
	exchangeProtected(context.Context, runtimeProtectedMessage) (json.RawMessage, error)
}

type runtimeSingleUseBody struct{}

type runtimeProtectedMessage struct {
	path       string
	body       json.RawMessage
	attachment string
	call       *runtimeProtectedCall
	replay     bool
}

func (call *runtimeProtectedCall) deadline(ctx context.Context) time.Time {
	deadline := call.attempt.leaseExpiry()
	for _, source := range []context.Context{ctx, call.handler} {
		if d, ok := source.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
	}
	limit := time.Now().Add(35 * time.Second)
	if limit.Before(deadline) {
		return limit
	}
	return deadline
}

func (call *runtimeProtectedCall) exchange(ctx context.Context, action string, body any, replay bool) (json.RawMessage, error) {
	if ctx == nil || call.attachment() == "" {
		return nil, ErrRuntimeAttemptUnavailable
	}
	client, ok := call.worker.runtimeClient.(runtimeProtectedClient)
	if !ok {
		return nil, ErrRuntimeFeatureUnavailable
	}
	raw, err := json.Marshal(body)
	if err != nil || int64(len(raw)) > RuntimeMaxMessageBytes {
		return nil, ErrRuntimeProtocolMismatch
	}
	ctx, cancel := context.WithDeadline(ctx, call.deadline(ctx))
	stop := context.AfterFunc(call.handler, cancel)
	defer func() { stop(); cancel() }()
	msg := runtimeProtectedMessage{path: runtimeRunPath(call.attempt.identity.RunID, action), body: raw, call: call, replay: replay}
	for retry := 0; ; retry++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		msg.attachment = call.attachment()
		if msg.attachment == "" {
			return nil, ErrRuntimeAttemptUnavailable
		}
		result, err := client.exchangeProtected(ctx, msg)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil {
			if runtimeUniqueJSON(result) != nil {
				return nil, ErrRuntimeProtocolMismatch
			}
			if ctx.Err() != nil || call.attachment() == "" {
				return nil, ErrRuntimeAttemptUnavailable
			}
			return result, nil
		}
		if !replay || !retryInteraction(err) {
			var status *Error
			if errors.As(err, &status) {
				return nil, &Error{StatusCode: status.StatusCode, Code: status.Code, Message: "protected Runtime request rejected"}
			}
			if errors.Is(err, ErrRuntimeProtocolMismatch) {
				return nil, ErrRuntimeProtocolMismatch
			}
			return nil, ErrRuntimeAttemptUnavailable
		}
		if err := call.worker.waitRetry(ctx, retry); err != nil {
			return nil, err
		}
	}
}

func (r *Runtime) exchangeProtected(ctx context.Context, m runtimeProtectedMessage) (json.RawMessage, error) {
	if r == nil || r.client == nil {
		return nil, ErrRuntimeFeatureUnavailable
	}
	r.attachmentMu.RLock()
	current := r.attachmentID
	r.attachmentMu.RUnlock()
	if current != m.attachment {
		return nil, ErrRuntimeTransportSwitching
	}
	return r.postProtected(ctx, m)
}

func (r *Runtime) postProtected(ctx context.Context, m runtimeProtectedMessage) (json.RawMessage, error) {
	if m.call.attachment() != m.attachment {
		return nil, ErrRuntimeTransportSwitching
	}
	var raw json.RawMessage
	if !m.replay {
		ctx = context.WithValue(ctx, runtimeSingleUseBody{}, true)
	}
	status, err := r.doRuntimeWithAttachment(ctx, http.MethodPost, m.path, nil, m.body, &raw, m.attachment)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, ErrRuntimeProtocolMismatch
	}
	if m.call.attachment() != m.attachment {
		return nil, ErrRuntimeTransportSwitching
	}
	return raw, nil
}

func (ws *RuntimeWebSocket) exchangeProtected(ctx context.Context, m runtimeProtectedMessage) (json.RawMessage, error) {
	if ws == nil || ws.runtime == nil || ws.ready.AttachmentID != m.attachment || ws.ctx.Err() != nil {
		return nil, ErrRuntimeTransportSwitching
	}
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ws.ctx, cancel)
	defer func() { stop(); cancel() }()
	result, err := ws.runtime.postProtected(child, m)
	if ws.ctx.Err() != nil {
		return nil, ErrRuntimeTransportSwitching
	}
	return result, err
}

func (c *switchingRuntimeClient) exchangeProtected(ctx context.Context, m runtimeProtectedMessage) (json.RawMessage, error) {
	active, callCtx, done, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	client, ok := active.(runtimeProtectedClient)
	if !ok {
		return nil, ErrRuntimeFeatureUnavailable
	}
	reply, err := client.exchangeProtected(callCtx, m)
	if callCtx.Err() != nil && ctx.Err() == nil {
		return nil, ErrRuntimeTransportSwitching
	}
	return reply, err
}

func (c *policyRecoveringRuntimeClient) exchangeProtected(ctx context.Context, m runtimeProtectedMessage) (json.RawMessage, error) {
	first := true
	result, err := c.call(ctx, func() (any, error) {
		if !first {
			if !m.replay {
				return nil, ErrRuntimeAttemptUnavailable
			}
			m.attachment = m.call.attachment()
			if m.attachment == "" {
				return nil, ErrRuntimeAttemptUnavailable
			}
		}
		first = false
		return c.transport.exchangeProtected(ctx, m)
	})
	if err != nil {
		return nil, err
	}
	return result.(json.RawMessage), nil
}
