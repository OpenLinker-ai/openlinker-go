package openlinker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

type runtimeInteractionClient interface {
	exchangeInteraction(context.Context, runtimeInteractionMessage) (*runtimeInteractionReply, error)
}

func (r *Runtime) exchangeInteraction(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
	if r == nil || r.client == nil {
		return nil, ErrRuntimeInteractionUnsupported
	}
	var reply runtimeInteractionReply
	path := runtimeRunPath(m.AttemptIdentity.RunID, "interactions")
	if m.Action == "submit" {
		m.RemainingMS = time.Until(m.deadline).Milliseconds()
		if m.RemainingMS <= 0 {
			return nil, context.DeadlineExceeded
		}
	}
	var err error
	if m.attachmentID != "" {
		_, err = r.doRuntimeWithAttachment(ctx, http.MethodPost, path, nil, m, &reply, m.attachmentID)
	} else {
		_, err = r.doRuntime(ctx, http.MethodPost, path, nil, m, &reply)
	}
	if err != nil {
		return nil, err
	}
	return &reply, nil
}

func (r *RuntimeWebSocket) exchangeInteraction(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
	if r == nil {
		return nil, ErrRuntimeInteractionUnsupported
	}
	m.attachmentID = r.ready.AttachmentID
	return r.runtime.exchangeInteraction(ctx, m)
}

func (c *switchingRuntimeClient) exchangeInteraction(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
	active, callCtx, done, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	client := c.callRuntimeClient()
	if client == nil {
		return nil, ErrRuntimeTransportSwitching
	}
	wire, ok := client.(runtimeInteractionClient)
	if !ok {
		return nil, ErrRuntimeInteractionUnsupported
	}
	reply, err := wire.exchangeInteraction(callCtx, m)
	if ctx.Err() == nil && callCtx.Err() != nil {
		return nil, ErrRuntimeTransportSwitching
	}
	if ws, ok := active.(RuntimeDuplexClient); ok {
		select {
		case <-ws.Done():
			return nil, ErrRuntimeTransportSwitching
		default:
		}
	}
	return reply, err
}

func (c *policyRecoveringRuntimeClient) exchangeInteraction(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
	value, err := c.call(ctx, func() (any, error) {
		m.attachmentID = c.node.interactionAttachment()
		if m.Action == "submit" {
			m.RemainingMS = time.Until(m.deadline).Milliseconds()
			if m.RemainingMS <= 0 {
				return nil, context.DeadlineExceeded
			}
		}
		return c.transport.exchangeInteraction(ctx, m)
	})
	if value == nil {
		return nil, err
	}
	return value.(*runtimeInteractionReply), err
}

func (node *RuntimeWorker) interactionAttachment() string {
	node.stateMu.RLock()
	defer node.stateMu.RUnlock()
	if node.ready == nil {
		return ""
	}
	return node.ready.AttachmentID
}

func retryInteraction(err error) bool {
	if runtimeErrorIsPermanent(err) {
		return false
	}
	var status *Error
	if errors.As(err, &status) {
		return status.StatusCode >= 500 || status.StatusCode == http.StatusTooManyRequests || status.StatusCode == http.StatusRequestTimeout
	}
	var network net.Error
	return errors.Is(err, ErrRuntimeTransportSwitching) || errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
