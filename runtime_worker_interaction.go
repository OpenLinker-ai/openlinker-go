package openlinker

import (
	"context"
	"errors"
	"time"
)

func (node *RuntimeWorker) interactionReady(ctx context.Context, a *activeRuntimeAttempt) bool {
	return ctx != nil && ctx.Err() == nil && a.ctx.Err() == nil && !a.canceled.Load() && !a.finished.Load() &&
		!a.interactionConflict.Load() && node.activeAttempt(a.identity.AttemptID) == a && a.leaseExpiry().After(time.Now())
}

func (node *RuntimeWorker) requestInteraction(ctx context.Context, a *activeRuntimeAttempt, policy RuntimeInteractionPolicy, request RuntimeInteractionRequest) (result RuntimeInteractionResult, err error) {
	var empty RuntimeInteractionResult
	if !policy.allows(request) {
		return empty, ErrRuntimeInteractionUnsupported
	}
	if !node.interactionReady(ctx, a) {
		return empty, ErrRuntimeInteractionUnavailable
	}
	store, ok := node.store.(interactionStore)
	if !ok {
		return empty, ErrRuntimeInteractionUnsupported
	}
	wire, ok := node.runtimeClient.(runtimeInteractionClient)
	if !ok {
		return empty, ErrRuntimeInteractionUnsupported
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return empty, ErrRuntimeInteractionUnavailable
	}
	if end, bounded := a.ctx.Deadline(); bounded && end.Before(deadline) {
		deadline = end
	}
	if time.Until(deadline) <= 0 {
		return empty, context.DeadlineExceeded
	}
	immutable, err := immutableInteraction(request)
	if err != nil {
		return empty, err
	}
	requestID, err := newRuntimeUUID()
	if err != nil {
		return empty, err
	}
	msg := runtimeInteractionMessage{Action: "submit", RequestID: requestID, AttemptIdentity: sdkAttemptIdentity(a.identity),
		PolicyVersion: policy.Version, Request: &immutable, deadline: deadline}
	if err = store.persistInteraction(a.identity, msg); err != nil {
		if durableRuntimeErrorIsFatal(err) {
			node.reportFatal(err)
		}
		return empty, ErrRuntimeInteractionUnavailable
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	stop := context.AfterFunc(a.ctx, cancel)
	defer func() {
		stop()
		cancel()
		if err != nil && msg.ArgsBinding != "" {
			msg.Action = "abandon"
			msg.attachmentID = node.interactionAttachment()
			abort, release := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
			_, _ = wire.exchangeInteraction(abort, msg)
			release()
		}
		if cleanupErr := store.retireInteraction(a.identity, requestID); cleanupErr != nil {
			if durableRuntimeErrorIsFatal(cleanupErr) {
				node.reportFatal(cleanupErr)
			}
			result, err = empty, ErrRuntimeInteractionUnavailable
		}
	}()
	var receipt RuntimeInteractionResult
	retry := 0
	for {
		if !node.interactionReady(ctx, a) || !time.Now().Before(deadline) {
			return empty, ErrRuntimeInteractionUnavailable
		}
		msg.attachmentID = node.interactionAttachment()
		if msg.Action == "submit" {
			msg.RemainingMS = time.Until(deadline).Milliseconds()
			if msg.RemainingMS <= 0 {
				return empty, context.DeadlineExceeded
			}
		}
		end := time.Now().Add(5 * time.Second)
		if expiry := a.leaseExpiry(); expiry.Before(end) {
			end = expiry
		}
		if deadline.Before(end) {
			end = deadline
		}
		call, release := context.WithDeadline(ctx, end)
		reply, sendErr := wire.exchangeInteraction(call, msg)
		release()
		if sendErr != nil {
			if runtimeErrorCode(sendErr) == "IDEMPOTENCY_KEY_REUSED" {
				a.interactionConflict.Store(true)
				if a.cancel != nil {
					a.cancel()
				}
				return empty, ErrRuntimeInteractionUnavailable
			}
			if errors.Is(sendErr, ErrRuntimeInteractionUnsupported) {
				return empty, sendErr
			}
			changed := msg.attachmentID != node.interactionAttachment()
			if !changed && !retryInteraction(sendErr) {
				return empty, ErrRuntimeInteractionUnavailable
			}
			backoff, stopRetry := context.WithDeadline(ctx, deadline)
			err = node.waitRetry(backoff, retry)
			stopRetry()
			if err != nil {
				return empty, err
			}
			retry++
			continue
		}
		retry = 0
		if reply == nil || reply.RequestID != msg.RequestID || !interactionDigest(reply.ArgsBinding) || reply.Deadline.IsZero() ||
			(msg.ArgsBinding != "" && reply.ArgsBinding != msg.ArgsBinding) {
			return empty, ErrRuntimeProtocolMismatch
		}
		msg.Request = nil
		msg.RemainingMS = 0
		msg.ArgsBinding = reply.ArgsBinding
		if reply.Deadline.Before(deadline) {
			deadline = reply.Deadline
		}
		if !node.interactionReady(ctx, a) || !time.Now().Before(deadline) {
			return empty, ErrRuntimeInteractionUnavailable
		}
		switch reply.Status {
		case "pending":
			if msg.Action == "ack" || reply.Decision != "" || reply.Answer != "" {
				return empty, ErrRuntimeProtocolMismatch
			}
			msg.Action = "wait"
		case "answered":
			if msg.Action == "ack" || !reply.validDecision(immutable.Kind) {
				return empty, ErrRuntimeProtocolMismatch
			}
			receipt = RuntimeInteractionResult{Decision: reply.Decision, Answer: reply.Answer}
			msg.Action = "ack"
		case "delivered", "execution_unknown":
			if msg.Action != "ack" || receipt.Decision != reply.Decision || receipt.Answer != reply.Answer ||
				(reply.Decision == "approve") != (reply.Status == "execution_unknown") {
				return empty, ErrRuntimeProtocolMismatch
			}
			return receipt, nil
		default:
			return empty, ErrRuntimeInteractionUnavailable
		}
	}
}
