package openlinker

import (
	"errors"
	"net/http"
	"time"
)

func runtimeJoinFieldsValid(body RuntimeErrorBody) bool {
	if body.Code != "JOIN_PENDING" {
		return body.ResultID == "" && body.RetryAfterMS == 0 && body.CheckBy == nil
	}
	return body.Retryable && body.Message == "join_pending" && runtimeUUID(body.ResultID) &&
		body.RetryAfterMS > 0 && body.RetryAfterMS <= 60000 && body.CheckBy != nil && !body.CheckBy.IsZero() &&
		len(body.MissingEventRanges) == 0 && body.CurrentRunStatus == "" && body.CurrentDispatchState == ""
}

func (node *RuntimeWorker) deferRuntimeJoin(record AssignmentJournalRecord, resultID string, err error) error {
	var response *Error
	if !errors.As(err, &response) || response.StatusCode != 0 && response.StatusCode != http.StatusConflict {
		return ErrRuntimeProtocolMismatch
	}
	body, ok := response.Details.(RuntimeErrorBody)
	if !ok || body.Code != "JOIN_PENDING" || body.ResultID != resultID || !runtimeJoinFieldsValid(body) {
		return ErrRuntimeProtocolMismatch
	}
	payload, err := node.store.AssignmentPayload(record.Identity.AttemptID)
	if err != nil {
		return err
	}
	offer := RuntimeRunAssignedPayload{AttemptIdentity: sdkAttemptIdentity(record.Identity)}
	metadata := RuntimeJSONMap{}
	if payload.Identity != record.Identity || runtimeDecodeAssignmentMetadata(payload.Metadata, &metadata) != nil {
		return ErrRuntimeProtocolMismatch
	}
	offer.Metadata = metadata
	by := *body.CheckBy
	node.stateMu.Lock()
	defer node.stateMu.Unlock()
	permission, allowed := node.spoolAllowed[record.Identity.AttemptID]
	if !allowed || !permission.result {
		return nil
	}
	scope, err := runtimeProtectedAssignment(offer, node.OptionalFeatures, node.ready)
	if err != nil || scope == nil || scope.role != "parent" || !permission.joinBy.IsZero() && by.After(permission.joinBy) {
		return ErrRuntimeProtocolMismatch
	}
	permission.joinAt = time.Now().Add(time.Duration(body.RetryAfterMS) * time.Millisecond)
	permission.joinBy = by
	node.spoolAllowed[record.Identity.AttemptID] = permission
	return nil
}

func (node *RuntimeWorker) nextSpoolDelay() time.Duration {
	node.stateMu.RLock()
	defer node.stateMu.RUnlock()
	delay := time.Second
	now := time.Now()
	for _, p := range node.spoolAllowed {
		if p.result && !p.joinAt.IsZero() {
			delay = min(delay, p.joinAt.Sub(now))
		}
	}
	return max(time.Millisecond, delay)
}
