package openlinker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const (
	RuntimeFreshSessionFeature          = "fresh_session.v1"
	RuntimeReadOnlyInputFeature         = "readonly_input.v1"
	RuntimeDelegationBatchFeature       = "delegation_batch.v1"
	RuntimeDelegationJoinPendingFeature = "delegation_join_pending.v1"
	RuntimeDelegationReadOnlyFeature    = "delegation_readonly.v1"
	RuntimeDelegationParentFeature      = "delegation_parent.v1"
)

const runtimeStopUnconfirmedCode = "STOP_UNCONFIRMED"

var (
	ErrRuntimeStopUnconfirmed    = errors.New("openlinker: remote execution stop is unconfirmed")
	ErrRuntimeFeatureUnavailable = errors.New("openlinker: required Runtime features are unavailable")
	ErrRuntimeAttemptUnavailable = errors.New("openlinker: protected Runtime attempt is unavailable")
)

type runtimeProtection struct {
	fresh         *RuntimeFreshSession
	role          string
	features      []string
	nativeBinding string
}

type runtimeProtectionIdentity struct {
	RunID        string `json:"run_id"`
	AttemptID    string `json:"attempt_id"`
	FencingToken int64  `json:"fencing_token"`
}

type runtimeProtectedCall struct {
	worker     *RuntimeWorker
	attempt    *activeRuntimeAttempt
	handler    context.Context
	protection *runtimeProtection
	progress   runtimeBatchProgress
	stage      atomic.Uint32
}

func runtimeProtectedText(value string, maximum int) bool {
	return runtimeText(value, maximum) && !strings.ContainsRune(value, 0)
}

func validateRuntimeProtectionFeatures(features []string) error {
	has := func(feature string) bool { return slices.Contains(features, feature) }
	batch, join := has(RuntimeDelegationBatchFeature), has(RuntimeDelegationJoinPendingFeature)
	if batch != join || batch && !has(RuntimeDelegatedRunReadFeature) ||
		(has(RuntimeDelegationReadOnlyFeature) || has(RuntimeDelegationParentFeature)) && !batch ||
		has(RuntimeReadOnlyInputFeature) && !has(RuntimeFreshSessionFeature) || !runtimeNativeConfiguration(features) {
		return ErrRuntimeFeatureUnavailable
	}
	return nil
}

func runtimeProtectedAssignment(offer RuntimeRunAssignedPayload, features []string, ready *RuntimeReadyPayload) (*runtimeProtection, error) {
	value, found := offer.Metadata[runtimeAuthorityMetadataKey]
	if !found {
		return nil, nil
	}
	auth, ok := value.(map[string]any)
	if !ok {
		return nil, nil
	}
	_, fresh := auth["fresh_session"]
	_, batch := auth["delegation_batch"]
	for key := range auth {
		if (strings.EqualFold(key, "fresh_session") && key != "fresh_session") ||
			(strings.EqualFold(key, "delegation_batch") && key != "delegation_batch") {
			return nil, ErrRuntimeProtocolMismatch
		}
	}
	if !fresh && !batch {
		return nil, nil
	}
	_, interactive := offer.Metadata[runtimeInteractionMetadataKey]
	if fresh && batch || interactive || validateRuntimeAttemptIdentity(offer.AttemptIdentity) != nil {
		return nil, ErrRuntimeProtocolMismatch
	}
	raw, err := json.Marshal(auth)
	var wire runtimeAuthorityWire
	if err != nil || decodeStrictJSON(raw, &wire) != nil ||
		!runtimeExactFields(raw, []string{"source", "principal_scope_id", "execution_profile"}, "fresh_session", "delegation_batch") ||
		wire.Source != "core" || wire.ExecutionProfile != "standard" || !validRuntimePrincipalScopeID(wire.PrincipalScopeID) ||
		validateRuntimeAuthorityWire(&wire) != nil {
		return nil, ErrRuntimeProtocolMismatch
	}
	protection := &runtimeProtection{}
	var binding runtimeProtectionIdentity
	if fresh {
		var scope struct {
			runtimeProtectionIdentity
			RuntimeFreshSession
		}
		if decodeStrictJSON(wire.FreshSession, &scope) != nil || !validRuntimeFreshSession(wire.FreshSession, scope.RuntimeFreshSession, offer.Input) {
			return nil, ErrRuntimeProtocolMismatch
		}
		binding = scope.runtimeProtectionIdentity
		protection.fresh = &scope.RuntimeFreshSession
		protection.features = []string{RuntimeFreshSessionFeature}
		if len(scope.Inputs) > 0 {
			protection.features = append(protection.features, RuntimeReadOnlyInputFeature)
		}
	} else {
		var scope struct {
			runtimeProtectionIdentity
			Role          string `json:"role"`
			PolicyVersion int64  `json:"policy_version"`
		}
		if !runtimeExactFields(wire.DelegationBatch, []string{"role", "policy_version", "run_id", "attempt_id", "fencing_token"}) ||
			decodeStrictJSON(wire.DelegationBatch, &scope) != nil || scope.PolicyVersion != 1 ||
			(scope.Role != "parent" && scope.Role != "child") {
			return nil, ErrRuntimeProtocolMismatch
		}
		binding = scope.runtimeProtectionIdentity
		protection.role = scope.Role
		protection.features = []string{RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature}
		if scope.Role == "child" {
			protection.features = append(protection.features, RuntimeDelegationReadOnlyFeature)
		} else if slices.Contains(features, RuntimeDelegationReadOnlyFeature) || ready != nil && slices.Contains(ready.Features, RuntimeDelegationReadOnlyFeature) {
			protection.features = append(protection.features, RuntimeDelegationReadOnlyFeature, RuntimeDelegationParentFeature)
		}
	}
	id := offer.AttemptIdentity
	if binding.RunID != id.RunID || binding.AttemptID != id.AttemptID || binding.FencingToken != id.FencingToken {
		return nil, ErrRuntimeProtocolMismatch
	}
	if fresh || protection.role == "child" {
		token, ok := RuntimeNativeIsolationBinding(features)
		if !ok {
			return nil, ErrRuntimeFeatureUnavailable
		}
		protection.nativeBinding = token
	}
	if !hasRuntimeFeatures(features, protection.features) || !protection.permitted(ready) {
		return nil, ErrRuntimeFeatureUnavailable
	}
	return protection, nil
}

func (p *runtimeProtection) permitted(ready *RuntimeReadyPayload) bool {
	if ready == nil || !runtimeUUID(ready.AttachmentID) || !hasRuntimeFeatures(ready.Features, p.features) {
		return false
	}
	if p.nativeBinding == "" {
		return p.fresh == nil && p.role != "child"
	}
	token, ok := RuntimeNativeIsolationBinding(ready.Features)
	return ok && token == p.nativeBinding
}

func (node *RuntimeWorker) setRuntimeReady(ready *RuntimeReadyPayload) {
	node.updateRuntimeReady(ready, false)
}

func (node *RuntimeWorker) updateRuntimeReady(ready *RuntimeReadyPayload, heartbeat bool) {
	var lost []*activeRuntimeAttempt
	node.stateMu.Lock()
	if heartbeat && (node.ready == nil || ready == nil || node.ready.AttachmentID != ready.AttachmentID) {
		node.stateMu.Unlock()
		return
	}
	if ready != nil {
		snapshot := *ready
		snapshot.Features = slices.Clone(ready.Features)
		ready = &snapshot
	}
	node.ready = ready
	for _, a := range node.active {
		if a.protection != nil && !a.protection.permitted(ready) && !a.lostProtection.Swap(true) {
			lost = append(lost, a)
		}
	}
	node.stateMu.Unlock()
	for _, a := range lost {
		a.cancel()
	}
}

func (node *RuntimeWorker) bindRuntimeProtection(attempt *activeRuntimeAttempt, input, metadata RuntimeJSONMap) (*runtimeProtection, error) {
	offer := RuntimeRunAssignedPayload{AttemptIdentity: sdkAttemptIdentity(attempt.identity), Input: input, Metadata: metadata}
	node.stateMu.RLock()
	ready := node.ready
	node.stateMu.RUnlock()
	protection, err := runtimeProtectedAssignment(offer, node.OptionalFeatures, ready)
	if protection == nil && attempt.payload.NativeBinding != "" || protection != nil && protection.nativeBinding != attempt.payload.NativeBinding {
		return nil, ErrRuntimeFeatureUnavailable
	}
	if err != nil || protection == nil {
		return nil, err
	}
	node.stateMu.Lock()
	defer node.stateMu.Unlock()
	if node.active[attempt.identity.AttemptID] != attempt || !protection.permitted(node.ready) ||
		!attempt.leaseExpiry().After(time.Now()) || attempt.ctx.Err() != nil {
		return nil, ErrRuntimeAttemptUnavailable
	}
	attempt.protection = protection
	return protection, nil
}

func (call *runtimeProtectedCall) attachment() string {
	if call == nil || call.handler.Err() != nil {
		return ""
	}
	a := call.attempt
	if a.finished.Load() || a.canceled.Load() || a.lostProtection.Load() || a.ctx.Err() != nil ||
		!a.leaseExpiry().After(time.Now()) {
		return ""
	}
	node := call.worker
	node.stateMu.RLock()
	defer node.stateMu.RUnlock()
	if node.active[a.identity.AttemptID] != a || !call.protection.permitted(node.ready) {
		return ""
	}
	return node.ready.AttachmentID
}

func (node *RuntimeWorker) unconfirmedDurableStop(record AssignmentJournalRecord) bool {
	if record.State != AssignmentStateStarted && record.State != AssignmentStateFinished && record.State != AssignmentStateRevoked {
		return false
	}
	id := record.Identity.AttemptID
	payload, err := node.store.AssignmentPayload(id)
	if err != nil || payload.Identity != record.Identity {
		return true
	}
	if record.ResultID != "" {
		spool, err := node.store.PendingResult(id)
		var result RuntimeRunResultPayload
		if err != nil || spool.ResultID != record.ResultID || spool.Identity != record.Identity {
			return true
		}
		if decodeStrictJSON(spool.Payload, &result) == nil && result.ResultID == record.ResultID &&
			result.AttemptIdentity == sdkAttemptIdentity(record.Identity) && result.Status == spool.Status &&
			result.FinalClientEventSeq == spool.FinalClientEventSeq {
			return result.Error != nil && result.Error.ErrorCode == runtimeStopUnconfirmedCode
		}
	}
	var metadata map[string]json.RawMessage
	if json.Unmarshal(payload.Metadata, &metadata) != nil {
		return true
	}
	raw, ok := metadata[runtimeAuthorityMetadataKey]
	if !ok {
		return false
	}
	var authority runtimeAuthorityWire
	return json.Unmarshal(raw, &authority) != nil || len(authority.FreshSession) > 0 || len(authority.DelegationBatch) > 0
}
