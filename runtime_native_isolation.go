package openlinker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

const (
	RuntimeNativeIsolationFeature = "native_isolation.v1"
	RuntimeNativeBindingPrefix    = "native_binding.v1."
)

func nativeReservedName(feature string) string {
	value := strings.ToLower(strings.TrimSpace(feature))
	switch {
	case strings.HasPrefix(value, "native_isolation"):
		return RuntimeNativeIsolationFeature
	case strings.HasPrefix(value, "native_binding"):
		return RuntimeNativeBindingPrefix
	}
	return ""
}

func validNativeBinding(feature string) bool {
	digest, ok := strings.CutPrefix(feature, RuntimeNativeBindingPrefix)
	return ok && len(digest) == 64 && validSHA256Digest(digest) && strings.Trim(digest, "0") != ""
}

func RuntimeNativeIsolationBinding(features []string) (string, bool) {
	var isolated bool
	var token string
	for _, feature := range features {
		switch nativeReservedName(feature) {
		case RuntimeNativeIsolationFeature:
			if isolated || feature != RuntimeNativeIsolationFeature {
				return "", false
			}
			isolated = true
		case RuntimeNativeBindingPrefix:
			if token != "" || !validNativeBinding(feature) {
				return "", false
			}
			token = feature
		}
	}
	if !isolated || token == "" {
		return "", false
	}
	return token, true
}

func runtimeNativeConfiguration(features []string) bool {
	if slices.Contains(features, RuntimeFreshSessionFeature) || slices.Contains(features, RuntimeDelegationReadOnlyFeature) {
		_, ok := RuntimeNativeIsolationBinding(features)
		return ok
	}
	return !slices.ContainsFunc(features, func(feature string) bool { return nativeReservedName(feature) != "" })
}

type nativePermissionKey struct{}

type nativePermission struct {
	worker  *RuntimeWorker
	attempt string
	scope   *runtimeProtection
	action  RuntimeResumeAction
}

func (p nativePermission) current() bool {
	p.worker.stateMu.RLock()
	defer p.worker.stateMu.RUnlock()
	active := p.worker.active[p.attempt]
	if active != nil && (active.lostProtection.Load() || active.canceled.Load()) || !p.scope.permitted(p.worker.ready) {
		return false
	}
	switch p.action {
	case RuntimeActionUploadEvents:
		return p.worker.spoolAllowed[p.attempt].events
	case RuntimeActionUploadResult:
		return p.worker.spoolAllowed[p.attempt].result
	case RuntimeActionContinueExecution:
		return true
	}
	return false
}

func (node *RuntimeWorker) nativeSendContext(id string, p *runtimeProtection, action RuntimeResumeAction) (context.Context, error) {
	if p == nil || p.nativeBinding == "" {
		return node.runtimeCtx, nil
	}
	permission := nativePermission{worker: node, attempt: id, scope: p, action: action}
	if !permission.current() {
		return nil, ErrRuntimeFeatureUnavailable
	}
	return context.WithValue(node.runtimeCtx, nativePermissionKey{}, permission), nil
}

func nativeStatusOnly(result *RuntimeRunResultPayload) bool {
	if result == nil || result.Output != nil || result.Status != "failed" || result.Error == nil || result.Error.RetryableHint {
		return false
	}
	switch result.Error.ErrorCode {
	case runtimeStopUnconfirmedCode:
		return result.Error.Message == "remote execution stop is unconfirmed"
	case "RUNTIME_REQUIRED_FEATURE_MISSING":
		return result.Error.Message == "protected assignment is unavailable" || result.Error.Message == "protected assignment is no longer available"
	}
	return false
}

func (node *RuntimeWorker) nativeSpoolContext(id AttemptIdentity, result *RuntimeRunResultPayload) (context.Context, error) {
	if nativeStatusOnly(result) {
		return node.runtimeCtx, nil
	}
	action := RuntimeActionUploadEvents
	if result != nil {
		action = RuntimeActionUploadResult
	}
	node.stateMu.RLock()
	active := node.active[id.AttemptID]
	ready := node.ready
	var scope *runtimeProtection
	if active != nil && active.identity == id {
		scope = active.protection
	}
	node.stateMu.RUnlock()
	if scope != nil {
		return node.nativeSendContext(id.AttemptID, scope, action)
	}
	payload, err := node.store.AssignmentPayload(id.AttemptID)
	if errors.Is(err, ErrSpoolRecordNotFound) {
		return nil, ErrRuntimeFeatureUnavailable
	}
	if err != nil {
		return nil, err
	}
	if payload.Identity != id {
		return nil, ErrSpoolRecordConflict
	}
	var metadata RuntimeJSONMap
	if runtimeDecodeAssignmentMetadata(payload.Metadata, &metadata) != nil {
		return nil, ErrRuntimeRecordCorrupt
	}
	offer := RuntimeRunAssignedPayload{AttemptIdentity: sdkAttemptIdentity(id), Metadata: metadata}
	if payload.NativeBinding == "" {
		auth, _ := offer.Metadata[runtimeAuthorityMetadataKey].(map[string]any)
		_, fresh := auth["fresh_session"]
		batch, delegated := auth["delegation_batch"]
		declaration, _ := batch.(map[string]any)
		if fresh || delegated && declaration["role"] != "parent" {
			return nil, ErrRuntimeFeatureUnavailable
		}
		return node.runtimeCtx, nil
	}
	if json.Unmarshal(payload.Input, &offer.Input) != nil {
		return nil, ErrRuntimeRecordCorrupt
	}
	scope, err = runtimeProtectedAssignment(offer, node.OptionalFeatures, ready)
	if err != nil || scope == nil || scope.nativeBinding != payload.NativeBinding {
		return nil, ErrRuntimeFeatureUnavailable
	}
	return node.nativeSendContext(id.AttemptID, scope, action)
}
