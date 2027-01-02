package openlinker

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

const (
	RuntimeInteractionFeature            = "interaction.v1"
	RuntimeQuestionFeature               = "interaction.question.v1"
	RuntimeBoundMCPInteractionFeature    = "interaction.bound_mcp.v1"
	RuntimeSandboxToolInteractionFeature = "interaction.sandbox_tool.v1"
	runtimeInteractionMetadataKey        = "_openlinker_interaction"
)

var (
	ErrRuntimeInteractionUnsupported = errors.New("openlinker: interaction not supported")
	ErrRuntimeInteractionUnavailable = errors.New("openlinker: interaction unavailable")
)

type RuntimeInteractionPolicy struct {
	Mode        string `json:"mode"`
	Version     int64  `json:"version"`
	CanWait     bool   `json:"can_wait"`
	Question    bool   `json:"question"`
	BoundMCP    string `json:"bound_mcp"`
	SandboxTool string `json:"sandbox_tool"`
}

type RuntimeInteractionRequest struct {
	Kind          string         `json:"kind"`
	Tool          string         `json:"tool"`
	Environment   string         `json:"environment"`
	Prompt        string         `json:"prompt,omitempty"`
	Arguments     map[string]any `json:"arguments,omitzero"`
	TargetAgentID string         `json:"target_agent_id,omitempty"`
	BindingID     string         `json:"binding_id,omitempty"`
	BindingDigest string         `json:"binding_digest,omitempty"`
	CallKey       string         `json:"call_key,omitempty"`
}

type RuntimeInteractionResult struct {
	Decision string `json:"decision"`
	Answer   string `json:"answer,omitempty"`
}

func (r RuntimeContext) InteractionPolicy() RuntimeInteractionPolicy {
	return r.interactionPolicy
}

func (r RuntimeContext) RequestInteraction(ctx context.Context, request RuntimeInteractionRequest) (RuntimeInteractionResult, error) {
	if r.requestInteraction == nil {
		return RuntimeInteractionResult{}, ErrRuntimeInteractionUnsupported
	}
	return r.requestInteraction(ctx, request)
}

func readInteractionPolicy(metadata RuntimeJSONMap, id RuntimeAttemptIdentity, features []string) (RuntimeInteractionPolicy, error) {
	var empty RuntimeInteractionPolicy
	value, present := metadata[runtimeInteractionMetadataKey]
	delete(metadata, runtimeInteractionMetadataKey)
	if !slices.Contains(features, RuntimeInteractionFeature) {
		authority, _ := metadata[runtimeAuthorityMetadataKey].(map[string]any)
		_, versioned := authority["interaction_policy_version"]
		if present || versioned {
			return empty, ErrRuntimeProtocolMismatch
		}
		return empty, nil
	}
	fields, ok := value.(map[string]any)
	if !ok || len(fields) != 9 {
		return empty, ErrRuntimeProtocolMismatch
	}
	for _, key := range []string{"mode", "version", "can_wait", "question", "bound_mcp", "sandbox_tool", "run_id", "attempt_id", "fencing_token"} {
		if fields[key] == nil {
			return empty, ErrRuntimeProtocolMismatch
		}
	}
	var wire struct {
		RuntimeInteractionPolicy
		RunID        string `json:"run_id"`
		AttemptID    string `json:"attempt_id"`
		FencingToken int64  `json:"fencing_token"`
	}
	data, err := json.Marshal(fields)
	if err != nil || json.Unmarshal(data, &wire) != nil || wire.RunID != id.RunID || wire.AttemptID != id.AttemptID || wire.FencingToken != id.FencingToken {
		return empty, ErrRuntimeProtocolMismatch
	}
	p := wire.RuntimeInteractionPolicy
	var authority runtimeAuthorityWire
	if raw, exists := metadata[runtimeAuthorityMetadataKey]; exists {
		encoded, err := json.Marshal(raw)
		if err != nil || decodeStrictJSON(encoded, &authority) != nil {
			return empty, ErrRuntimeProtocolMismatch
		}
	}
	switch p.Mode {
	case "fixed":
		if authority.InteractionPolicyVersion != nil || p.Version != 0 || p.CanWait || p.Question || p.BoundMCP != "fixed" || p.SandboxTool != "fixed" {
			return empty, ErrRuntimeProtocolMismatch
		}
	case "configured":
		if authority.Source != "core" || !validRuntimePrincipalScopeID(authority.PrincipalScopeID) || authority.ExecutionProfile != "standard" ||
			authority.InteractionPolicyVersion == nil || *authority.InteractionPolicyVersion != p.Version || validateRuntimeAuthorityWire(&authority) != nil {
			return empty, ErrRuntimeProtocolMismatch
		}
		if p.Version < 1 || (p.Question && !slices.Contains(features, RuntimeQuestionFeature)) {
			return empty, ErrRuntimeProtocolMismatch
		}
		if p.BoundMCP != "fixed" && ((p.BoundMCP != "ask" && p.BoundMCP != "deny") || !slices.Contains(features, RuntimeBoundMCPInteractionFeature) ||
			!slices.Contains(features, RuntimeDelegatedRunReadFeature) || !slices.Contains(features, "mcp_bindings.v1")) {
			return empty, ErrRuntimeProtocolMismatch
		}
		if p.SandboxTool != "fixed" && ((p.SandboxTool != "ask" && p.SandboxTool != "deny" && p.SandboxTool != "auto") || !slices.Contains(features, RuntimeSandboxToolInteractionFeature)) {
			return empty, ErrRuntimeProtocolMismatch
		}
	default:
		return empty, ErrRuntimeProtocolMismatch
	}
	return p, nil
}

func interactionDigest(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (p RuntimeInteractionPolicy) allows(r RuntimeInteractionRequest) bool {
	if !p.CanWait || p.Version < 1 {
		return false
	}
	bound := r.TargetAgentID != "" || r.BindingID != "" || r.BindingDigest != "" || r.CallKey != ""
	if r.Kind == "question" {
		return p.Question && r.Tool == "ask_user" && r.Environment == "sandbox" && strings.TrimSpace(r.Prompt) != "" && len(r.Prompt) <= 8192 && r.Arguments == nil && !bound
	}
	if r.Kind != "approval" || r.Tool == "" || len(r.Tool) > 128 || r.Arguments == nil || r.Prompt != "" {
		return false
	}
	switch r.Environment {
	case "sandbox":
		return !bound && p.SandboxTool == "ask"
	case "owner_credentials":
		return p.BoundMCP == "ask" && validRuntimeUUID(r.TargetAgentID) && validRuntimeUUID(r.BindingID) && interactionDigest(r.BindingDigest) && strings.TrimSpace(r.CallKey) != "" && len(r.CallKey) <= 200
	}
	return false
}

type runtimeInteractionMessage struct {
	Action          string                     `json:"action"`
	AttemptIdentity RuntimeAttemptIdentity     `json:"attempt_identity"`
	RequestID       string                     `json:"request_id"`
	PolicyVersion   int64                      `json:"policy_version"`
	RemainingMS     int64                      `json:"remaining_ms,omitempty"`
	Request         *RuntimeInteractionRequest `json:"request,omitempty"`
	ArgsBinding     string                     `json:"args_binding,omitempty"`
	attachmentID    string
	deadline        time.Time
}

type runtimeInteractionReply struct {
	RequestID   string    `json:"request_id"`
	ArgsBinding string    `json:"args_binding"`
	Deadline    time.Time `json:"deadline"`
	Status      string    `json:"status"`
	Decision    string    `json:"decision,omitempty"`
	Answer      string    `json:"answer,omitempty"`
}

func (r runtimeInteractionReply) validDecision(kind string) bool {
	switch r.Decision {
	case "deny":
		return r.Answer == ""
	case "approve":
		return kind == "approval" && r.Answer == ""
	case "answer":
		return kind == "question" && len(r.Answer) <= 8192 && strings.TrimSpace(r.Answer) != ""
	}
	return false
}

func immutableInteraction(r RuntimeInteractionRequest) (RuntimeInteractionRequest, error) {
	raw, err := json.Marshal(r)
	if err != nil || len(raw) > 63<<10 {
		return RuntimeInteractionRequest{}, ErrRuntimeInteractionUnavailable
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var immutable RuntimeInteractionRequest
	if err = dec.Decode(&immutable); err != nil {
		return RuntimeInteractionRequest{}, ErrRuntimeInteractionUnavailable
	}
	return immutable, nil
}

func (node *RuntimeWorker) validateInteractionFeatures(features []string) error {
	bound := slices.Contains(features, RuntimeBoundMCPInteractionFeature)
	if !slices.Contains(features, RuntimeInteractionFeature) {
		if bound || slices.Contains(features, RuntimeQuestionFeature) || slices.Contains(features, RuntimeSandboxToolInteractionFeature) {
			return ErrRuntimeInteractionUnsupported
		}
		return nil
	}
	if bound && (!slices.Contains(features, RuntimeDelegatedRunReadFeature) || !slices.Contains(features, "mcp_bindings.v1")) {
		return ErrRuntimeInteractionUnsupported
	}
	if _, ok := node.Store.(interactionStore); node.Store != nil && !ok {
		return ErrRuntimeInteractionUnsupported
	}
	if _, ok := node.runtimeClient.(runtimeInteractionClient); node.runtimeClient != nil && !ok {
		return ErrRuntimeInteractionUnsupported
	}
	return nil
}
