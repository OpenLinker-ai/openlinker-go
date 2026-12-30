package openlinker

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
)

const (
	runtimeSessionInitial uint32 = iota
	runtimeSessionConfirming
	runtimeSessionStarted
	runtimeSessionReceiving
	runtimeSessionVerified
)

type RuntimeFreshSession struct {
	RootRef       string                  `json:"root_ref"`
	IsolationRef  string                  `json:"isolation_ref"`
	AudienceRef   string                  `json:"audience_ref"`
	TurnRef       string                  `json:"turn_ref"`
	PolicyVersion int64                   `json:"policy_version"`
	History       []RuntimeSessionMessage `json:"history,omitempty"`
	Inputs        []RuntimeReadOnlyInput  `json:"inputs,omitempty"`
}

type RuntimeSessionMessage struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

type RuntimeReadOnlyInput struct {
	Index     int    `json:"index"`
	InputRef  string `json:"input_ref"`
	MediaType string `json:"media_type"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

func runtimeOptionalRef(s string, limit int) bool {
	if s == "" || len(s) > limit {
		return false
	}
	for _, c := range s {
		if c != '-' && c != '_' && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

func validRuntimeFreshSession(raw json.RawMessage, s RuntimeFreshSession, input map[string]any) bool {
	if !runtimeExactFields(raw, []string{"run_id", "attempt_id", "fencing_token", "root_ref", "isolation_ref", "audience_ref", "turn_ref", "policy_version"}, "inputs", "history") ||
		s.PolicyVersion < 1 || len(s.History) > 20 || len(s.History)%2 != 0 || len(s.Inputs) > 4 || len(s.Inputs) == 1 {
		return false
	}
	for _, ref := range []string{s.RootRef, s.IsolationRef, s.AudienceRef, s.TurnRef} {
		if !runtimeOptionalRef(ref, 128) {
			return false
		}
	}
	var items struct {
		Inputs  []json.RawMessage `json:"inputs"`
		History []json.RawMessage `json:"history"`
	}
	if json.Unmarshal(raw, &items) != nil {
		return false
	}
	historyBytes := 0
	for i, m := range s.History {
		historyBytes += len(m.Text)
		if !runtimeExactFields(items.History[i], []string{"role", "text"}) || historyBytes > 64<<10 ||
			!runtimeProtectedText(m.Text, 4000) || i%2 == 0 && m.Role != "user" || i%2 == 1 && m.Role != "assistant" {
			return false
		}
	}
	if len(s.Inputs) == 0 {
		message, ok := input["message"].(string)
		return ok && len(input) == 1 && runtimeProtectedText(message, 4000)
	}
	if len(input) != 0 {
		return false
	}
	seen := make(map[string]bool, len(s.Inputs))
	var total int64
	for i, in := range s.Inputs {
		if !runtimeExactFields(items.Inputs[i], []string{"index", "input_ref", "media_type", "size_bytes", "sha256"}) ||
			in.Index != i || !runtimeOptionalRef(in.InputRef, 128) || seen[in.InputRef] ||
			in.SizeBytes <= 0 || !validSHA256Digest(in.SHA256) {
			return false
		}
		seen[in.InputRef] = true
		if i == 0 {
			if in.MediaType != "text/plain" || in.SizeBytes > 4*4000 {
				return false
			}
			continue
		}
		if in.MediaType != "text/plain" && in.MediaType != "image/png" || in.SizeBytes > (10<<20)-total {
			return false
		}
		total += in.SizeBytes
	}
	return true
}

func (run RuntimeContext) FreshSession() *RuntimeFreshSession {
	call := run.protected
	if call == nil || call.protection.fresh == nil {
		return nil
	}
	s := *call.protection.fresh
	s.Inputs = slices.Clone(s.Inputs)
	s.History = slices.Clone(s.History)
	return &s
}

func (call *runtimeProtectedCall) evidenceComplete() bool {
	session := call.protection.fresh
	if session == nil {
		return true
	}
	if len(session.Inputs) == 0 {
		return call.stage.Load() == runtimeSessionStarted
	}
	return call.stage.Load() == runtimeSessionVerified
}

func (run RuntimeContext) ConfirmSessionStart(ctx context.Context, sessionSHA256, channel string) error {
	call := run.protected
	if call == nil || call.protection.fresh == nil {
		return ErrRuntimeFeatureUnavailable
	}
	if !validSHA256Digest(sessionSHA256) || !runtimeOptionalRef(channel, 64) {
		return ErrRuntimeProtocolMismatch
	}
	if ctx == nil || ctx.Err() != nil || call.attachment() == "" || !call.stage.CompareAndSwap(runtimeSessionInitial, runtimeSessionConfirming) {
		return ErrRuntimeAttemptUnavailable
	}
	request := struct {
		Identity      RuntimeAttemptIdentity `json:"attempt_identity"`
		PolicyVersion int64                  `json:"policy_version"`
		SHA256        string                 `json:"session_sha256"`
		Channel       string                 `json:"channel"`
	}{sdkAttemptIdentity(call.attempt.identity), call.protection.fresh.PolicyVersion, sessionSHA256, channel}
	raw, err := call.exchange(ctx, "session-start", request, true)
	if err != nil {
		return err
	}
	var reply struct {
		Accepted bool `json:"accepted"`
	}
	if !runtimeExactFields(raw, []string{"accepted"}) || json.Unmarshal(raw, &reply) != nil || !reply.Accepted {
		return ErrRuntimeProtocolMismatch
	}
	if ctx.Err() != nil || call.attachment() == "" {
		return ErrRuntimeAttemptUnavailable
	}
	call.stage.Store(runtimeSessionStarted)
	return nil
}

type runtimeInputRange struct {
	Action   string `json:"action"`
	InputRef string `json:"input_ref"`
	Index    int    `json:"index"`
	Offset   int64  `json:"offset"`
	Length   int64  `json:"length"`
	SHA256   string `json:"sha256,omitempty"`
}

func (call *runtimeProtectedCall) exchangeRange(ctx context.Context, r runtimeInputRange) ([]byte, error) {
	request := struct {
		Identity RuntimeAttemptIdentity `json:"attempt_identity"`
		runtimeInputRange
	}{sdkAttemptIdentity(call.attempt.identity), r}
	raw, err := call.exchange(ctx, "readonly-inputs", request, r.Action != "read")
	if err != nil {
		return nil, err
	}
	var reply struct {
		runtimeInputRange
		Data string `json:"data"`
	}
	keys := []string{"action", "input_ref", "index", "offset", "length"}
	if r.Action != "verify" {
		keys = append(keys, "sha256")
	}
	if r.Action == "read" {
		keys = append(keys, "data")
	}
	if !runtimeExactFields(raw, keys) || json.Unmarshal(raw, &reply) != nil {
		return nil, ErrRuntimeProtocolMismatch
	}
	var data []byte
	if r.Action == "read" {
		if len(reply.Data) != base64.StdEncoding.EncodedLen(int(r.Length)) {
			return nil, ErrRuntimeProtocolMismatch
		}
		data, err = base64.StdEncoding.Strict().DecodeString(reply.Data)
		if err != nil || int64(len(data)) != r.Length {
			return nil, ErrRuntimeProtocolMismatch
		}
		sum := sha256.Sum256(data)
		r.SHA256 = hex.EncodeToString(sum[:])
	}
	if r != reply.runtimeInputRange {
		return nil, ErrRuntimeProtocolMismatch
	}
	return data, nil
}

func (run RuntimeContext) ReceiveReadOnlyInputs(ctx context.Context, receive func(context.Context, RuntimeReadOnlyInput, int64, []byte) error) error {
	call := run.protected
	if call == nil || call.protection.fresh == nil || len(call.protection.fresh.Inputs) == 0 {
		return ErrRuntimeFeatureUnavailable
	}
	if receive == nil || ctx == nil || ctx.Err() != nil || call.attachment() == "" || !call.stage.CompareAndSwap(runtimeSessionStarted, runtimeSessionReceiving) {
		return ErrRuntimeAttemptUnavailable
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(call.handler, cancel)
	defer func() { stop(); cancel() }()
	inputs := call.protection.fresh.Inputs
	for _, in := range inputs {
		digest := sha256.New()
		for offset := int64(0); offset < in.SizeBytes; {
			r := runtimeInputRange{Action: "read", InputRef: in.InputRef, Index: in.Index, Offset: offset, Length: min(1<<20, in.SizeBytes-offset)}
			data, err := call.exchangeRange(ctx, r)
			if err != nil {
				return err
			}
			digest.Write(data)
			if offset+r.Length == in.SizeBytes && hex.EncodeToString(digest.Sum(nil)) != in.SHA256 || in.Index == 0 && !runtimeProtectedText(string(data), 4000) {
				return ErrRuntimeProtocolMismatch
			}
			if ctx.Err() != nil || call.attachment() == "" {
				return ErrRuntimeAttemptUnavailable
			}
			checksum := sha256.Sum256(data)
			if err := receive(ctx, in, offset, data); err != nil {
				return err
			}
			if ctx.Err() != nil || call.attachment() == "" {
				return ErrRuntimeAttemptUnavailable
			}
			r.Action = "ack"
			r.SHA256 = hex.EncodeToString(checksum[:])
			if _, err := call.exchangeRange(ctx, r); err != nil {
				return err
			}
			offset += r.Length
		}
	}
	last := inputs[len(inputs)-1]
	if _, err := call.exchangeRange(ctx, runtimeInputRange{Action: "verify", InputRef: last.InputRef, Index: last.Index, Offset: last.SizeBytes}); err != nil {
		return err
	}
	if ctx.Err() != nil || call.attachment() == "" {
		return ErrRuntimeAttemptUnavailable
	}
	call.stage.Store(runtimeSessionVerified)
	return nil
}
