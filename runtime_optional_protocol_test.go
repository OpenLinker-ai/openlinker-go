package openlinker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRuntimeOptionalCapabilityPairs(t *testing.T) {
	const batch = "delegation_batch.v1"
	const pending = "delegation_join_pending.v1"
	const readonly = "delegation_readonly.v1"
	const fresh = "fresh_session.v1"
	const inputs = "readonly_input.v1"
	for _, features := range [][]string{
		{batch}, {pending}, {batch, pending}, {pending, RuntimeDelegatedRunReadFeature},
		{"delegation_parent.v1"}, {"delegation_parent.v1", batch, pending},
		{batch, RuntimeDelegatedRunReadFeature}, {readonly}, {inputs}, {inputs, batch, pending, RuntimeDelegatedRunReadFeature},
		{readonly, batch, pending, RuntimeDelegatedRunReadFeature}, {fresh}, {fresh, inputs},
		{"delegation_parent.v1", readonly, batch, pending, RuntimeDelegatedRunReadFeature},
	} {
		if _, err := normalizeRuntimeOptionalFeatures(features); err == nil {
			t.Errorf("accepted incomplete capabilities %q", features)
		}
	}
	for _, features := range [][]string{
		nil, {RuntimeDelegatedRunReadFeature}, {batch, pending, RuntimeDelegatedRunReadFeature},
		{readonly, batch, pending, RuntimeDelegatedRunReadFeature, nativeMarkerTest, nativeTokenTest},
		{fresh, nativeMarkerTest, nativeTokenTest}, {fresh, inputs, nativeMarkerTest, nativeTokenTest},
		{"delegation_parent.v1", readonly, batch, pending, RuntimeDelegatedRunReadFeature, nativeMarkerTest, nativeTokenTest},
	} {
		if _, err := normalizeRuntimeOptionalFeatures(features); err != nil {
			t.Errorf("complete or legacy capabilities %q rejected: %v", features, err)
		}
	}
}

func TestRuntimeOptionalJoinPendingEnvelope(t *testing.T) {
	valid := `{"code":"JOIN_PENDING","message":"join_pending","retryable":true,"result_id":"` + runtimeTestResultID + `","retry_after_ms":1000,"check_by":"` + time.Now().Add(45*time.Second).UTC().Format(time.RFC3339Nano) + `"}`
	parse := func(body string) error {
		return parseRuntimeError(&http.Response{StatusCode: http.StatusConflict, Body: io.NopCloser(strings.NewReader(`{"error":` + body + `}`))})
	}
	var pending *Error
	if err := parse(valid); !errors.As(err, &pending) || pending.Code != "JOIN_PENDING" || pending.StatusCode != http.StatusConflict {
		t.Errorf("lost nonterminal HTTP result status: %v", err)
	}
	if err := validateRuntimeWSReplyPayload(RuntimeEnvelope{RuntimeEnvelopeFields: RuntimeEnvelopeFields{Type: RuntimeError}, Payload: json.RawMessage(valid)}); err != nil {
		t.Errorf("lost WS pending receipt: %v", err)
	}
	for name, body := range map[string]string{
		"retryable":        strings.Replace(valid, "true", "false", 1),
		"unknown":          strings.Replace(valid, "JOIN_PENDING", "UNAUTHORIZED", 1),
		"missing_deadline": strings.Split(valid, `,"check_by"`)[0] + "}",
		"zero_retry":       strings.Replace(valid, ":1000", ":0", 1),
		"unbounded_retry":  strings.Replace(valid, ":1000", ":61000", 1),
		"empty_result":     strings.Replace(valid, runtimeTestResultID, "", 1),
		"terminal":         strings.Replace(valid, "{", `{"current_run_status":"success",`, 1),
		"duplicate":        strings.Replace(valid, "{", `{"result_id":"wrong",`, 1),
		"events":           strings.Replace(valid, "{", `{"missing_event_ranges":[{"start":1,"end":1}],`, 1),
		"empty_events":     strings.Replace(valid, "{", `{"missing_event_ranges":[],`, 1),
		"null_terminal":    strings.Replace(valid, "{", `{"current_run_status":null,`, 1),
		"case_alias":       strings.Replace(valid, "result_id", "RESULT_ID", 1),
		"double_alias":     strings.Replace(valid, "{", `{"RESULT_ID":"wrong",`, 1),
	} {
		if err := parse(body); errors.As(err, &pending) || err == nil {
			t.Errorf("accepted malformed %s receipt", name)
		}
	}
}

func TestRuntimeOptionalAssignmentRejectsDuplicateAuthority(t *testing.T) {
	raw, err := json.Marshal(runtimeTestAssignment(time.Now(), runtimeTestIdentity()))
	if err != nil {
		t.Fatal(err)
	}
	for _, ambiguous := range []string{
		`"metadata":{"_openlinker_runtime_authority":{"source":"caller","source":"core","fresh_session":{}}}`,
		`"metadata":{"_openlinker_runtime_authority":{"delegation_batch":{"role":"child","role":"parent"}}}`,
		`"metadata":{"_openlinker_runtime_authority":{},"_openlinker_runtime_authority":{}}`,
		`"metadata":{"_openlinker_runtime_authority":{}},"metadata":{}`,
	} {
		raw = bytes.Replace(raw, []byte(`"node_envelope"`), []byte(ambiguous+`,"node_envelope"`), 1)
		var assigned RuntimeRunAssignedPayload
		if err := decodeRuntimeResponse(bytes.NewReader(raw), &assigned); err == nil {
			t.Errorf("ambiguous authority survived HTTP decoding: %s", ambiguous)
		}
		if _, err := decodeRuntimeWSPayload[RuntimeRunAssignedPayload](RuntimeEnvelope{RuntimeEnvelopeFields: RuntimeEnvelopeFields{Type: RuntimeRunAssigned}, Payload: raw}, RuntimeRunAssigned); err == nil {
			t.Errorf("ambiguous authority survived WS decoding: %s", ambiguous)
		}
		raw, _ = json.Marshal(runtimeTestAssignment(time.Now(), runtimeTestIdentity()))
	}
}
