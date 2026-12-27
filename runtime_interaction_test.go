package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type interactionWorkerClient struct {
	*fakeRuntimeClient
	exchange func(context.Context, runtimeInteractionMessage) (*runtimeInteractionReply, error)
}

func (c *interactionWorkerClient) exchangeInteraction(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
	return c.exchange(ctx, m)
}

func testInteractionPolicy() map[string]any {
	return map[string]any{"mode": "configured", "version": float64(3), "can_wait": true, "question": true,
		"bound_mcp": "fixed", "sandbox_tool": "fixed", "run_id": testRunID, "attempt_id": testAttemptID, "fencing_token": float64(1)}
}

func TestRuntimeInteractionReliableWhileHandlerAlive(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket, RuntimeTransportAuto} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			base := newFakeRuntimeClient()
			var once sync.Once
			base.claimFn = func(ctx context.Context, _ int, _ RuntimeClaimRequest) (*RuntimeRunAssignedPayload, error) {
				var assigned *RuntimeRunAssignedPayload
				once.Do(func() {
					assigned = assignedRunForHello(base.helloSnapshot())
					assigned.Metadata[runtimeInteractionMetadataKey] = testInteractionPolicy()
					assigned.Metadata[runtimeAuthorityMetadataKey] = testInteractionAuthority()
				})
				if assigned != nil {
					return assigned, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			client := &interactionWorkerClient{fakeRuntimeClient: base}
			var submits, waits, acks atomic.Int32
			var requestID string
			var first int64
			client.exchange = func(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
				if requestID == "" {
					requestID = m.RequestID
				}
				if !runtimeUUID(requestID) || m.RequestID != requestID || m.AttemptIdentity.AttemptID != testAttemptID || m.PolicyVersion != 3 {
					t.Error("lost request or Attempt identity")
				}
				files, err := filepath.Glob(filepath.Join(dir, "interaction-spool", "*.record"))
				if err != nil || len(files) != 1 {
					t.Errorf("missing durable interaction: %v %v", files, err)
					return nil, ErrRuntimeProtocolMismatch
				}
				raw, err := os.ReadFile(files[0])
				if err != nil || bytes.Contains(raw, []byte("private-question")) {
					t.Error("private question was not encrypted")
				}
				reply := &runtimeInteractionReply{RequestID: requestID, ArgsBinding: strings.Repeat("a", 64), Deadline: time.Now().Add(2 * time.Second), Status: "pending"}
				switch m.Action {
				case "submit":
					if m.Request == nil || m.Request.Prompt != "private-question" || m.RemainingMS <= 0 || m.RemainingMS > 5000 {
						t.Error("request or local deadline lost")
					}
					if submits.Add(1) == 1 {
						first = m.RemainingMS
						time.Sleep(20 * time.Millisecond)
						return nil, ErrRuntimeTransportSwitching
					}
					if m.RemainingMS >= first {
						t.Error("retry reused original deadline budget")
					}
				case "wait":
					if waits.Add(1) == 1 {
						return reply, nil
					}
					reply.Status = "answered"
					reply.Decision = "answer"
					reply.Answer = "private reply"
				case "ack":
					if acks.Add(1) == 1 {
						return nil, ErrRuntimeTransportSwitching
					}
					reply.Status = "delivered"
					reply.Decision = "answer"
					reply.Answer = "private reply"
				default:
					t.Errorf("unexpected action %s", m.Action)
				}
				return reply, nil
			}
			completed := make(chan error, 1)
			var calls atomic.Int32
			handler := testRuntimeHandlerFunc(func(ctx context.Context, _ any, run RuntimeContext) (any, error) {
				calls.Add(1)
				if _, ok := run.Metadata[runtimeInteractionMetadataKey]; ok || !run.InteractionPolicy().Question {
					completed <- errors.New("handler did not receive isolated policy")
					return nil, nil
				}
				ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				result, err := run.RequestInteraction(ctx, RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "private-question"})
				if err == nil && (result.Answer != "private reply" || result.Decision != "answer") {
					err = errors.New("wrong reply")
				}
				completed <- err
				return map[string]any{"ok": true}, nil
			})
			worker := newRuntimeWorkerForTest(dir, client, handler)
			worker.OptionalFeatures = []string{RuntimeInteractionFeature, RuntimeQuestionFeature}
			worker.Transport = mode
			worker.runtimeDialer = &fakeRuntimeTransportDialer{connections: []RuntimeDuplexClient{newFakeRuntimeDuplex(base)}}
			done := make(chan error, 1)
			go func() { done <- worker.Start(context.Background()) }()
			t.Cleanup(func() { stopRuntimeWorkerTest(t, worker, done) })
			select {
			case err := <-completed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("missing interaction")
			}
			if submits.Load() != 2 || acks.Load() != 2 || waits.Load() < 2 || calls.Load() != 1 {
				t.Fatal("expected one Handler with upload and ACK repair")
			}
			if files, _ := filepath.Glob(filepath.Join(dir, "interaction-spool", "*.record")); len(files) != 0 {
				t.Fatal("acknowledged interaction left pending")
			}
		})
	}
}

func TestRuntimeInteractionRejectsForgedPolicy(t *testing.T) {
	features := []string{RuntimeInteractionFeature, RuntimeQuestionFeature}
	id := RuntimeAttemptIdentity{RunID: testRunID, AttemptID: testAttemptID, FencingToken: 1, NodeID: testNodeID, AgentID: testAgentID, LeaseID: testLeaseID}
	for _, field := range []string{"missing", "mode", "version", "attempt_id", "run_id", "fencing_token", "bound_mcp", "foreign"} {
		v := testInteractionPolicy()
		v[field] = "invalid"
		meta := RuntimeJSONMap{runtimeInteractionMetadataKey: v, runtimeAuthorityMetadataKey: testInteractionAuthority()}
		if field == "missing" {
			delete(meta, runtimeInteractionMetadataKey)
		}
		if _, err := readInteractionPolicy(meta, id, features); err == nil {
			t.Errorf("accepted %s", field)
		}
	}
	if policy, err := readInteractionPolicy(RuntimeJSONMap{}, id, nil); err != nil || policy.CanWait {
		t.Fatal("legacy assignment changed")
	}
	if _, err := readInteractionPolicy(RuntimeJSONMap{runtimeInteractionMetadataKey: testInteractionPolicy()}, id, nil); err == nil {
		t.Fatal("unsolicited policy accepted")
	}
	if _, err := (RuntimeContext{}).RequestInteraction(context.Background(), RuntimeInteractionRequest{}); !errors.Is(err, ErrRuntimeInteractionUnsupported) {
		t.Fatalf("legacy interaction: %v", err)
	}
}

func TestRuntimeInteractionAuthenticatedHTTP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m runtimeInteractionMessage
		if r.URL.Path != "/api/v1/agent-runtime/runs/"+testRunID+"/interactions" || r.Method != "POST" || r.Header.Get(RuntimeAttachmentHeader) != testAttachmentID || r.Header.Get("Authorization") != "Bearer test-only-token" || json.NewDecoder(r.Body).Decode(&m) != nil {
			t.Error("incorrect transport identity")
			w.WriteHeader(400)
			return
		}
		_ = json.NewEncoder(w).Encode(runtimeInteractionReply{RequestID: m.RequestID, ArgsBinding: strings.Repeat("c", 64), Status: "pending", Deadline: time.Now().Add(2 * time.Second)})
	}))
	defer server.Close()
	client, err := NewRuntime(server.URL, WithAgentToken("test-only-token"), WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	client.attachmentID = testAttachmentID
	id := assignedRunForHello(RuntimeHelloPayload{NodeID: testNodeID, AgentID: testAgentID, WorkerID: "worker", RuntimeSessionID: testRunID}).AttemptIdentity
	resp, err := client.exchangeInteraction(context.Background(), runtimeInteractionMessage{Action: "wait", AttemptIdentity: id, RequestID: testAttemptID, PolicyVersion: 1, ArgsBinding: strings.Repeat("c", 64)})
	if err != nil || resp == nil || resp.Status != "pending" {
		t.Fatalf("HTTP exchange failed: %v", err)
	}
}

func TestRuntimeInteractionAbortsExpiredOrCanceledAttempt(t *testing.T) {
	for _, reason := range []string{"already-expired", "lease-lost", "canceled", "mismatch", "unsupported-store"} {
		t.Run(reason, func(t *testing.T) {
			dir := t.TempDir()
			store, err := OpenFileRuntimeStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			id := runtimeTestAttemptIdentity(store.Identity())
			if err = store.CreateAssignment(testAssignmentRecord(id)); err != nil {
				t.Fatal(err)
			}
			for _, state := range []AssignmentState{AssignmentStateACKSent, AssignmentStateConfirmed, AssignmentStateStarted} {
				if _, err = store.AdvanceAssignment(id.AssignmentMessageID, state); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			a := &activeRuntimeAttempt{identity: id, ctx: ctx, leaseExpiresAt: time.Now().Add(time.Minute)}
			var uploads atomic.Int32
			client := &interactionWorkerClient{fakeRuntimeClient: newFakeRuntimeClient(), exchange: func(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
				uploads.Add(1)
				return &runtimeInteractionReply{RequestID: testNodeID, Status: "delivered", Decision: "approve"}, nil
			}}
			worker := &RuntimeWorker{store: store, runtimeClient: client, active: map[string]*activeRuntimeAttempt{id.AttemptID: a}}
			switch reason {
			case "already-expired":
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(ctx, time.Now())
				defer stop()
			case "canceled":
				cancel()
			case "lease-lost":
				a.setLeaseExpiry(time.Now().Add(-time.Second))
			case "unsupported-store":
				worker.store = struct{ RuntimeStore }{store}
			}
			_, err = worker.requestInteraction(ctx, a, RuntimeInteractionPolicy{CanWait: true, Question: true, Version: 3}, RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "do not leak"})
			if err == nil {
				t.Fatal("invalid response authorized interaction")
			}
			if reason != "mismatch" && uploads.Load() != 0 {
				t.Fatalf("unexpected exchange for %s", reason)
			}
		})
	}
}

func TestRuntimeInteractionOrphanNeverResumesAndCorruptionFailsClosed(t *testing.T) {
	for _, mode := range []string{"started", "corrupt", "limit"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			store, err := OpenFileRuntimeStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			id := persistStartedAssignmentForTest(t, store, "private")
			if mode == "limit" {
				if err = store.setSpoolLimitsForTest(1, 1, 0); err != nil {
					t.Fatal(err)
				}
			}
			msg := runtimeInteractionMessage{Action: "submit", AttemptIdentity: sdkAttemptIdentity(id), RequestID: testAttemptID, PolicyVersion: 1,
				Request: &RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "private-question"}}
			err = store.persistInteraction(id, msg)
			if mode == "limit" {
				if !errors.Is(err, ErrRuntimeSpoolFull) {
					t.Fatalf("spool was not bounded: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = store.persistInteraction(id, msg); !errors.Is(err, ErrSpoolRecordConflict) {
				t.Fatalf("duplicate: %v", err)
			}
			if err = store.Close(); err != nil {
				t.Fatal(err)
			}
			files, _ := filepath.Glob(filepath.Join(dir, "interaction-spool", "*.record"))
			if len(files) != 1 {
				t.Fatal("missing persisted interaction")
			}
			if mode == "corrupt" {
				if err = os.WriteFile(files[0], []byte("invalid"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			next, err := OpenFileRuntimeStore(dir)
			if next != nil {
				defer next.Close()
			}
			if mode == "corrupt" {
				if !errors.Is(err, ErrRuntimeRecordCorrupt) {
					t.Fatalf("ignored invalid record: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err = os.Stat(files[0]); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("orphan retained for unsafe redelivery")
			}
			journal, err := next.Assignment(id.AssignmentMessageID)
			if err != nil || journal.State != AssignmentStateStarted {
				t.Fatalf("started assignment changed: %v", err)
			}
		})
	}
}

func TestRuntimeInteractionRejectsInvalidReceiptAndStopsWaiting(t *testing.T) {
	for _, mode := range []string{"canceled", "binding", "different_answer", "deadline", "conflict", "handler_exited", "ack_denied", "policy", "no_budget"} {
		t.Run(mode, func(t *testing.T) {
			store, err := OpenFileRuntimeStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			id := persistStartedAssignmentForTest(t, store, "private")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			a := &activeRuntimeAttempt{identity: id, ctx: ctx, cancel: cancel, leaseExpiresAt: time.Now().Add(time.Minute)}
			policy := RuntimeInteractionPolicy{CanWait: true, Question: true, Version: 3}
			if mode == "policy" {
				policy.Question = false
			}
			if mode == "no_budget" {
				ctx = context.Background()
				a.ctx = ctx
			}
			var sent, abandoned int
			body := RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "private"}
			client := &interactionWorkerClient{fakeRuntimeClient: newFakeRuntimeClient()}
			client.exchange = func(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
				sent++
				v := &runtimeInteractionReply{RequestID: m.RequestID, ArgsBinding: strings.Repeat("a", 64), Deadline: time.Now().Add(time.Second), Status: "pending"}
				switch m.Action {
				case "submit":
					if mode == "conflict" {
						return nil, &Error{StatusCode: 409, Code: "IDEMPOTENCY_KEY_REUSED"}
					}
					if mode == "deadline" {
						v.Deadline = time.Now().Add(-1 * time.Second)
					}
				case "wait":
					v.Status = "answered"
					v.Decision = "answer"
					v.Answer = "answer1"
					if mode == "binding" {
						v.ArgsBinding = strings.Repeat("b", 64)
					}
					if mode == "canceled" {
						cancel()
					}
					if mode == "handler_exited" {
						a.finished.Store(true)
					}
				case "ack":
					v.Status = "delivered"
					v.Decision = "answer"
					v.Answer = "answer1"
					if mode == "different_answer" {
						v.Answer = "answer2"
					}
					if mode == "ack_denied" {
						return nil, &Error{StatusCode: 409, Code: "CONFLICT"}
					}
				case "abandon":
					abandoned++
					v.Status = "aborted"
				}
				return v, nil
			}
			worker := &RuntimeWorker{store: store, runtimeClient: client, active: map[string]*activeRuntimeAttempt{id.AttemptID: a}}
			result, err := worker.requestInteraction(ctx, a, policy, body)
			if err == nil || result.Decision != "" || result.Answer != "" {
				t.Fatal("invalid receipt accepted")
			}
			if mode == "conflict" && !a.interactionConflict.Load() {
				t.Fatal("conflicting immutable request did not fail attempt")
			}
			if (mode == "no_budget" || mode == "policy") && sent != 0 {
				t.Fatal("unauthorized transfer")
			}
			if mode == "canceled" && abandoned != 1 {
				t.Fatal("live cancellation did not abandon")
			}
		})
	}
}

func TestRuntimeInteractionApprovalRequiresExplicitPolicyAndCompletion(t *testing.T) {
	store, err := OpenFileRuntimeStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := persistStartedAssignmentForTest(t, store, "private")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	a := &activeRuntimeAttempt{identity: id, ctx: ctx, cancel: cancel, leaseExpiresAt: time.Now().Add(time.Minute)}
	policy := RuntimeInteractionPolicy{CanWait: true, BoundMCP: "ask", Version: 10}
	request := RuntimeInteractionRequest{Kind: "approval", Tool: "lookup", Environment: "owner_credentials", Arguments: map[string]any{}, TargetAgentID: testRunID, BindingID: testAttemptID, BindingDigest: strings.Repeat("d", 64), CallKey: "demo"}
	var states []string
	client := &interactionWorkerClient{fakeRuntimeClient: newFakeRuntimeClient()}
	client.exchange = func(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
		states = append(states, m.Action)
		v := &runtimeInteractionReply{RequestID: m.RequestID, ArgsBinding: strings.Repeat("a", 64), Deadline: time.Now().Add(time.Second), Status: "answered", Decision: "approve"}
		if m.Action == "submit" {
			raw, err := json.Marshal(m)
			if err != nil || !bytes.Contains(raw, []byte(`"arguments":{}`)) || m.Request.BindingID != request.BindingID {
				t.Error("empty argument object or binding dropped")
			}
		} else if m.Action == "ack" {
			v.Status = "execution_unknown"
		}
		return v, nil
	}
	worker := &RuntimeWorker{store: store, runtimeClient: client, active: map[string]*activeRuntimeAttempt{id.AttemptID: a}}
	result, err := worker.requestInteraction(ctx, a, policy, request)
	if err != nil || result.Decision != "approve" || strings.Join(states, ",") != "submit,ack" {
		t.Fatalf("approval: %#v %v %v", result, states, err)
	}
}

func TestRuntimeInteractionRejectsFalseCapabilityBeforeHello(t *testing.T) {
	type legacyStore struct{ RuntimeStore }
	for _, tc := range []struct {
		name     string
		features []string
		invalid  bool
	}{
		{"legacy", nil, false},
		{"partial", []string{RuntimeQuestionFeature}, true},
		{"unsupported_spool", []string{RuntimeInteractionFeature, RuntimeQuestionFeature}, true},
		{"unsupported_transport", []string{RuntimeInteractionFeature, RuntimeQuestionFeature}, true},
		{"missing_delegation", []string{RuntimeInteractionFeature, RuntimeBoundMCPInteractionFeature, "mcp_bindings.v1"}, true},
		{"missing_binding", []string{RuntimeInteractionFeature, RuntimeBoundMCPInteractionFeature, RuntimeDelegatedRunReadFeature}, true},
		{"full_binding", []string{RuntimeInteractionFeature, RuntimeBoundMCPInteractionFeature, RuntimeDelegatedRunReadFeature, "mcp_bindings.v1"}, false},
		{"sandbox", []string{RuntimeInteractionFeature, RuntimeSandboxToolInteractionFeature}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newFakeRuntimeClient()
			client := &interactionWorkerClient{fakeRuntimeClient: base}
			worker := newRuntimeWorkerForTest(t.TempDir(), client, RuntimeHandlerFunc(func(context.Context, RuntimeContext) (RuntimeResult, error) { return RuntimeResult{}, nil }))
			worker.OptionalFeatures = tc.features
			if tc.name == "unsupported_spool" {
				worker.Store = legacyStore{}
			}
			if tc.name == "unsupported_transport" || tc.name == "legacy" {
				worker.runtimeClient = base
			}
			err := worker.applyDefaultsAndValidate()
			if tc.invalid && !errors.Is(err, ErrRuntimeInteractionUnsupported) || !tc.invalid && err != nil {
				t.Errorf("unexpected interaction preflight error %v", err)
			}
		})
	}
}

func testInteractionAuthority() map[string]any {
	return map[string]any{"source": "core", "principal_scope_id": testPrincipalScopeID, "execution_profile": "standard", "interaction_policy_version": float64(3)}
}

func TestRuntimeInteractionChecksBoundRunVersion(t *testing.T) {
	features := []string{RuntimeInteractionFeature, RuntimeQuestionFeature}
	id := RuntimeAttemptIdentity{RunID: testRunID, AttemptID: testAttemptID, FencingToken: 1, NodeID: testNodeID, AgentID: testAgentID, LeaseID: testLeaseID}
	for _, mode := range []string{"valid", "old_core", "absent", "invalid_ver", "different_run_version", "fixed_downgrade", "untrusted_source", "wrong_profile"} {
		t.Run(mode, func(t *testing.T) {
			decl := testInteractionPolicy()
			auth := testInteractionAuthority()
			meta := RuntimeJSONMap{runtimeInteractionMetadataKey: decl, runtimeAuthorityMetadataKey: auth}
			switch mode {
			case "old_core":
				delete(auth, "interaction_policy_version")
			case "absent":
				delete(meta, runtimeAuthorityMetadataKey)
			case "invalid_ver":
				auth["interaction_policy_version"] = "3"
			case "different_run_version":
				auth["interaction_policy_version"] = float64(4)
			case "fixed_downgrade":
				decl["mode"] = "fixed"
				decl["version"] = float64(0)
				decl["question"] = false
				decl["can_wait"] = false
			case "untrusted_source":
				auth["source"] = "caller"
			case "wrong_profile":
				auth["execution_profile"] = "browser"
			}
			_, err := readInteractionPolicy(meta, id, features)
			if (err == nil) != (mode == "valid") {
				t.Fatalf("unexpected policy result %v", err)
			}
		})
	}
}

func TestRuntimeInteractionRejectsMissingNegotiation(t *testing.T) {
	for _, features := range [][]string{nil, {RuntimeQuestionFeature}} {
		meta := RuntimeJSONMap{runtimeAuthorityMetadataKey: testInteractionAuthority()}
		if _, err := readInteractionPolicy(meta, RuntimeAttemptIdentity{}, features); !errors.Is(err, ErrRuntimeProtocolMismatch) {
			t.Fatal("accepted interaction authority without a negotiated declaration")
		}
	}
}

func TestRuntimeInteractionRetryStopsAtEarlierDeadline(t *testing.T) {
	store, err := OpenFileRuntimeStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := persistStartedAssignmentForTest(t, store, "retry-bound")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := &activeRuntimeAttempt{identity: id, ctx: ctx, cancel: cancel, leaseExpiresAt: time.Now().Add(8 * time.Second)}
	client := &interactionWorkerClient{fakeRuntimeClient: newFakeRuntimeClient()}
	var deadline time.Time
	var polls int
	client.exchange = func(ctx context.Context, m runtimeInteractionMessage) (*runtimeInteractionReply, error) {
		switch m.Action {
		case "submit":
			deadline = time.Now().Add(150 * time.Millisecond)
			return &runtimeInteractionReply{RequestID: m.RequestID, ArgsBinding: strings.Repeat("a", 64), Deadline: deadline, Status: "pending"}, nil
		case "wait":
			polls++
			return nil, ErrRuntimeTransportSwitching
		case "abandon":
			return nil, nil
		default:
			t.Fatal("unexpected interaction action")
			return nil, nil
		}
	}
	worker := &RuntimeWorker{store: store, runtimeClient: client, active: map[string]*activeRuntimeAttempt{id.AttemptID: a}, jitter: func(time.Duration) time.Duration { return 1700 * time.Millisecond }}
	result, err := worker.requestInteraction(ctx, a, RuntimeInteractionPolicy{CanWait: true, Question: true, Version: 1}, RuntimeInteractionRequest{Kind: "question", Tool: "ask_user", Environment: "sandbox", Prompt: "question"})
	if err == nil || result.Decision != "" || polls != 1 || time.Since(deadline) > 700*time.Millisecond {
		t.Fatalf("expired poll did not stop on time, polls=%d elapsed beyond deadline=%v err=%v", polls, time.Since(deadline), err)
	}
}
