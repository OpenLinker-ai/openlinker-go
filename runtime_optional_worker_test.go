package openlinker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type optionalWorkerSite struct {
	t             *testing.T
	mode          RuntimeTransportMode
	offered       []string
	negotiated    []string
	configure     func(*RuntimeRunAssignedPayload)
	exchange      http.HandlerFunc
	result        func(RuntimeRunResultPayload, int32) any
	current       atomic.Pointer[RuntimeHelloPayload]
	socket        atomic.Pointer[websocket.Conn]
	attachment    atomic.Int32
	resumed       atomic.Int32
	leases        atomic.Int32
	heartbeats    atomic.Int32
	acknowledged  atomic.Int32
	nextFeatures  atomic.Pointer[[]string]
	results       atomic.Int32
	events        atomic.Int32
	emitted       atomic.Bool
	companion     bool
	ordinarySent  atomic.Bool
	narrow        atomic.Bool
	onReady       func(RuntimeReadyPayload)
	onResume      func()
	cancelPending atomic.Bool
	cancelSent    atomic.Bool
	rejected      chan RuntimeAssignmentRejectPayload
	submitted     chan RuntimeRunResultPayload
	stopped       chan RuntimeRunCancelAckPayload
	stopFailed    chan RuntimeRunCancelAckPayload
	store         *FileRuntimeStore
	worker        *RuntimeWorker
	dataDir       string
	baseURL       string
}

func newOptionalWorkerSite(t *testing.T, mode RuntimeTransportMode, features ...string) *optionalWorkerSite {
	t.Helper()
	p := &optionalWorkerSite{
		t: t, mode: mode, offered: features, negotiated: slices.Clone(features),
		rejected:   make(chan RuntimeAssignmentRejectPayload, 2),
		submitted:  make(chan RuntimeRunResultPayload, 16),
		stopped:    make(chan RuntimeRunCancelAckPayload, 2),
		stopFailed: make(chan RuntimeRunCancelAckPayload, 2),
		dataDir:    t.TempDir(),
	}
	server := httptest.NewServer(p)
	p.baseURL = server.URL
	t.Cleanup(server.Close)
	return p
}

func (p *optionalWorkerSite) start(handler RuntimeHandlerFunc) func() {
	p.t.Helper()
	store, err := OpenFileRuntimeStore(p.dataDir)
	if err != nil {
		p.t.Fatal(err)
	}
	var capacity int64
	if p.companion {
		capacity = 2
	}
	worker, err := NewRuntimeWorker(RuntimeWorkerConfig{
		Capacity:    capacity,
		PlatformURL: p.baseURL, RequireTokenOnly: true, NodeID: testNodeID, AgentID: testAgentID, AgentToken: "ol_agent_optional_test",
		Transport: p.mode, OptionalFeatures: p.offered, Store: store, Handler: handler,
		OnReady:           p.onReady,
		HeartbeatInterval: 60 * time.Millisecond, RetryMinimum: 15 * time.Millisecond, RetryMaximum: 60 * time.Millisecond,
	})
	if err != nil {
		_ = store.Close()
		p.t.Fatal(err)
	}
	p.store, p.worker = store, worker
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	var closed atomic.Bool
	closeWorker := func() {
		if !closed.CompareAndSwap(false, true) {
			return
		}
		cancel()
		select {
		case err := <-done:
			if err != nil {
				p.t.Errorf("worker terminated: %v", err)
			}
		case <-time.After(5 * time.Second):
			p.t.Error("worker did not stop")
		}
	}
	p.t.Cleanup(closeWorker)
	return closeWorker
}

func (p *optionalWorkerSite) ready(hello RuntimeHelloPayload, attach bool) RuntimeReadyPayload {
	if attach {
		p.attachment.Add(1)
		p.current.Store(&hello)
	} else {
		p.heartbeats.Add(1)
	}
	if !hasRuntimeFeatures(hello.Features, p.offered) || hello.ContractDigest != RuntimeContractDigest || hello.AgentID != testAgentID || hello.NodeID != testNodeID {
		p.t.Error("worker hello lost its contract, features or identity")
	}
	negotiated := p.negotiated
	if current := p.nextFeatures.Load(); current != nil {
		negotiated = *current
	}
	if p.narrow.Load() {
		negotiated = nil
	}
	return RuntimeReadyPayload{
		CoreInstanceID: testCoreInstanceID, AttachmentID: runtimeSDKTestUUID(int(p.attachment.Load())),
		Features: append(RuntimeRequiredFeatures(), negotiated...), OfferTTLSeconds: 30, LeaseTTLSeconds: 1, DatabaseTime: time.Now().UTC(),
	}
}

func (p *optionalWorkerSite) offer() *RuntimeRunAssignedPayload {
	if p.companion && p.ordinarySent.CompareAndSwap(false, true) {
		return p.ordinary()
	}
	if !p.emitted.CompareAndSwap(false, true) {
		return nil
	}
	offer := assignedRunForHello(*p.current.Load())
	offer.AgentInvocationToken = delegatedTestToken()
	if p.configure != nil {
		p.configure(offer)
	}
	return offer
}

func (p *optionalWorkerSite) ordinary() *RuntimeRunAssignedPayload {
	offer := assignedRunForHello(*p.current.Load())
	offer.AttemptIdentity.RunID = runtimeSDKTestUUID(901)
	offer.AttemptIdentity.AttemptID = runtimeSDKTestUUID(902)
	offer.AttemptIdentity.LeaseID = runtimeSDKTestUUID(903)
	return offer
}

func optionalAuthority(a *RuntimeRunAssignedPayload, key string, fields map[string]any) {
	fields["run_id"] = a.AttemptIdentity.RunID
	fields["attempt_id"] = a.AttemptIdentity.AttemptID
	fields["fencing_token"] = a.AttemptIdentity.FencingToken
	fields["policy_version"] = 1
	a.Metadata[runtimeAuthorityMetadataKey] = map[string]any{"source": "core", "execution_profile": "standard", "principal_scope_id": testPrincipalScopeID, key: fields}
}

func optionalBatchParent(a *RuntimeRunAssignedPayload) {
	optionalAuthority(a, "delegation_batch", map[string]any{"role": "parent"})
}

func (p *optionalWorkerSite) reply(kind RuntimeMessageType, raw []byte) (RuntimeMessageType, any) {
	id := assignedRunForHello(*p.current.Load()).AttemptIdentity
	decode := func(v any) {
		if err := decodeStrictJSON(raw, v); err != nil {
			p.t.Errorf("bad %s: %v", kind, err)
		}
	}
	expiry := time.Now().Add(8 * time.Second).UTC()
	switch kind {
	case RuntimeAssignmentAck:
		p.acknowledged.Add(1)
		var ack RuntimeAssignmentAckPayload
		decode(&ack)
		if p.companion && ack.AttemptIdentity == p.ordinary().AttemptIdentity {
			id = ack.AttemptIdentity
		}
		if ack.AttemptIdentity != id {
			p.t.Error("wrong assignment ACK")
		}
		return RuntimeAssignmentConfirmed, RuntimeAssignmentConfirmedPayload{AttemptIdentity: id, AttemptNo: 1, LeaseExpiresAt: expiry}
	case RuntimeAssignmentReject:
		var reject RuntimeAssignmentRejectPayload
		decode(&reject)
		p.rejected <- reject
		return RuntimeAssignmentRejected, RuntimeAssignmentRejectedPayload{AttemptIdentity: id, Outcome: RuntimeOfferRejected, DispatchState: RuntimeDispatchPending}
	case RuntimeLeaseRenew:
		var req RuntimeLeaseRenewPayload
		decode(&req)
		if req.AttemptIdentity != id && (!p.companion || req.AttemptIdentity != p.ordinary().AttemptIdentity) {
			p.t.Error("renewal lost its identity")
		}
		p.leases.Add(1)
		return RuntimeLeaseRenewed, RuntimeLeaseRenewedPayload{AttemptIdentity: req.AttemptIdentity, LeaseExpiresAt: expiry}
	case RuntimeResume:
		var req RuntimeResumePayload
		decode(&req)
		if len(req.Attempts) != 1 || req.Attempts[0].AttemptIdentity.AttemptID != testAttemptID || req.RuntimeSessionID != id.RuntimeSessionID {
			p.t.Error("invalid resume request")
			return RuntimeError, RuntimeErrorBody{Code: "STALE_LEASE", Message: "stale"}
		}
		p.resumed.Add(1)
		if p.onResume != nil {
			p.onResume()
		}
		prior := req.Attempts[0]
		resume := RuntimeResumeAcceptedPayload{AttemptIdentity: prior.AttemptIdentity, Decision: RuntimeResumeContinue, LeaseExpiresAt: &expiry,
			AllowedActions: []RuntimeResumeAction{RuntimeActionContinueExecution, RuntimeActionUploadEvents, RuntimeActionUploadResult}}
		if prior.AttemptIdentity.RuntimeSessionID != id.RuntimeSessionID {
			if prior.PendingResultID == "" || prior.FinalClientEventSeq == nil {
				p.t.Error("restarted worker forgot its pending result")
			}
			resume.Decision = RuntimeResumeUploadSpool
			resume.LeaseExpiresAt = nil
			resume.AllowedActions = []RuntimeResumeAction{RuntimeActionUploadResult}
		}
		return RuntimeResumeAccepted, resume
	case RuntimeRunCancelAck:
		var ack RuntimeRunCancelAckPayload
		decode(&ack)
		if ack.AttemptIdentity != id || ack.CancellationID != testCancellationID {
			p.t.Error("wrong cancel identity")
		}
		if ack.CancelState == RuntimeCancelStopped {
			p.stopped <- ack
		}
		if ack.CancelState == RuntimeCancelFailed {
			p.stopFailed <- ack
		}
		return RuntimeRunCancelAck, RuntimeRunCancellationState{CancellationID: ack.CancellationID, CancelState: ack.CancelState, UpdatedAt: time.Now().UTC(), ErrorCode: ack.ErrorCode}
	case RuntimeRunEvent:
		var event RuntimeRunEventPayload
		decode(&event)
		p.events.Add(1)
		return RuntimeRunEventAck, RuntimeRunEventAckPayload{ClientEventID: event.ClientEventID, ClientEventSeq: event.ClientEventSeq, Sequence: event.ClientEventSeq}
	case RuntimeRunResult:
		var result RuntimeRunResultPayload
		decode(&result)
		n := p.results.Add(1)
		if n <= 16 {
			p.submitted <- result
		}
		if p.result != nil {
			if reply := p.result(result, n); reply != nil {
				if _, ok := reply.(RuntimeRunResultAckPayload); ok {
					return RuntimeRunResultAck, reply
				}
				return RuntimeError, reply
			}
		}
		return RuntimeRunResultAck, successfulResultACK(result.ResultID)
	default:
		p.t.Errorf("unexpected frame %s", kind)
		return RuntimeError, RuntimeErrorBody{Code: "BAD_REQUEST", Message: "bad frame"}
	}
}

func (p *optionalWorkerSite) cancellation() *RuntimeRunCancelPayload {
	if !p.cancelPending.Load() || !p.cancelSent.CompareAndSwap(false, true) {
		return nil
	}
	return &RuntimeRunCancelPayload{AttemptIdentity: assignedRunForHello(*p.current.Load()).AttemptIdentity,
		CancellationID: testCancellationID, ReasonCode: "OWNER_REQUEST", DeadlineAt: time.Now().Add(4 * time.Second).UTC()}
}

func (p *optionalWorkerSite) serveSocket(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		p.t.Error(err)
		return
	}
	defer conn.Close()
	p.socket.Store(conn)
	helloFrame, err := readRuntimeSDKWSEnvelope(conn)
	if err != nil {
		p.t.Error(err)
		return
	}
	hello, err := decodeRuntimeWSPayload[RuntimeHelloPayload](helloFrame, RuntimeHello)
	if err != nil {
		p.t.Error(err)
		return
	}
	send := func(kind RuntimeMessageType, replyID string, value any) bool {
		err := writeRuntimeSDKWSEnvelope(conn, kind, replyID, value)
		if err != nil {
			p.t.Errorf("send %s: %v", kind, err)
		}
		return err == nil
	}
	if !send(RuntimeReady, helloFrame.MessageID, p.ready(hello, true)) {
		return
	}
	if offer := p.offer(); offer != nil && !send(RuntimeRunAssigned, "", offer) {
		return
	}
	for {
		frame, err := readRuntimeSDKWSEnvelope(conn)
		if err != nil {
			return
		}
		kind, reply := p.reply(frame.Type, frame.Payload)
		if frame.Type != RuntimeRunCancelAck && !send(kind, frame.MessageID, reply) {
			return
		}
		if p.companion && kind == RuntimeAssignmentConfirmed {
			if next := p.offer(); next != nil && !send(RuntimeRunAssigned, "", next) {
				return
			}
		}
		if cancel := p.cancellation(); cancel != nil && !send(RuntimeRunCancel, "", cancel) {
			return
		}
	}
}

func (p *optionalWorkerSite) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/.well-known/openlinker.json" {
		if r.Header.Get("Authorization") != "" {
			p.t.Error("discovery sent credentials")
		}
		fmt.Fprintf(w, `{"base_urls":{"runtime":"http://%s"},"runtime":{"enabled":true,"mtls_required":false,"transports":["websocket","long_poll"]}}`, r.Host)
		return
	}
	const prefix = "/api/v1/agent-runtime/"
	if !strings.HasPrefix(r.URL.Path, prefix) || r.Header.Get("Authorization") != "Bearer ol_agent_optional_test" || r.Header.Get(RuntimeNodeIDHeader) != testNodeID {
		p.t.Errorf("wrong runtime route or credential: %s", r.URL.Path)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, prefix)
	if p.companion && strings.HasPrefix(path, "runs/"+runtimeSDKTestUUID(901)+"/") {
		path = strings.Replace(path, runtimeSDKTestUUID(901), testRunID, 1)
	}
	if path == "ws" && p.mode != RuntimeTransportPull {
		p.serveSocket(w, r)
		return
	}
	if path != "sessions" && r.Header.Get(RuntimeAttachmentHeader) != runtimeSDKTestUUID(int(p.attachment.Load())) {
		p.t.Errorf("stale attachment on %s", path)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	encode := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch {
	case path == "sessions" || strings.HasSuffix(path, "/heartbeat"):
		var hello RuntimeHelloPayload
		if err := json.NewDecoder(r.Body).Decode(&hello); err != nil {
			p.t.Error(err)
			return
		}
		encode(p.ready(hello, path == "sessions"))
	case path == "runs/claim":
		_, _ = io.Copy(io.Discard, r.Body)
		if a := p.offer(); a != nil {
			encode(a)
			return
		}
		select {
		case <-r.Context().Done():
		case <-time.After(40 * time.Millisecond):
		}
		w.WriteHeader(http.StatusNoContent)
	case path == "commands":
		commands := []RuntimePendingCommand{}
		if cancel := p.cancellation(); cancel != nil {
			raw, _ := json.Marshal(cancel)
			commands = append(commands, RuntimePendingCommand{Type: RuntimeRunCancel, Payload: raw})
		} else {
			select {
			case <-r.Context().Done():
			case <-time.After(35 * time.Millisecond):
			}
		}
		encode(RuntimeCommandsResponse{Commands: commands, DatabaseTime: time.Now().UTC()})
	case strings.HasSuffix(path, "/close"):
		w.WriteHeader(http.StatusNoContent)
	default:
		kind := map[string]RuntimeMessageType{
			"runs/resume":                              RuntimeResume,
			"runs/" + testRunID + "/assignment-ack":    RuntimeAssignmentAck,
			"runs/" + testRunID + "/assignment-reject": RuntimeAssignmentReject,
			"runs/" + testRunID + "/result":            RuntimeRunResult,
			"runs/" + testRunID + "/events":            RuntimeRunEvent,
			"runs/" + testRunID + "/lease-renew":       RuntimeLeaseRenew,
			"runs/" + testRunID + "/cancel-ack":        RuntimeRunCancelAck,
		}[path]
		if kind == "" {
			if p.exchange == nil || r.Method != "POST" || !strings.HasPrefix(path, "runs/"+testRunID+"/") {
				p.t.Errorf("unexpected %s %s", r.Method, path)
				w.WriteHeader(404)
				return
			}
			p.exchange(w, r)
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		response, v := p.reply(kind, raw)
		if response == RuntimeError {
			w.WriteHeader(http.StatusConflict)
			v = map[string]any{"error": v}
		} else if response == RuntimeResumeAccepted {
			v = RuntimeResumeResponse{Decisions: []RuntimeResumeAcceptedPayload{v.(RuntimeResumeAcceptedPayload)}}
		}
		encode(v)
	}
}

func optionalAwait[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	select {
	case got := <-channel:
		return got
	case <-time.After(6 * time.Second):
		t.Fatal("timed out waiting for runtime operation")
	}
	var zero T
	return zero
}

func (p *optionalWorkerSite) awaitEmpty() {
	p.t.Helper()
	end := time.Now().Add(4 * time.Second)
	for time.Now().Before(end) {
		assignments, err := p.store.Assignments()
		if err != nil {
			p.t.Fatal(err)
		}
		if len(assignments) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.t.Fatal("active journal entry remained after terminal acknowledgment")
}

func optionalPending(result RuntimeRunResultPayload, delayMS int64) map[string]any {
	return map[string]any{"code": "JOIN_PENDING", "message": "join_pending", "retryable": true, "result_id": result.ResultID,
		"retry_after_ms": delayMS, "check_by": time.Now().UTC().Add(5 * time.Second)}
}

func TestRuntimeOptionalWorkerJoinPending(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := newOptionalWorkerSite(t, mode, RuntimeDelegatedRunReadFeature, "delegation_batch.v1", "delegation_join_pending.v1")
			p.configure = optionalBatchParent
			var calls atomic.Int32
			p.result = func(result RuntimeRunResultPayload, n int32) any {
				if n == 1 {
					return optionalPending(result, 700)
				}
				return RuntimeRunResultAckPayload{ResultID: result.ResultID, Classification: RuntimeResultNonRetryableFailure, RunStatus: RuntimeRunFailed, DispatchState: RuntimeDispatchTerminal}
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				calls.Add(1)
				if run.Authority == nil || run.Metadata[runtimeAuthorityMetadataKey] != nil {
					return RuntimeResult{}, errors.New("invalid authority")
				}
				return RuntimeResult{Output: map[string]any{"summary": "exact result"}}, nil
			})
			first := optionalAwait(t, p.submitted)
			if first.Status != "success" || first.Output["summary"] != "exact result" {
				t.Fatalf("authorized handler result was lost: %s", first.Status)
			}
			start := time.Now()
			spooled, err := p.store.PendingResult(testAttemptID)
			if err != nil || spooled.ResultID != first.ResultID {
				t.Fatalf("missing pending result: %v", err)
			}
			second := optionalAwait(t, p.submitted)
			again, _ := json.Marshal(second)
			if time.Since(start) < 600*time.Millisecond || !bytes.Equal(again, spooled.Payload) || p.leases.Load() == 0 || calls.Load() != 1 || (mode == RuntimeTransportPull && p.heartbeats.Load() == 0) {
				t.Fatalf("replayed result or liveness changed: same=%t lease=%d handler=%d heartbeat=%d", bytes.Equal(again, spooled.Payload), p.leases.Load(), calls.Load(), p.heartbeats.Load())
			}
			p.awaitEmpty()
			if p.results.Load() != 2 {
				t.Fatal("terminal failure acknowledgment did not retire the original result")
			}
		})
	}
}

func TestRuntimeOptionalWorkerRejectsUnnegotiatedAssignment(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := newOptionalWorkerSite(t, mode, RuntimeDelegatedRunReadFeature, "delegation_batch.v1", "delegation_join_pending.v1")
			p.negotiated = nil
			p.configure = optionalBatchParent
			p.start(func(context.Context, RuntimeContext) (RuntimeResult, error) {
				t.Error("unnegotiated protected assignment executed")
				return RuntimeResult{}, nil
			})
			select {
			case reject := <-p.rejected:
				if reject.ReasonCode != RuntimeRejectRequiredFeatureMissing || reject.AttemptIdentity.AttemptID != testAttemptID {
					t.Fatalf("incorrect rejection: %v", reject.ReasonCode)
				}
			case <-p.submitted:
				t.Fatal("worker accepted and finalized a protected task without negotiation")
			case <-time.After(4 * time.Second):
				t.Fatal("protected assignment left pending without rejection")
			}
			p.awaitEmpty()
		})
	}
}
