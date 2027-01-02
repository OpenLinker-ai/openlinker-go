package openlinker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type optionalRange struct {
	Action          string                 `json:"action"`
	AttemptIdentity RuntimeAttemptIdentity `json:"attempt_identity"`
	InputRef        string                 `json:"input_ref"`
	Index           int                    `json:"index"`
	Offset          int64                  `json:"offset"`
	Length          int64                  `json:"length"`
	SHA256          string                 `json:"sha256,omitempty"`
}

func optionalSessionExchange(p *optionalWorkerSite, content [][]byte, scenario string, receipts *atomic.Int32) func() []string {
	var mu sync.Mutex
	var history []string
	var acknowledgments atomic.Int32
	var firstRetry atomic.Bool
	record := func(action string) { mu.Lock(); history = append(history, action); mu.Unlock() }
	p.exchange = func(w http.ResponseWriter, r *http.Request) {
		id := assignedRunForHello(*p.current.Load()).AttemptIdentity
		decode := json.NewDecoder(r.Body)
		decode.DisallowUnknownFields()
		send := func(value any) { _ = json.NewEncoder(w).Encode(value) }
		fail := func(code int) {
			w.WriteHeader(code)
			send(map[string]any{"error": RuntimeErrorBody{Code: "FORBIDDEN", Message: "access withdrawn"}})
		}
		switch r.URL.Path {
		case "/api/v1/agent-runtime/runs/" + testRunID + "/session-start":
			record("start")
			var start struct {
				ID      RuntimeAttemptIdentity `json:"attempt_identity"`
				Policy  int64                  `json:"policy_version"`
				Session string                 `json:"session_sha256"`
				Channel string                 `json:"channel"`
			}
			if err := decode.Decode(&start); err != nil || start.ID != id || start.Policy != 1 || start.Channel != "node_readonly_v1" || start.Session != optionalDigest([]byte("private session")) {
				p.t.Errorf("invalid proof: %v", err)
				fail(400)
				return
			}
			send(map[string]bool{"accepted": scenario != "deny-start"})
		case "/api/v1/agent-runtime/runs/" + testRunID + "/readonly-inputs":
			var req optionalRange
			if err := decode.Decode(&req); err != nil || req.AttemptIdentity != id || req.Index < 0 || req.Index >= len(content) || req.InputRef != fmt.Sprintf("input-%d", req.Index) {
				p.t.Errorf("invalid range identity: %v", err)
				fail(400)
				return
			}
			record(fmt.Sprintf("%s-%d-%d", req.Action, req.Index, req.Offset))
			data := content[req.Index]
			reply := map[string]any{"action": req.Action, "input_ref": req.InputRef, "index": req.Index, "offset": req.Offset, "length": req.Length}
			if req.Action == "verify" {
				if req.Index != len(content)-1 || req.Offset != int64(len(data)) || req.Length != 0 || req.SHA256 != "" {
					p.t.Error("invalid verify position")
				}
				if scenario == "deny-verify" {
					fail(403)
					return
				}
				send(reply)
				return
			}
			if req.Offset < 0 || req.Offset >= int64(len(data)) || req.Length != min(int64(1<<20), int64(len(data))-req.Offset) {
				p.t.Error("range exceeded content or chunk boundary")
				fail(400)
				return
			}
			segment := data[req.Offset : req.Offset+req.Length]
			reply["sha256"] = optionalDigest(segment)
			switch req.Action {
			case "read":
				if req.SHA256 != "" {
					p.t.Error("read presented a receipt")
				}
				reply["data"] = segment
				if req.Index == 1 && scenario == "revoked" {
					fail(403)
					return
				}
				if req.Index == 0 {
					switch scenario {
					case "lost-read":
						w.WriteHeader(503)
						send(map[string]any{"error": RuntimeErrorBody{Code: "SERVICE_UNAVAILABLE", Message: "unknown", Retryable: true}})
						return
					case "wrong-range":
						reply["offset"] = 1
					case "wrong-ref":
						reply["input_ref"] = "input-2"
					case "wrong-index":
						reply["index"] = 1
					case "missing-index":
						delete(reply, "index")
					case "extra-field":
						reply["url"] = "hidden"
					case "short":
						reply["data"] = segment[1:]
					case "number-array":
						reply["data"] = []int{98, 111, 100, 121}
					case "line-break":
						reply["data"] = base64.StdEncoding.EncodeToString(segment) + "\n"
					case "wrong-segment-digest":
						reply["sha256"] = strings.Repeat("a", 64)
					case "wrong-file-digest":
						other := bytes.Repeat([]byte("q"), len(segment))
						reply["data"] = other
						reply["sha256"] = optionalDigest(other)
					}
				}
			case "ack":
				if req.SHA256 != optionalDigest(segment) || receipts.Load() <= acknowledgments.Load() {
					p.t.Error("range acknowledged without exact durable receipt")
				}
				if scenario == "retry-receipt" && req.Index == 0 && firstRetry.CompareAndSwap(false, true) {
					w.WriteHeader(503)
					send(map[string]any{"error": RuntimeErrorBody{Code: "SERVICE_UNAVAILABLE", Message: "receipt lost", Retryable: true}})
					return
				}
				acknowledgments.Add(1)
				if scenario == "ack-denied" {
					fail(403)
					return
				}
				if scenario == "wrong-ack" {
					reply["sha256"] = strings.Repeat("b", 64)
				}
			default:
				p.t.Error("unexpected range action")
				fail(400)
				return
			}
			send(reply)
		default:
			p.t.Error("unexpected operation")
			fail(400)
		}
	}
	return func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(history) }
}

func TestRuntimeFreshSessionAndSegmentedReception(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, scenario := range []string{"text", "files", "retry-receipt"} {
			t.Run(string(mode)+"/"+scenario, func(t *testing.T) {
				p := newOptionalWorkerSite(t, mode, RuntimeFreshSessionFeature, nativeMarkerTest, nativeTokenTest)
				var content [][]byte
				if scenario != "text" {
					p.offered = append(p.offered, RuntimeReadOnlyInputFeature)
					p.negotiated = slices.Clone(p.offered)
					content = [][]byte{[]byte("首段\n"), bytes.Repeat([]byte("a"), (1<<20)+13), []byte("last")}
				}
				p.configure = func(a *RuntimeRunAssignedPayload) { optionalFresh(a, content...) }
				var receipts atomic.Int32
				history := optionalSessionExchange(p, content, scenario, &receipts)
				dir := t.TempDir()
				saved := make(chan RuntimeContext, 1)
				p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
					saved <- run
					session := run.FreshSession()
					if session == nil || session.RootRef != "root-123" || session.TurnRef != "turn-007" || session.AudienceRef != "audience-789" || session.IsolationRef != "isolation-456" ||
						session.PolicyVersion != 1 || len(session.History) != 2 || session.History[1].Text != "prior reply" || len(session.Inputs) != len(content) ||
						run.CanDelegateBatch() || run.CanReadDelegatedRuns() || run.Metadata[runtimeAuthorityMetadataKey] != nil {
						return RuntimeResult{}, errors.New("incorrect execution scope")
					}
					session.History[0].Text = "changed"
					if len(content) > 0 {
						session.Inputs[0].InputRef = "changed"
					}
					run.AttemptIdentity.AttemptID = testLeaseID
					run.Authority.RuntimeAttachmentID = testLeaseID
					if run.FreshSession().History[0].Text == "changed" || (len(content) > 0 && run.FreshSession().Inputs[0].InputRef == "changed") {
						return RuntimeResult{}, errors.New("mutable authority")
					}
					receive := func(ctx context.Context, in RuntimeReadOnlyInput, offset int64, data []byte) error {
						if ctx.Err() != nil || in.SizeBytes != int64(len(content[in.Index])) || in.SHA256 != optionalDigest(content[in.Index]) {
							return errors.New("bad description")
						}
						path := filepath.Join(dir, fmt.Sprintf("part-%d", in.Index))
						file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
						if err != nil {
							return err
						}
						defer file.Close()
						stat, err := file.Stat()
						if err != nil || stat.Size() != offset {
							return errors.New("noncontiguous write")
						}
						if _, err = file.Write(data); err != nil {
							return err
						}
						if err = file.Sync(); err != nil {
							return err
						}
						receipts.Add(1)
						return nil
					}
					if err := run.ReceiveReadOnlyInputs(ctx, receive); err == nil {
						return RuntimeResult{}, errors.New("read before start proof")
					}
					if err := run.ConfirmSessionStart(ctx, "invalid", "node_readonly_v1"); err == nil {
						return RuntimeResult{}, errors.New("accepted malformed proof")
					}
					if err := run.ConfirmSessionStart(ctx, optionalDigest([]byte("private session")), "node_readonly_v1"); err != nil {
						return RuntimeResult{}, err
					}
					if err := run.ConfirmSessionStart(ctx, optionalDigest([]byte("alternate")), "node_readonly_v1"); err == nil {
						return RuntimeResult{}, errors.New("rebound session")
					}
					if scenario == "text" {
						if run.Input.(RuntimeJSONMap)["message"] != "new text" {
							return RuntimeResult{}, errors.New("text content changed")
						}
					} else {
						if err := run.ReceiveReadOnlyInputs(ctx, receive); err != nil {
							return RuntimeResult{}, err
						}
						if err := run.ReceiveReadOnlyInputs(ctx, receive); err == nil {
							return RuntimeResult{}, errors.New("duplicated input delivery")
						}
					}
					return RuntimeResult{Output: map[string]any{"received": true}}, nil
				})
				got := optionalAwait(t, p.submitted)
				if got.Output["received"] != true {
					t.Fatalf("protected input unavailable: %v", got.Error)
				}
				p.awaitEmpty()
				old := optionalAwait(t, saved)
				if old.ConfirmSessionStart(context.Background(), optionalDigest([]byte("private session")), "node_readonly_v1") == nil {
					t.Fatal("retired attempt regained access")
				}
				want := []string{"start"}
				if scenario != "text" {
					want = append(want, "read-0-0", "ack-0-0")
					if scenario == "retry-receipt" {
						want = append(want, "ack-0-0")
					}
					want = append(want, "read-1-0", "ack-1-0", "read-1-1048576", "ack-1-1048576", "read-2-0", "ack-2-0", "verify-2-4")
				}
				if !slices.Equal(history(), want) {
					t.Fatalf("unexpected receipt order %v", history())
				}
				for i, data := range content {
					got, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("part-%d", i)))
					if err != nil || !bytes.Equal(got, data) {
						t.Fatalf("durable piece %d mismatch: %v", i, err)
					}
				}
			})
		}
	}
}

func TestRuntimeFreshInputStopsOnUncertainty(t *testing.T) {
	for _, scenario := range []string{"deny-start", "lost-read", "wrong-range", "wrong-ref", "wrong-index", "missing-index", "extra-field", "short", "number-array", "line-break", "wrong-segment-digest", "wrong-file-digest", "nul-body", "disk", "cancel", "wrong-ack", "ack-denied", "revoked", "deny-verify"} {
		t.Run(scenario, func(t *testing.T) {
			p := newOptionalWorkerSite(t, RuntimeTransportPull, RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature, nativeMarkerTest, nativeTokenTest)
			content := [][]byte{[]byte("body"), []byte("file")}
			if scenario == "nul-body" {
				content[0] = []byte("bo\x00dy")
			}
			p.configure = func(a *RuntimeRunAssignedPayload) { optionalFresh(a, content...) }
			var receipts atomic.Int32
			history := optionalSessionExchange(p, content, scenario, &receipts)
			var stopped atomic.Bool
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				err := run.ConfirmSessionStart(ctx, optionalDigest([]byte("private session")), "node_readonly_v1")
				if err == nil {
					err = run.ReceiveReadOnlyInputs(ctx, func(_ context.Context, in RuntimeReadOnlyInput, offset int64, data []byte) error {
						if scenario == "disk" {
							return errors.New("write failed")
						}
						if scenario == "cancel" {
							cancel()
						}
						receipts.Add(1)
						return nil
					})
				}
				if err == nil {
					return RuntimeResult{}, errors.New("uncertain material was exposed")
				}
				if run.ReceiveReadOnlyInputs(ctx, func(context.Context, RuntimeReadOnlyInput, int64, []byte) error { return nil }) == nil {
					return RuntimeResult{}, errors.New("uncertain receipt restarted")
				}
				stopped.Store(true)
				return RuntimeResult{}, errors.New("input withheld")
			})
			result := optionalAwait(t, p.submitted)
			if scenario == "nul-body" && receipts.Load() != 0 {
				t.Fatal("invalid message exposed before validation")
			}
			if !stopped.Load() || result.Status != "failed" || result.Output != nil {
				t.Fatalf("failed open: %v", result.Error)
			}
			p.awaitEmpty()
			want := []string{"start", "read-0-0"}
			switch scenario {
			case "deny-start":
				want = want[:1]
			case "ack-denied", "wrong-ack":
				want = append(want, "ack-0-0")
			case "revoked":
				want = append(want, "ack-0-0", "read-1-0")
			case "deny-verify":
				want = append(want, "ack-0-0", "read-1-0", "ack-1-0", "verify-1-4")
			}
			if got := history(); !slices.Equal(got, want) {
				t.Fatalf("continued after failed guard: %v", got)
			}
		})
	}
}
