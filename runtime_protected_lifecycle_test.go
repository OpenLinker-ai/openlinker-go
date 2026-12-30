package openlinker

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeProtectedRetiredHeartbeatCannotReplaceReady(t *testing.T) {
	for _, narrowed := range []bool{false, true} {
		client := newFakeRuntimeClient()
		store, err := OpenFileRuntimeStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		node := newRuntimeWorkerForTest("", client, nil)
		node.store = store
		old := client.readyPayload()
		current := client.readyPayload()
		current.AttachmentID = runtimeSDKTestUUID(81)
		fresh := &runtimeProtection{features: []string{RuntimeFreshSessionFeature}, nativeBinding: nativeTokenTest}
		if narrowed {
			old.Features = append(old.Features, RuntimeFreshSessionFeature, nativeMarkerTest, nativeTokenTest)
		} else {
			current.Features = append(current.Features, RuntimeFreshSessionFeature, nativeMarkerTest, nativeTokenTest)
		}
		node.setRuntimeReady(old)
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		client.heartbeatFn = func(context.Context, RuntimeHelloPayload) (*RuntimeReadyPayload, error) {
			node.setRuntimeReady(current)
			if !narrowed {
				node.active = map[string]*activeRuntimeAttempt{
					testAttemptID: {protection: fresh, ctx: ctx, cancel: cancel},
				}
			}
			return old, nil
		}
		if err := node.heartbeatOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if node.ready.AttachmentID != current.AttachmentID || fresh.permitted(node.ready) == narrowed || ctx.Err() != nil {
			t.Errorf("old heartbeat replaced current capability state (narrowed=%v)", narrowed)
		}
	}
}

func TestRuntimeProtectedRechecksFeaturesBeforeResume(t *testing.T) {
	p := optionalJoinWorker(t, RuntimeTransportWebSocket)
	entered := make(chan struct{}, 1)
	check := make(chan func() bool, 1)
	fenced := make(chan bool, 1)
	p.onResume = func() {
		select {
		case test := <-check:
			fenced <- test()
		default:
		}
	}
	p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
		check <- func() bool { return ctx.Err() != nil && !run.CanDelegateBatch() }
		entered <- struct{}{}
		<-ctx.Done()
		return RuntimeResult{Output: map[string]any{"privileged": true}}, nil
	})
	optionalAwait(t, entered)
	p.narrow.Store(true)
	_ = p.socket.Load().Close()
	if !optionalAwait(t, fenced) {
		t.Error("handler retained a withdrawn capability while waiting for resume")
	}
	if got := optionalAwait(t, p.submitted); got.Status != "failed" || got.Output != nil {
		t.Error("revoked result exposed")
	}
	p.awaitEmpty()
}

func TestRuntimeProtectedLifecycleNarrowsAfterAttachment(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		t.Run(string(mode), func(t *testing.T) {
			p := optionalJoinWorker(t, mode)
			p.onReady = func(ready RuntimeReadyPayload) {
				for i, feature := range ready.Features {
					if feature == "delegation_batch.v1" {
						ready.Features[i] = "tampered"
					}
				}
			}
			entered := make(chan struct{}, 1)
			finished := make(chan bool, 1)
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if !run.CanDelegateBatch() {
					return RuntimeResult{}, errors.New("ready callback mutated negotiation")
				}
				entered <- struct{}{}
				select {
				case <-ctx.Done():
					_, err := run.GetDelegatedBatch(context.Background(), optionalBatchRef, 0)
					finished <- err != nil && !run.CanDelegateBatch() && run.Emit("protected.progress", map[string]any{"state": "late"}) != nil
				case <-time.After(3 * time.Second):
					finished <- false
				}
				return RuntimeResult{Output: map[string]any{"privileged": true}}, nil
			})
			optionalAwait(t, entered)
			p.narrow.Store(true)
			if mode == RuntimeTransportWebSocket {
				_ = p.socket.Load().Close()
			}
			if !optionalAwait(t, finished) {
				t.Fatal("capability narrowing did not fence the old handler")
			}
			result := optionalAwait(t, p.submitted)
			if result.Status != "failed" || result.Output != nil {
				t.Fatal("lost authority produced a success result")
			}
			p.awaitEmpty()
		})
	}
}

func TestRuntimeProtectedSessionRaces(t *testing.T) {
	p := newOptionalWorkerSite(t, RuntimeTransportPull, RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature, nativeMarkerTest, nativeTokenTest)
	content := [][]byte{[]byte("body"), []byte("file")}
	p.configure = func(a *RuntimeRunAssignedPayload) { optionalFresh(a, content...) }
	var receipts atomic.Int32
	history := optionalSessionExchange(p, content, "files", &receipts)
	p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
		for _, start := range []bool{true, false} {
			var group sync.WaitGroup
			var accepted atomic.Int32
			gate := make(chan struct{})
			for range 100 {
				group.Add(1)
				go func() {
					defer group.Done()
					<-gate
					var err error
					if start {
						err = run.ConfirmSessionStart(ctx, optionalDigest([]byte("private session")), "node_readonly_v1")
					} else {
						err = run.ReceiveReadOnlyInputs(ctx, func(context.Context, RuntimeReadOnlyInput, int64, []byte) error { receipts.Add(1); return nil })
					}
					if err == nil {
						accepted.Add(1)
					}
				}()
			}
			close(gate)
			group.Wait()
			if accepted.Load() != 1 {
				return RuntimeResult{}, errors.New("concurrent session stage not unique")
			}
		}
		return RuntimeResult{Output: map[string]any{"received": true}}, nil
	})
	got := optionalAwait(t, p.submitted)
	p.awaitEmpty()
	if got.Output["received"] != true || receipts.Load() != 2 || len(history()) != 6 {
		t.Fatalf("session races changed segment delivery: %v", history())
	}
}

func TestRuntimeOptionalBoundaries(t *testing.T) {
	files := token.NewFileSet()
	for _, name := range []string{"protected_assignment", "protected_transport", "readonly_input", "delegation_batch", "join", "optional_json"} {
		path := "runtime_" + name + ".go"
		f, err := parser.ParseFile(files, path, nil, parser.ParseComments)
		if err != nil {
			t.Error(err)
			continue
		}
		if f.Name.Name != "openlinker" || len(f.Comments) != 0 {
			t.Errorf("unexpected package or source comments in %s", path)
		}
		for _, imp := range f.Imports {
			if strings.Contains(imp.Path.Value, "github.com/OpenLinker-ai/") || strings.Contains(imp.Path.Value, "os/exec") {
				t.Errorf("unexpected upper-layer or process import in %s", path)
			}
		}
		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.TYPE {
				continue
			}
			for _, spec := range gen.Specs {
				typ := spec.(*ast.TypeSpec)
				if typ.Name.IsExported() && !strings.HasPrefix(typ.Name.Name, "Runtime") {
					t.Errorf("exported Runtime type missing prefix in %s", path)
				}
			}
		}
	}
}
