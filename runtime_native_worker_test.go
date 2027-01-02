package openlinker

import (
	"context"
	"encoding/json"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeNativeWorkerRefusesBeforeAck(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportPull, RuntimeTransportWebSocket} {
		for _, kind := range []string{"root", "files", "child"} {
			for _, path := range []string{"old-core", "different", "unverified-extra"} {
				t.Run(string(mode)+"/"+kind+"/"+path, func(t *testing.T) {
					features := append(nativeRolesTest(kind), nativeMarkerTest, nativeTokenTest)
					p := newOptionalWorkerSite(t, mode, features...)
					p.configure = func(a *RuntimeRunAssignedPayload) { nativeOfferTest(a, kind) }
					p.negotiated = nativeRolesTest(kind)
					switch path {
					case "different":
						p.negotiated = append(p.negotiated, nativeMarkerTest, nativeSecondTest)
					case "unverified-extra":
						p.negotiated = append(p.negotiated, nativeMarkerTest, nativeTokenTest, "native_binding.v2.unknown")
					}
					var calls atomic.Int32
					p.start(func(context.Context, RuntimeContext) (RuntimeResult, error) {
						calls.Add(1)
						return RuntimeResult{Output: map[string]any{"leak": true}}, nil
					})
					select {
					case r := <-p.rejected:
						if r.ReasonCode != RuntimeRejectRequiredFeatureMissing {
							t.Fatal("unexpected rejection")
						}
					case <-p.submitted:
						t.Fatal("unverified protected input reached handler or result")
					case <-time.After(4 * time.Second):
						t.Fatal("protected assignment was not rejected")
					}
					p.awaitEmpty()
					if p.acknowledged.Load() != 0 || calls.Load() != 0 || p.events.Load() != 0 || p.results.Load() != 0 {
						t.Error("rejected assignment had observable side effects")
					}
				})
			}
		}
	}
}

func TestRuntimeNativeWorkerKeepsOrdinaryAndParent(t *testing.T) {
	for _, mode := range []RuntimeTransportMode{RuntimeTransportWebSocket, RuntimeTransportPull} {
		for _, kind := range []string{"ordinary", "parent", "dual-parent", "child"} {
			t.Run(string(mode)+"/"+kind, func(t *testing.T) {
				features := append(nativeRolesTest("root"), nativeMarkerTest, nativeTokenTest)
				if kind == "parent" {
					features = append(features, nativeRolesTest("parent")...)
				}
				if kind == "dual-parent" || kind == "child" {
					features = append(features, nativeRolesTest("child")...)
				}
				if kind == "dual-parent" {
					features = append(features, RuntimeDelegationParentFeature)
				}
				p := newOptionalWorkerSite(t, mode, features...)
				if kind == "ordinary" {
					p.negotiated = nil
				}
				if kind == "parent" {
					p.negotiated = nativeRolesTest("parent")
				}
				p.configure = func(a *RuntimeRunAssignedPayload) {
					if kind == "dual-parent" {
						optionalBatchParent(a)
					} else {
						nativeOfferTest(a, kind)
					}
				}
				p.start(func(ctx context.Context, r RuntimeContext) (RuntimeResult, error) {
					shouldParent := kind == "parent" || kind == "dual-parent"
					if r.CanDelegateBatch() != shouldParent || r.IsDelegatedBatchChild() != (kind == "child") || r.FreshSession() != nil {
						t.Error("unrelated capabilities changed handler identity")
					}
					stored, err := p.store.AssignmentPayload(testAttemptID)
					wire, merr := json.Marshal(stored)
					var fields map[string]any
					if err != nil || merr != nil || json.Unmarshal(wire, &fields) != nil {
						t.Error("assignment unavailable")
					}
					token, present := fields["native_binding"]
					if present != (kind == "child") || present && token != nativeTokenTest {
						t.Error("encrypted assignment did not pin exactly the protected role")
					}
					return RuntimeResult{Output: map[string]any{"ok": true}}, nil
				})
				if r := optionalAwait(t, p.submitted); r.Status != "success" || r.Output["ok"] != true {
					t.Fatal("eligible handler failed")
				}
				p.awaitEmpty()
				if p.acknowledged.Load() != 1 {
					t.Fatal("unexpected ack count")
				}
			})
		}
	}
}

func TestRuntimeNativeWorkerBindingChange(t *testing.T) {
	for _, path := range []string{"pull", "ws-withdrawn", "reconnect", "same"} {
		t.Run(path, func(t *testing.T) {
			mode := RuntimeTransportWebSocket
			if path == "pull" {
				mode = RuntimeTransportPull
			}
			p := newOptionalWorkerSite(t, mode, append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest)...)
			p.configure = func(a *RuntimeRunAssignedPayload) { nativeOfferTest(a, "child") }
			armed := make(chan context.Context, 1)
			resuming := make(chan struct{}, 1)
			release := make(chan struct{}, 1)
			var calls atomic.Int32
			p.onResume = func() {
				select {
				case resuming <- struct{}{}:
				default:
				}
			}
			p.start(func(ctx context.Context, r RuntimeContext) (RuntimeResult, error) {
				calls.Add(1)
				armed <- ctx
				select {
				case <-ctx.Done():
					if r.Emit("protected.progress", map[string]any{"late": true}) == nil {
						t.Error("late event accepted")
					}
				case <-release:
				}
				return RuntimeResult{Output: map[string]any{"sensitive": true}}, nil
			})
			ctx := optionalAwait(t, armed)
			if path != "same" {
				changed := slices.Clone(p.negotiated)
				changed[len(changed)-1] = nativeSecondTest
				if path == "ws-withdrawn" {
					changed = nativeRolesTest("child")
				}
				p.nextFeatures.Store(&changed)
			}
			if mode == RuntimeTransportWebSocket {
				_ = p.socket.Load().Close()
				optionalAwait(t, resuming)
			}
			if path == "same" {
				if ctx.Err() != nil {
					t.Fatal("equivalent binding canceled an authorized attempt")
				}
				release <- struct{}{}
			} else {
				select {
				case <-ctx.Done():
				case <-time.After(1200 * time.Millisecond):
					release <- struct{}{}
					t.Fatal("different binding failed to cancel active handler")
				}
			}
			r := optionalAwait(t, p.submitted)
			if path == "same" {
				if r.Output["sensitive"] != true || r.Status != "success" {
					t.Fatal("same binding could not complete")
				}
			} else if r.Output != nil || r.Status != "failed" || r.Error == nil || r.Error.ErrorCode != "RUNTIME_REQUIRED_FEATURE_MISSING" {
				t.Fatal("lost binding exposed previous output")
			}
			p.awaitEmpty()
			if calls.Load() != 1 || p.events.Load() != 0 || p.results.Load() != 1 {
				t.Fatal("unexpected replay or protected data")
			}
		})
	}
}
