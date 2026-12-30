package openlinker

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestRuntimeProtectedRoleNegotiation(t *testing.T) {
	const parent = "delegation_parent.v1"
	for _, mode := range []RuntimeTransportMode{RuntimeTransportWebSocket, RuntimeTransportPull} {
		for _, scenario := range []string{"dual", "child-only", "old-core", "server-only", "lost-readonly", "parent-only"} {
			t.Run(string(mode)+"/"+scenario, func(t *testing.T) {
				p := optionalJoinWorker(t, mode)
				if scenario != "parent-only" {
					p.offered = append(p.offered, RuntimeDelegationReadOnlyFeature, nativeMarkerTest, nativeTokenTest)
					if scenario != "child-only" && scenario != "server-only" {
						p.offered = append(p.offered, parent)
					}
					switch scenario {
					case "dual", "server-only":
						p.negotiated = append(p.negotiated, RuntimeDelegationReadOnlyFeature, parent, nativeMarkerTest, nativeTokenTest)
					case "lost-readonly":
						p.negotiated = append(p.negotiated, parent)
					case "child-only":
						p.negotiated = append(p.negotiated, RuntimeDelegationReadOnlyFeature, nativeMarkerTest, nativeTokenTest)
					default:
						p.negotiated = append(p.negotiated, RuntimeDelegationReadOnlyFeature)
					}
				}
				accepts := slices.Contains([]string{"dual", "parent-only"}, scenario)
				p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
					if !accepts || !run.CanDelegateBatch() || run.IsDelegatedBatchChild() {
						t.Error("unexpected parent handler")
					}
					return RuntimeResult{Output: map[string]any{"ok": true}}, nil
				})
				select {
				case r := <-p.rejected:
					if accepts || r.ReasonCode != RuntimeRejectRequiredFeatureMissing {
						t.Fatal("wrong role rejected")
					}
				case r := <-p.submitted:
					if !accepts || r.Output["ok"] != true {
						t.Fatal("child or narrowed host ran parent assignment")
					}
				case <-time.After(5 * time.Second):
					t.Fatal("missing role decision")
				}
				p.awaitEmpty()
			})
		}
	}
}
