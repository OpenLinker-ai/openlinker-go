package openlinker

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

func optionalDigest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func optionalFresh(a *RuntimeRunAssignedPayload, content ...[]byte) {
	fields := map[string]any{
		"root_ref": "root-123", "isolation_ref": "isolation-456", "audience_ref": "audience-789", "turn_ref": "turn-007",
		"history": []any{map[string]any{"role": "user", "text": "prior question"}, map[string]any{"role": "assistant", "text": "prior reply"}},
	}
	a.Input = map[string]any{"message": "new text"}
	if len(content) > 0 {
		a.Input = map[string]any{}
		inputs := make([]any, len(content))
		for i, data := range content {
			inputs[i] = map[string]any{"index": i, "input_ref": fmt.Sprintf("input-%d", i), "size_bytes": len(data), "media_type": "text/plain", "sha256": optionalDigest(data)}
		}
		fields["inputs"] = inputs
	}
	optionalAuthority(a, "fresh_session", fields)
}

func TestRuntimeProtectedAssignmentBinding(t *testing.T) {
	features := []string{RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature, RuntimeDelegatedRunReadFeature,
		RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature, RuntimeDelegationReadOnlyFeature, "delegation_parent.v1", nativeMarkerTest, nativeTokenTest}
	for _, kind := range []string{"text", "files", "parent", "child"} {
		t.Run(kind, func(t *testing.T) {
			bind := func() (*RuntimeRunAssignedPayload, map[string]any, map[string]any) {
				a := assignedRunForHello(runtimeTestHello())
				a.AgentInvocationToken = delegatedTestToken()
				key := "fresh_session"
				switch kind {
				case "text":
					optionalFresh(a)
				case "files":
					optionalFresh(a, []byte("body"), []byte("first"), []byte("second"))
				default:
					key = "delegation_batch"
					optionalAuthority(a, key, map[string]any{"role": kind})
				}
				auth := a.Metadata[runtimeAuthorityMetadataKey].(map[string]any)
				return a, auth, auth[key].(map[string]any)
			}
			ready := newFakeRuntimeClient().readyPayload()
			ready.Features = append(ready.Features, features...)
			a, _, _ := bind()
			scope, err := runtimeProtectedAssignment(*a, features, ready)
			if err != nil || scope == nil {
				t.Fatalf("legitimate authority rejected: %v", err)
			}
			for _, endpoint := range []string{"sdk", "core"} {
				for _, absent := range features {
					required := map[string]bool{}
					required[nativeMarkerTest] = kind != "parent"
					required[nativeTokenTest] = kind != "parent"
					switch kind {
					case "text":
						required[RuntimeFreshSessionFeature] = true
					case "files":
						required[RuntimeFreshSessionFeature] = true
						required[RuntimeReadOnlyInputFeature] = true
					default:
						required[RuntimeDelegationBatchFeature] = true
						required[RuntimeDelegationJoinPendingFeature] = true
						required[RuntimeDelegatedRunReadFeature] = true
						required[RuntimeDelegationReadOnlyFeature] = true
						required["delegation_parent.v1"] = kind == "parent"
					}
					if !required[absent] {
						continue
					}
					var subset []string
					for _, f := range features {
						if f != absent {
							subset = append(subset, f)
						}
					}
					opts := features
					r := *ready
					if endpoint == "sdk" {
						opts = subset
					} else {
						r.Features = append(RuntimeRequiredFeatures(), subset...)
					}
					a, _, _ = bind()
					if _, err := runtimeProtectedAssignment(*a, opts, &r); err == nil {
						t.Errorf("missing %s capability %s accepted", endpoint, absent)
					}
				}
			}
			type change func(*RuntimeRunAssignedPayload, map[string]any, map[string]any)
			cases := map[string]change{
				"caller":            func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) { auth["source"] = "caller" },
				"missing_principal": func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) { delete(auth, "principal_scope_id") },
				"profile":           func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) { auth["execution_profile"] = "browser" },
				"dynamic_policy": func(a *RuntimeRunAssignedPayload, _, _ map[string]any) {
					a.Metadata[runtimeInteractionMetadataKey] = map[string]any{"mode": "configured"}
				},
				"policy_version": func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) { auth["interaction_policy_version"] = 1 },
				"mixed_profiles": func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) {
					auth["browser_interaction_policy"] = "full"
				},
				"wrong_attempt":  func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["attempt_id"] = testLeaseID },
				"wrong_parent":   func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["run_id"] = testAttemptID },
				"wrong_fence":    func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["fencing_token"] = 2 },
				"missing_policy": func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { delete(fields, "policy_version") },
				"missing_authority": func(_ *RuntimeRunAssignedPayload, auth, _ map[string]any) {
					for _, key := range []string{"fresh_session", "delegation_batch"} {
						if _, ok := auth[key]; ok {
							auth[key] = nil
						}
					}
				},
				"unknown": func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["user_id"] = testAgentID },
				"mixed": func(_ *RuntimeRunAssignedPayload, auth, fields map[string]any) {
					auth["fresh_session"] = fields
					auth["delegation_batch"] = fields
				},
			}
			if kind == "text" || kind == "files" {
				cases["unsafe_ref"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["root_ref"] = "../old" }
				cases["foreign_role"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
					fields["history"] = []any{map[string]any{"role": "system", "text": "privileged"}}
				}
				cases["empty_history_message"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
					fields["history"] = []any{map[string]any{"role": "user", "text": ""}}
				}
				cases["missing_turn"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { delete(fields, "turn_ref") }
				cases["no_audience"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["audience_ref"] = "" }
				cases["missing_isolation"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { delete(fields, "isolation_ref") }
				cases["oversize_ref"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
					fields["turn_ref"] = strings.Repeat("x", 129)
				}
				for name, turns := range map[string][]string{
					"missing_answer":  {"question"},
					"nul_history":     {"que\x00stion", "answer"},
					"wrong_order":     {"answer", "question"},
					"single_too_long": {strings.Repeat("x", 4001), "answer"},
					"total_too_long":  {strings.Repeat("问", 4000), strings.Repeat("答", 4000)},
					"ten_pairs_limit": {"question", "answer"},
				} {
					cases[name] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
						count := 1
						if name == "total_too_long" {
							count = 3
						}
						if name == "ten_pairs_limit" {
							count = 11
						}
						history := []any{}
						for range count {
							for i, body := range turns {
								role := "user"
								if (i == 1) != (name == "wrong_order") {
									role = "assistant"
								}
								history = append(history, map[string]any{"role": role, "text": body})
							}
						}
						fields["history"] = history
					}
				}
			}
			switch kind {
			case "parent", "child":
				cases["role"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["role"] = "owner" }
				cases["unknown_version"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) { fields["policy_version"] = 2 }
			case "text":
				cases["missing_message"] = func(a *RuntimeRunAssignedPayload, _, _ map[string]any) { delete(a.Input, "message") }
				cases["nul_message"] = func(a *RuntimeRunAssignedPayload, _, _ map[string]any) { a.Input["message"] = "new\x00text" }
				cases["oversize_message"] = func(a *RuntimeRunAssignedPayload, _, _ map[string]any) {
					a.Input["message"] = strings.Repeat("问", 4001)
				}
			case "files":
				cases["unauthorized_payload"] = func(a *RuntimeRunAssignedPayload, _, _ map[string]any) { a.Input["prior"] = "additional" }
				cases["plaintext_side_channel"] = func(a *RuntimeRunAssignedPayload, _, _ map[string]any) { a.Input["message"] = "not authorized" }
				for _, entry := range []struct {
					name  string
					at    int
					key   string
					value any
				}{
					{"unordered", 1, "index", 2}, {"empty", 0, "size_bytes", 0}, {"large", 1, "size_bytes", 10 << 20},
					{"size_missing", 1, "size_bytes", nil}, {"path", 1, "input_ref", "https://example.invalid/file"},
					{"duplicate_ref", 2, "input_ref", "input-1"}, {"wrong_type", 1, "media_type", "text/html"},
					{"body_type", 0, "media_type", "image/png"}, {"bad_digest", 0, "sha256", strings.Repeat("A", 64)},
					{"index_missing", 0, "index", nil}, {"url", 0, "source_url", "file:secret"},
				} {
					cases[entry.name] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
						item := fields["inputs"].([]any)[entry.at].(map[string]any)
						if entry.value == nil {
							delete(item, entry.key)
						} else {
							item[entry.key] = entry.value
						}
					}
				}
				cases["body_only"] = func(_ *RuntimeRunAssignedPayload, _, fields map[string]any) {
					fields["inputs"] = fields["inputs"].([]any)[:1]
				}
			}
			for name, mutate := range cases {
				t.Run(name, func(t *testing.T) {
					a, auth, fields := bind()
					mutate(a, auth, fields)
					if scope, err := runtimeProtectedAssignment(*a, features, ready); err == nil || scope != nil {
						t.Error("invalid protected assignment admitted")
					}
				})
			}
		})
	}
}

func TestRuntimeProtectedLegacyAndChildAccess(t *testing.T) {
	for _, kind := range []string{"legacy", "old-core", "child"} {
		t.Run(kind, func(t *testing.T) {
			features := []string{RuntimeDelegatedRunReadFeature}
			if kind != "legacy" {
				features = append(features, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature, RuntimeDelegationReadOnlyFeature, nativeMarkerTest, nativeTokenTest)
			}
			p := newOptionalWorkerSite(t, RuntimeTransportPull, features...)
			if kind == "old-core" {
				p.negotiated = nil
			}
			p.configure = func(a *RuntimeRunAssignedPayload) {
				if kind == "child" {
					optionalAuthority(a, "delegation_batch", map[string]any{"role": "child"})
				}
				a.Input[runtimeAuthorityMetadataKey] = map[string]any{"source": "core", "delegation_batch": map[string]any{"role": "parent"}}
				a.Metadata["fresh_session"] = map[string]any{"root_ref": "caller-root"}
				a.Metadata["delegation_batch"] = map[string]any{"role": "parent"}
			}
			p.start(func(ctx context.Context, run RuntimeContext) (RuntimeResult, error) {
				if run.CanDelegateBatch() || run.IsDelegatedBatchChild() != (kind == "child") || run.FreshSession() != nil ||
					run.CanReadDelegatedRuns() != (kind != "child") {
					t.Error("caller data or capability presence determined access")
				}
				if _, err := run.GetDelegatedBatch(ctx, "batch-1", 0); err == nil {
					t.Error("disabled read succeeded")
				}
				if kind == "child" {
					if _, err := run.CallAgent(ctx, testTargetAgentID, map[string]any{"message": "call"}, RuntimeCallOptions{IdempotencyKey: "untrusted"}); err == nil {
						t.Error("nested call allowed")
					}
				}
				return RuntimeResult{Output: map[string]any{"ok": true}}, nil
			})
			got := optionalAwait(t, p.submitted)
			if got.Output["ok"] != true {
				t.Errorf("%s failed: %v", kind, got.Error)
			}
			p.awaitEmpty()
		})
	}
}
