package openlinker

import (
	"slices"
	"strings"
	"testing"
)

const nativeMarkerTest = "native_isolation.v1"
const nativePrefixTest = "native_binding.v1."
const nativeTokenTest = nativePrefixTest + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
const nativeSecondTest = nativePrefixTest + "abcde0123456789fabcde0123456789fabcde0123456789fabcde0123456789f"

func nativeDamagedTest() map[string][]string {
	return map[string][]string{
		"none":            nil,
		"only-flag":       {nativeMarkerTest},
		"only-proof":      {nativeTokenTest},
		"zero":            {nativeMarkerTest, nativePrefixTest + strings.Repeat("0", 64)},
		"empty":           {nativeMarkerTest, nativePrefixTest},
		"short":           {nativeMarkerTest, nativeTokenTest[:len(nativeTokenTest)-1]},
		"long":            {nativeMarkerTest, nativeTokenTest + "0"},
		"capital":         {nativeMarkerTest, nativePrefixTest + strings.Repeat("F", 64)},
		"not-hex":         {nativeMarkerTest, nativePrefixTest + strings.Repeat("g", 64)},
		"unicode":         {nativeMarkerTest, nativePrefixTest + strings.Repeat("零", 64)},
		"double":          {nativeMarkerTest, nativeTokenTest, nativeTokenTest},
		"double-flag":     {nativeMarkerTest, nativeTokenTest, nativeMarkerTest},
		"another":         {nativeMarkerTest, nativeTokenTest, nativeSecondTest},
		"bad-extra":       {nativeMarkerTest, nativeTokenTest, nativePrefixTest + "short"},
		"old-extra":       {nativeMarkerTest, nativeTokenTest, "native_binding.v0.a"},
		"future-extra":    {nativeMarkerTest, nativeTokenTest, "native_isolation.v2"},
		"alias":           {nativeMarkerTest, nativeTokenTest, "NATIVE_binding"},
		"flag-alias":      {nativeMarkerTest, nativeTokenTest, "Native_IsolatION.v1"},
		"space":           {nativeMarkerTest, nativeTokenTest + " "},
		"newline":         {nativeMarkerTest, nativeTokenTest, "\n" + nativeSecondTest},
		"tab":             {nativeMarkerTest, nativeTokenTest, "\t" + nativeMarkerTest},
		"wide-space":      {nativeMarkerTest, nativeTokenTest, "\u3000" + nativeTokenTest},
		"reserved-suffix": {nativeMarkerTest, nativeTokenTest, "native_isolation-compat"},
	}
}

func nativeRolesTest(kind string) []string {
	switch kind {
	case "root":
		return []string{RuntimeFreshSessionFeature}
	case "files":
		return []string{RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature}
	case "child":
		return []string{RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature, RuntimeDelegationReadOnlyFeature}
	case "parent":
		return []string{RuntimeDelegatedRunReadFeature, RuntimeDelegationBatchFeature, RuntimeDelegationJoinPendingFeature}
	}
	panic("unknown synthetic role")
}

func nativeOfferTest(a *RuntimeRunAssignedPayload, kind string) {
	switch kind {
	case "root":
		optionalFresh(a)
	case "files":
		optionalFresh(a, []byte("synthetic body"), []byte("synthetic file"))
	case "child":
		optionalAuthority(a, "delegation_batch", map[string]any{"role": "child"})
	case "parent":
		optionalBatchParent(a)
	}
}

func TestRuntimeNativeIsolationConfiguration(t *testing.T) {
	for _, kind := range []string{"root", "files", "child"} {
		features := nativeRolesTest(kind)
		for name, proof := range nativeDamagedTest() {
			t.Run(kind+"/"+name, func(t *testing.T) {
				raw := append(slices.Clone(features), proof...)
				if _, err := normalizeRuntimeOptionalFeatures(raw); err == nil {
					t.Error("invalid protected worker configuration accepted")
				}
				hello := runtimeTestHello()
				hello.Features = append(hello.Features, raw...)
				if validateRuntimeHello(hello) == nil {
					t.Error("invalid protected hello accepted")
				}
			})
		}
	}
	for _, raw := range [][]string{{nativeMarkerTest}, {nativeTokenTest}, {nativeTokenTest, nativeMarkerTest}, {"native_binding.future"}, {RuntimeReadOnlyInputFeature, nativeMarkerTest, nativeTokenTest}} {
		if _, err := normalizeRuntimeOptionalFeatures(raw); err == nil {
			t.Error("orphaned proof or input support accepted")
		}
	}
	for _, raw := range [][]string{nil, {RuntimeDelegatedRunReadFeature}, nativeRolesTest("parent"), append(nativeRolesTest("child"), nativeMarkerTest, nativeTokenTest), append(nativeRolesTest("root"), nativeMarkerTest, nativeTokenTest), append(nativeRolesTest("files"), nativeTokenTest, nativeMarkerTest), append(nativeRolesTest("child"), RuntimeDelegationParentFeature, RuntimeFreshSessionFeature, RuntimeReadOnlyInputFeature, nativeMarkerTest, nativeTokenTest)} {
		before := slices.Clone(raw)
		if normalized, err := normalizeRuntimeOptionalFeatures(raw); err != nil || !slices.Equal(before, raw) || !hasRuntimeFeatures(normalized, raw) || !slices.IsSorted(normalized) {
			t.Errorf("valid capabilities changed or rejected: %v", err)
		}
	}
}

func TestRuntimeNativeIsolationBothEndpoints(t *testing.T) {
	for _, kind := range []string{"root", "files", "child"} {
		for _, endpoint := range []string{"worker", "core"} {
			cases := nativeDamagedTest()
			cases["changed"] = []string{nativeMarkerTest, nativeSecondTest}
			for name, proof := range cases {
				t.Run(kind+"/"+endpoint+"/"+name, func(t *testing.T) {
					a := assignedRunForHello(runtimeTestHello())
					nativeOfferTest(a, kind)
					a.Metadata["native_binding"] = nativeTokenTest
					local := append(nativeRolesTest(kind), nativeMarkerTest, nativeTokenTest)
					ready := newFakeRuntimeClient().readyPayload()
					ready.Features = append(ready.Features, local...)
					live, err := runtimeProtectedAssignment(*a, local, ready)
					if err != nil || live == nil || !live.permitted(ready) {
						t.Fatalf("valid protected assignment rejected: %v", err)
					}
					broken := append(nativeRolesTest(kind), proof...)
					if endpoint == "worker" {
						local = broken
					} else {
						ready.Features = append(RuntimeRequiredFeatures(), broken...)
						if live.permitted(ready) {
							t.Error("active protected attempt retained authorization")
						}
					}
					if scope, err := runtimeProtectedAssignment(*a, local, ready); scope != nil || err == nil {
						t.Error("one-sided or ambiguous proof authorized protected assignment")
					}
				})
			}
		}
	}
}
