package openlinker

import (
	"slices"
	"testing"
)

func TestRuntimeNativeIsolationBinding(t *testing.T) {
	if RuntimeNativeIsolationFeature != nativeMarkerTest || RuntimeNativeBindingPrefix != nativePrefixTest {
		t.Fatal("different wire names")
	}
	for name, values := range nativeDamagedTest() {
		t.Run(name, func(t *testing.T) {
			before := slices.Clone(values)
			if got, ok := RuntimeNativeIsolationBinding(values); ok || got != "" || !slices.Equal(before, values) {
				t.Error("invalid isolation proof accepted or input changed")
			}
		})
	}
	for _, token := range []string{nativeTokenTest, nativeSecondTest, nativePrefixTest + "0000000000000000000000000000000000000000000000000000000000000001"} {
		for _, values := range [][]string{{nativeMarkerTest, token}, {"other.native_binding", token, "another", nativeMarkerTest, "native.v2"}} {
			before := slices.Clone(values)
			if got, ok := RuntimeNativeIsolationBinding(values); !ok || got != token || !slices.Equal(before, values) {
				t.Error("valid proof was lost or truncated")
			}
		}
	}
}
