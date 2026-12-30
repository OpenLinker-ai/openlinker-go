package openlinker

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRuntimePullReattachesAfterTransientGatewayErrors(t *testing.T) {
	p := optionalJoinWorker(t, RuntimeTransportPull)
	var attempts, handlers atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/agent-runtime/sessions" {
			switch attempts.Add(1) {
			case 1:
				http.Error(w, "unavailable", 503)
				return
			case 2:
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(502)
				_, _ = io.WriteString(w, "<p>bad gateway</p>")
				return
			case 3:
				http.Error(w, "busy", 429)
				return
			case 4:
				http.Error(w, "timeout", 504)
				return
			}
		}
		p.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	p.baseURL = server.URL
	p.start(func(ctx context.Context, rc RuntimeContext) (RuntimeResult, error) {
		handlers.Add(1)
		return RuntimeResult{Output: map[string]any{"resumed": true}}, nil
	})
	if optionalAwait(t, p.submitted).Output["resumed"] != true || attempts.Load() != 5 || handlers.Load() != 1 {
		t.Fatal("failed to attach exactly once after temporary failures")
	}
	p.awaitEmpty()
}

func TestRuntimeGatewayRejectsAmbiguousData(t *testing.T) {
	for _, sample := range []string{"temporary", "[", "null", " false ", "\"unavailable\"", "{\"error\":{}}"} {
		err := parseRuntimeError(&http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(sample))})
		if err == nil || retryInteraction(err) {
			t.Error("malformed Runtime JSON became a retryable gateway response")
		}
	}
	for _, sample := range []struct {
		status int
		body   string
		fatal  bool
	}{
		{503, "temporary-upstream-detail", false},
		{502, "<html>temporary-upstream-detail</html>", false},
		{429, "temporary-upstream-detail", false},
		{403, "temporary-upstream-detail", true},
		{503, `{"error":{"code":"UNAUTHORIZED"},"error":{}}`, true},
		{503, `{"error":{`, true},
	} {
		err := parseRuntimeError(&http.Response{StatusCode: sample.status, Body: io.NopCloser(strings.NewReader(sample.body))})
		if err == nil || errors.Is(err, ErrRuntimeProtocolMismatch) != sample.fatal || retryInteraction(err) == sample.fatal || strings.Contains(err.Error(), "temporary-upstream-detail") {
			t.Errorf("status %d unexpected error classification %v", sample.status, err)
		}
	}
}
