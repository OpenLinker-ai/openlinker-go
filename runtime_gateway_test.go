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
			case 5:
				w.Header().Set("Content-Type", "text/html; charset=UTF-8")
				w.WriteHeader(403)
				_, _ = io.WriteString(w, "<p>proxy</p>")
				return
			case 6:
				http.Error(w, "upstream not routed", 404)
				return
			case 7:
				http.Error(w, "upstream size exceeded", 413)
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
	if optionalAwait(t, p.submitted).Output["resumed"] != true || attempts.Load() != 8 || handlers.Load() != 1 {
		t.Fatal("failed to attach exactly once after temporary failures")
	}
	p.awaitEmpty()
}

func TestRuntimeGatewayRejectsAmbiguousData(t *testing.T) {
	for _, media := range []string{"application/octet-stream", "application/xhtml+xml", "text/xml", "text/html; charset=utf-8"} {
		err := parseRuntimeError(&http.Response{StatusCode: 413, Header: http.Header{"Content-Type": {media}}, Body: io.NopCloser(strings.NewReader("<p>private proxy detail</p>"))})
		var status *Error
		if !errors.As(err, &status) || status.StatusCode != 413 || retryInteraction(err) || runtimeErrorIsPermanent(err) || durableRuntimeErrorIsFatal(err) || strings.Contains(err.Error(), "private proxy detail") {
			t.Errorf("unexpected %s gateway response %v", media, err)
		}
	}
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
		{403, "temporary-upstream-detail", false},
		{404, "<html>temporary-upstream-detail</html>", false},
		{413, "temporary-upstream-detail", false},
		{403, `{"error":{"code":"FORBIDDEN","code":"FORBIDDEN","message":"blocked"}}`, true},
		{503, `{"error":{"code":"UNAUTHORIZED"},"error":{}}`, true},
		{503, `{"error":{`, true},
	} {
		err := parseRuntimeError(&http.Response{StatusCode: sample.status, Body: io.NopCloser(strings.NewReader(sample.body))})
		retryable := !sample.fatal && (sample.status == 429 || sample.status >= 500)
		if err == nil || errors.Is(err, ErrRuntimeProtocolMismatch) != sample.fatal || retryInteraction(err) != retryable || strings.Contains(err.Error(), "temporary-upstream-detail") {
			t.Errorf("status %d unexpected error classification %v", sample.status, err)
		}
		if !sample.fatal {
			var status *Error
			if !errors.As(err, &status) || status.StatusCode != sample.status || status.Code != "" || len(status.ResponseBody) > 0 || status.Details != nil || runtimeErrorIsPermanent(err) || durableRuntimeErrorIsFatal(err) {
				t.Errorf("status %d lost its bounded gateway failure", sample.status)
			}
		}
	}
	err := parseRuntimeError(&http.Response{StatusCode: 403, Header: http.Header{"Content-Type": {"text/plain"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"FORBIDDEN","message":"permission denied"}}`))})
	if !runtimeErrorIsPermanent(err) || retryInteraction(err) || runtimeErrorCode(err) != "FORBIDDEN" {
		t.Fatal("a real authorization decision was treated as a gateway outage")
	}
}
