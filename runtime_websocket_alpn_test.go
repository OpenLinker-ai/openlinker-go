package openlinker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newRuntimeHTTP2WebSocketServer(t *testing.T, upgrades *atomic.Int64) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if websocket.IsWebSocketUpgrade(request) {
			conn, err := upgrader.Upgrade(w, request, nil)
			if err != nil {
				return
			}
			upgrades.Add(1)
			_, _, _ = conn.ReadMessage()
			_ = conn.Close()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func runtimeHTTP2TestTransport(server *httptest.Server) *http.Transport {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	return transport
}

func TestRuntimeWebSocketProbeSucceedsAfterSharedTransportNegotiatedHTTP2(t *testing.T) {
	var upgrades atomic.Int64
	server := newRuntimeHTTP2WebSocketServer(t, &upgrades)
	transport := runtimeHTTP2TestTransport(server)
	httpClient := &http.Client{Transport: transport}
	runtimeClient, err := NewRuntime(server.URL, WithHTTPClient(httpClient), WithAgentToken("ol_agent_v2"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := httpClient.Get(server.URL + "/api/v1/agent-runtime/commands")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.ProtoMajor != 2 {
		t.Fatalf("pull request protocol = %s, want HTTP/2", response.Proto)
	}
	if !slices.Contains(transport.TLSClientConfig.NextProtos, "h2") {
		t.Fatalf("shared transport ALPN = %v, want net/http to have added h2", transport.TLSClientConfig.NextProtos)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = runtimeClient.ProbeRuntimeWebSocket(ctx); err != nil {
		t.Fatalf("WebSocket probe after HTTP/2 pull request: %v", err)
	}
	if err = runtimeClient.ProbeRuntimeWebSocket(ctx); err != nil {
		t.Fatalf("repeated WebSocket probe: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for upgrades.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := upgrades.Load(); got != 2 {
		t.Fatalf("server WebSocket upgrades = %d, want 2", got)
	}
	if !slices.Contains(transport.TLSClientConfig.NextProtos, "h2") {
		t.Fatalf("WebSocket dial changed shared transport ALPN to %v", transport.TLSClientConfig.NextProtos)
	}
	response, err = httpClient.Get(server.URL + "/api/v1/agent-runtime/commands")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.ProtoMajor != 2 {
		t.Fatalf("pull request protocol after probe = %s, want HTTP/2", response.Proto)
	}
}

func TestRuntimeWebSocketTLSConfigForcesHTTP1WithoutMutatingTransport(t *testing.T) {
	roots := x509.NewCertPool()
	certificate := tls.Certificate{Certificate: [][]byte{{1, 2, 3}}}
	base := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      roots,
		Certificates: []tls.Certificate{certificate},
		ServerName:   "core.example.test",
		NextProtos:   []string{"h2", "http/1.1"},
	}
	transport := &http.Transport{TLSClientConfig: base}
	got := runtimeWebSocketTLSConfig(transport)
	if got == base {
		t.Fatal("WebSocket TLS config shares the transport config")
	}
	if !slices.Equal(got.NextProtos, []string{"http/1.1"}) {
		t.Fatalf("WebSocket ALPN = %v, want [http/1.1]", got.NextProtos)
	}
	if got.MinVersion != tls.VersionTLS13 || got.RootCAs != roots || got.ServerName != "core.example.test" || len(got.Certificates) != 1 {
		t.Fatalf("WebSocket TLS config lost transport settings: %+v", got)
	}
	if !slices.Equal(base.NextProtos, []string{"h2", "http/1.1"}) {
		t.Fatalf("transport ALPN mutated to %v", base.NextProtos)
	}
	empty := runtimeWebSocketTLSConfig(&http.Transport{})
	if empty == nil || !slices.Equal(empty.NextProtos, []string{"http/1.1"}) {
		t.Fatalf("WebSocket TLS config without transport TLS = %+v", empty)
	}
}

func TestRuntimeWebSocketProbeDelayBacksOffFromPolicyInterval(t *testing.T) {
	node := &RuntimeWorker{}
	node.policyProbeInterval = 15 * time.Second
	want := []time.Duration{
		15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute,
		4 * time.Minute, 5 * time.Minute, 5 * time.Minute,
	}
	for attempt, expected := range want {
		if got := node.webSocketProbeDelay(attempt); got != expected {
			t.Fatalf("probe delay after %d failures = %s, want %s", attempt, got, expected)
		}
	}
	if got := node.webSocketProbeDelay(1000); got != runtimeWebSocketProbeBackoffMaximum {
		t.Fatalf("probe delay after many failures = %s", got)
	}
	node.policyProbeInterval = 10 * time.Minute
	if got := node.webSocketProbeDelay(3); got != 10*time.Minute {
		t.Fatalf("probe delay above backoff ceiling = %s, want policy interval", got)
	}
}

type countingProbeDialer struct {
	fakeRuntimeTransportDialer
	probes atomic.Int64
}

func (dialer *countingProbeDialer) ProbeRuntimeWebSocket(ctx context.Context) error {
	dialer.probes.Add(1)
	return dialer.fakeRuntimeTransportDialer.ProbeRuntimeWebSocket(ctx)
}

func TestRuntimeTransportLogsFailedWebSocketProbesWithRateLimit(t *testing.T) {
	pull := newFakeRuntimeClient()
	dialer := &countingProbeDialer{}
	node := newRuntimeWorkerForTest(t.TempDir(), pull, testRuntimeHandlerFunc(func(context.Context, any, RuntimeContext) (any, error) {
		return RuntimeJSONMap{"unused": true}, nil
	}))
	logs := &lockedLogBuffer{}
	node.Logger = log.New(logs, "", 0)
	node.Transport = RuntimeTransportAuto
	node.runtimeDialer = dialer
	node.webSocketProbeInterval = time.Millisecond
	runDone := make(chan error, 1)
	go func() { runDone <- node.Start(context.Background()) }()
	waitForRuntimeTransport(t, node, RuntimeTransportPullActive)
	deadline := time.Now().Add(3 * time.Second)
	for dialer.probes.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stopRuntimeWorkerTest(t, node, runDone)
	if got := dialer.probes.Load(); got < 4 {
		t.Fatalf("WebSocket probes = %d, want at least 4", got)
	}
	lines := strings.Count(logs.String(), "runtime WebSocket probe retrying:")
	if lines != 1 {
		t.Fatalf("WebSocket probe failure log lines = %d, want exactly 1 within the rate-limit interval\n%s", lines, logs.String())
	}
	if strings.Contains(logs.String(), "WebSocket is still unavailable") {
		t.Fatalf("probe log leaked error message text:\n%s", logs.String())
	}
}
