package proxy

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/ca"
	"github.com/center-inc/agt/internal/session"
)

func newUpstreamTLS(pool *x509.CertPool) *tls.Config {
	return &tls.Config{
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	}
}

func TestResolveLoopbackClientPID(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer clientConn.Close()

	srvConn := <-accepted
	defer srvConn.Close()

	pid, proc := ResolveLoopbackClientPID(srvConn.RemoteAddr().String(), ln.Addr().String())
	if pid != os.Getpid() {
		t.Fatalf("expected PID %d, got %d (proc=%q)", os.Getpid(), pid, proc)
	}
	if proc == "" {
		t.Fatalf("expected non-empty process name for PID %d", pid)
	}
}

func TestMITMHTTP2AndPassthroughAndCtlPauseModel(t *testing.T) {
	auth, err := ca.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatalf("LoadOrCreate CA: %v", err)
	}

	mgr, err := session.NewManager(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	// 1. Upstream mock Anthropic TLS server
	var lastReceivedBody map[string]any
	mockAnthropic := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &lastReceivedBody)

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)

		events := []string{
			`event: message_start` + "\n" + `data: {"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-4-20250514","usage":{"input_tokens":42}}}` + "\n\n",
			`event: content_block_start` + "\n" + `data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}` + "\n\n",
			`event: content_block_delta` + "\n" + `data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Analyzing packet flow..."}}` + "\n\n",
			`event: content_block_stop` + "\n" + `data: {"type":"content_block_stop","index":0}` + "\n\n",
			`event: content_block_start` + "\n" + `data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}` + "\n\n",
			`event: content_block_delta` + "\n" + `data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"All clear!"}}` + "\n\n",
			`event: content_block_stop` + "\n" + `data: {"type":"content_block_stop","index":1}` + "\n\n",
			`event: message_delta` + "\n" + `data: {"type":"message_delta","usage":{"output_tokens":15}}` + "\n\n",
			`event: message_stop` + "\n" + `data: {"type":"message_stop"}` + "\n\n",
		}
		for _, ev := range events {
			_, _ = io.WriteString(w, ev)
			if fl != nil {
				fl.Flush()
			}
		}
	}))
	mockAnthropic.EnableHTTP2 = true
	mockAnthropic.StartTLS()
	defer mockAnthropic.Close()

	// 2. Non-LLM upstream TLS server to prove blind TCP passthrough preserves original cert!
	mockNonLLM := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("untouched-non-llm"))
	}))
	defer mockNonLLM.Close()

	anthropicDialAddr := strings.TrimPrefix(mockAnthropic.URL, "https://")
	nonLLMDialAddr := strings.TrimPrefix(mockNonLLM.URL, "https://")

	upstreamPool := mockAnthropic.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs

	srv, err := NewServer(Config{
		ListenAddr:        "127.0.0.1:0",
		Authority:         auth,
		Manager:           mgr,
		RejectSelfPID:     false, // in-process test shares PID
		UpstreamTLSConfig: newUpstreamTLS(upstreamPool),
		HostTargetOverrides: map[string]string{
			"api.anthropic.com:443": anthropicDialAddr,
			"example.com:443":       nonLLMDialAddr,
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	proxyURL, _ := url.Parse("http://" + srv.Addr())

	// Client trusting ONLY our MITM Root CA (for intercepted LLM domains):
	mitmClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			TLSClientConfig:   auth.TLSConfigForHost(""), // wait: use CertPool!
			ForceAttemptHTTP2: true,
		},
	}
	mitmClient.Transport.(*http.Transport).TLSClientConfig.RootCAs = auth.CertPool()
	mitmClient.Transport.(*http.Transport).TLSClientConfig.GetCertificate = nil

	// Turn 1 over HTTP/2 CONNECT MITM!
	reqBody1 := `{"model":"claude-sonnet-4-20250514","stream":true,"system":[{"type":"text","text":"sys","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"Audit network flows"}]}`
	resp1, err := mitmClient.Post("https://api.anthropic.com/v1/messages", "application/json", strings.NewReader(reqBody1))
	if err != nil {
		t.Fatalf("POST turn 1: %v", err)
	}
	if resp1.ProtoMajor != 2 {
		t.Fatalf("expected HTTP/2 (h2) over MITM, got %s", resp1.Proto)
	}
	sseBytes, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if !strings.Contains(string(sseBytes), "All clear!") {
		t.Fatalf("unexpected SSE body: %s", string(sseBytes))
	}

	s1 := mgr.GetByTopAlias("claude1")
	if s1 == nil {
		t.Fatalf("expected claude1 session created")
	}
	if got := strings.TrimSpace(string(s1.ReadSnapshot(session.SlotThinking))); got != "Analyzing packet flow..." {
		t.Fatalf("unexpected thinking snapshot: %q", got)
	}
	if got := strings.TrimSpace(string(s1.ReadSnapshot(session.SlotIO))); got != "All clear!" {
		t.Fatalf("unexpected io snapshot: %q", got)
	}
	if s1.Info().PID != os.Getpid() {
		t.Fatalf("expected PID %d recorded on session, got %d", os.Getpid(), s1.Info().PID)
	}

	// Test ctl pause + model override on Turn 2!
	if err := s1.ExecCtl("pause\nmodel claude-opus-4-1\n"); err != nil {
		t.Fatalf("ExecCtl: %v", err)
	}

	turn2Done := make(chan error, 1)
	go func() {
		reqBody2 := `{"model":"claude-sonnet-4-20250514","stream":true,"system":[{"type":"text","text":"sys","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"Audit network flows"},{"role":"assistant","content":"All clear!"},{"role":"user","content":"Next step?"}]}`
		r2, err := mitmClient.Post("https://api.anthropic.com/v1/messages", "application/json", strings.NewReader(reqBody2))
		if err != nil {
			turn2Done <- err
			return
		}
		_, _ = io.ReadAll(r2.Body)
		r2.Body.Close()
		turn2Done <- nil
	}()

	select {
	case err := <-turn2Done:
		t.Fatalf("Turn 2 should be parked while paused, finished early: %v", err)
	case <-time.After(120 * time.Millisecond):
	}

	if err := s1.ExecCtl("resume"); err != nil {
		t.Fatalf("ExecCtl resume: %v", err)
	}
	select {
	case err := <-turn2Done:
		if err != nil {
			t.Fatalf("Turn 2 failed after resume: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Turn 2 timed out after resume")
	}

	if gotModel, _ := lastReceivedBody["model"].(string); gotModel != "claude-opus-4-1" {
		t.Fatalf("expected overridden model claude-opus-4-1, got %v", lastReceivedBody["model"])
	}
	// Verify Anthropic system cache_control survived lossless patching!
	rawSys, _ := json.Marshal(lastReceivedBody["system"])
	if !bytes.Contains(rawSys, []byte("cache_control")) {
		t.Fatalf("expected cache_control preserved on patched request, got %s", string(rawSys))
	}

	// 3. Verify non-LLM domain (example.com) is blindly spliced WITHOUT MITM cert substitution:
	// mitmClient ONLY trusts `auth.CertPool()` (NOT mockNonLLM's self-signed cert), so it MUST fail TLS verification!
	_, err = mitmClient.Get("https://example.com/hello")
	if err == nil {
		t.Fatalf("expected example.com to bypass MITM and present original upstream cert")
	}
	// Whereas a client trusting mockNonLLM's cert succeeds through the proxy!
	nonLLMPool := mockNonLLM.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	passClient := &http.Client{
		Transport: &http.Transport{
			Proxy:           http.ProxyURL(proxyURL),
			TLSClientConfig: newUpstreamTLS(nonLLMPool),
		},
	}
	// Point ServerName to 127.0.0.1 to match httptest's self-signed SAN
	passClient.Transport.(*http.Transport).TLSClientConfig.ServerName = "127.0.0.1"
	passResp, err := passClient.Get("https://example.com/hello")
	if err != nil {
		t.Fatalf("passthrough GET failed: %v", err)
	}
	passBody, _ := io.ReadAll(passResp.Body)
	passResp.Body.Close()
	if string(passBody) != "untouched-non-llm" {
		t.Fatalf("unexpected passthrough body %q", string(passBody))
	}

	// 4. Verify LoopGuardHeader returns 508 Loop Detected!
	loopReq, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("http://%s/healthz", srv.Addr()), nil)
	loopReq.Header.Set(LoopGuardHeader, "any-token")
	loopResp, err := http.DefaultClient.Do(loopReq)
	if err != nil {
		t.Fatalf("loop guard req: %v", err)
	}
	loopResp.Body.Close()
	if loopResp.StatusCode != http.StatusLoopDetected {
		t.Fatalf("expected 508 Loop Detected, got %d", loopResp.StatusCode)
	}
}
