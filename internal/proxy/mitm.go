package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/center-inc/agt/internal/ca"
	"github.com/center-inc/agt/internal/providers"
	"github.com/center-inc/agt/internal/session"
)

var defaultMITMHosts = []string{
	"api.anthropic.com",
	"api.openai.com",
	"chatgpt.com",
	"generativelanguage.googleapis.com",
	"aiplatform.googleapis.com",
	"*.aiplatform.googleapis.com",
	"openrouter.ai",
	"api.groq.com",
	"api.x.ai",
	"cli-chat-proxy.grok.com", // Grok Build signed in with a Grok subscription
	"api.fireworks.ai",
}

type Config struct {
	ListenAddr          string
	Authority           *ca.Authority
	Manager             *session.Manager
	ExtraMITMHosts      []string
	RejectSelfPID       bool              // true in daemon mode; rejects inbound clientPID == os.Getpid()
	UpstreamTLSConfig   *tls.Config       // optional custom RootCAs for E2E mock servers
	HostTargetOverrides map[string]string // optional host[:port] -> dialAddr override for E2E mock testing
}

type connMeta struct {
	pid        int
	procName   string
	targetHost string
}

type metaCtxKey struct{}

// chanListener feeds decrypted MITM *tls.Conn sockets into an internal http.Server
// so Go's standard HTTP/1.1 keep-alive and HTTP/2 (h2) engines multiplex streams natively.
type chanListener struct {
	addr   net.Addr
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener(addr net.Addr) *chanListener {
	return &chanListener{
		addr:   addr,
		ch:     make(chan net.Conn, 128),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c, ok := <-l.ch:
		if !ok {
			return nil, net.ErrClosed
		}
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *chanListener) Addr() net.Addr { return l.addr }

func (l *chanListener) Enqueue(c net.Conn) bool {
	select {
	case <-l.closed:
		return false
	default:
	}
	select {
	case l.ch <- c:
		return true
	case <-l.closed:
		return false
	}
}

// Server is the embedded selective TLS MITM proxy for agt.
type Server struct {
	cfg       Config
	mitmHosts map[string]bool
	wire      *WireLog

	ln             net.Listener
	outerServer    *http.Server
	mitmListener   *chanListener
	mitmHTTPServer *http.Server
	upstreamClient *http.Client

	connMetaMap sync.Map // *tls.Conn -> connMeta
}

func NewServer(cfg Config) (*Server, error) {
	if cfg.Authority == nil {
		return nil, errors.New("proxy: Authority is required")
	}
	if cfg.Manager == nil {
		return nil, errors.New("proxy: session Manager is required")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:8899"
	}

	hosts := make(map[string]bool)
	for _, h := range defaultMITMHosts {
		hosts[strings.ToLower(h)] = true
	}
	for _, h := range cfg.ExtraMITMHosts {
		clean := stripHostPort(strings.ToLower(strings.TrimSpace(h)))
		if clean != "" {
			hosts[clean] = true
		}
	}

	hostList := make([]string, 0, len(hosts))
	for h := range hosts {
		hostList = append(hostList, h)
	}

	s := &Server{
		cfg:       cfg,
		mitmHosts: hosts,
		wire:      NewWireLog(hostList),
	}

	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	tr := &http.Transport{
		Proxy: nil, // CRITICAL: never read HTTP_PROXY/HTTPS_PROXY or system proxy!
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, s.resolveDialAddr(addr))
			if err == nil && s.isOwnListener(c.RemoteAddr()) {
				_ = c.Close()
				return nil, errProxyLoop
			}
			return c, err
		},
		TLSClientConfig:       cfg.UpstreamTLSConfig,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	s.upstreamClient = &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	return s, nil
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.ln = ln
	s.mitmListener = newChanListener(ln.Addr())

	mitmSrv := &http.Server{
		Handler: http.HandlerFunc(s.handleMITMRequest),
		TLSConfig: &tls.Config{
			NextProtos: []string{"h2", "http/1.1"},
		},
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if v, ok := s.connMetaMap.Load(c); ok {
				return context.WithValue(ctx, metaCtxKey{}, v.(connMeta))
			}
			return ctx
		},
		ConnState: func(c net.Conn, state http.ConnState) {
			if state == http.StateClosed || state == http.StateHijacked {
				s.connMetaMap.Delete(c)
			}
		},
		IdleTimeout: 120 * time.Second,
	}
	mitmSrv.Protocols = new(http.Protocols)
	mitmSrv.Protocols.SetHTTP1(true)
	mitmSrv.Protocols.SetHTTP2(true)
	s.mitmHTTPServer = mitmSrv

	s.outerServer = &http.Server{
		Handler:     http.HandlerFunc(s.handleOuterRequest),
		IdleTimeout: 120 * time.Second,
	}

	go func() {
		_ = s.mitmHTTPServer.Serve(s.mitmListener)
	}()
	go func() {
		_ = s.outerServer.Serve(ln)
	}()
	return nil
}

func (s *Server) Addr() string {
	if s.ln == nil {
		return s.cfg.ListenAddr
	}
	return s.ln.Addr().String()
}

func (s *Server) Wire() *WireLog {
	return s.wire
}

func (s *Server) Close() error {
	var errs []error
	if s.wire != nil {
		s.wire.Close()
	}
	// Shut down the outer listener first so the proxy TCP port is released
	// immediately instead of waiting behind in-flight MITM streams.
	if s.outerServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		errs = append(errs, s.outerServer.Shutdown(ctx))
		cancel()
	} else if s.ln != nil {
		_ = s.ln.Close()
	}
	if s.mitmListener != nil {
		_ = s.mitmListener.Close()
	}
	if s.mitmHTTPServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		errs = append(errs, s.mitmHTTPServer.Shutdown(ctx))
		cancel()
	}
	return errors.Join(errs...)
}

func (s *Server) shouldMITM(hostPort string) bool {
	host := strings.ToLower(stripHostPort(hostPort))
	if s.mitmHosts[host] {
		return true
	}
	// Match Vertex AI regional & replicated endpoints (e.g. aiplatform.us.rep.googleapis.com,
	// us-central1-aiplatform.googleapis.com) used by agy, Gemini CLI, and Claude Code on Vertex.
	if strings.HasSuffix(host, ".googleapis.com") && strings.Contains(host, "aiplatform") {
		return true
	}
	for pattern := range s.mitmHosts {
		if strings.HasPrefix(pattern, "*.") && strings.HasSuffix(host, pattern[1:]) {
			return true
		}
	}
	return false
}

// errProxyLoop means an upstream dial reached this proxy's own listener (for
// example an /etc/hosts entry pointing an API host at 127.0.0.1).
var errProxyLoop = errors.New("agt proxy loop: upstream address is this proxy")

func upstreamErrStatus(err error) int {
	if errors.Is(err, errProxyLoop) {
		return http.StatusLoopDetected
	}
	return http.StatusBadGateway
}

func (s *Server) isOwnListener(remote net.Addr) bool {
	if s.ln == nil {
		return false
	}
	own, ok1 := s.ln.Addr().(*net.TCPAddr)
	r, ok2 := remote.(*net.TCPAddr)
	if !ok1 || !ok2 || own.Port != r.Port {
		return false
	}
	return own.IP.Equal(r.IP) || (r.IP.IsLoopback() && (own.IP.IsLoopback() || own.IP.IsUnspecified()))
}

func (s *Server) resolveDialAddr(addr string) string {
	if len(s.cfg.HostTargetOverrides) == 0 {
		return addr
	}
	if target, ok := s.cfg.HostTargetOverrides[strings.ToLower(addr)]; ok {
		return target
	}
	host := strings.ToLower(stripHostPort(addr))
	if target, ok := s.cfg.HostTargetOverrides[host]; ok {
		return target
	}
	return addr
}

func (s *Server) handleOuterRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		s.handleConnect(w, r)
		return
	}

	pid, procName := ResolveLoopbackClientPID(r.RemoteAddr, s.Addr())
	if s.cfg.RejectSelfPID && pid > 0 && pid == os.Getpid() {
		http.Error(w, "508 agt self-PID proxy loop rejected", http.StatusLoopDetected)
		return
	}

	// Plain HTTP proxy request (e.g. HTTP_PROXY=http://127.0.0.1:8899)
	if r.URL.Host == "" {
		if r.URL.Path == "/healthz" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}` + "\n"))
			return
		}
		http.Error(w, "agt MITM proxy is running", http.StatusBadRequest)
		return
	}

	ctx := context.WithValue(r.Context(), metaCtxKey{}, connMeta{
		pid:        pid,
		procName:   procName,
		targetHost: r.URL.Host,
	})
	s.forwardHTTP(w, r.WithContext(ctx), r.URL.Scheme)
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request) {
	targetHostPort := r.Host
	if !strings.Contains(targetHostPort, ":") {
		targetHostPort += ":443"
	}

	// Non-LLM domains: fast blind TCP splice with Happy Eyeballs and zero PID/lsof/TLS overhead!
	if !s.shouldMITM(targetHostPort) {
		startTime := time.Now()
		d := net.Dialer{
			Timeout:       15 * time.Second,
			FallbackDelay: 250 * time.Millisecond,
			KeepAlive:     30 * time.Second,
		}
		upConn, err := d.DialContext(r.Context(), "tcp", s.resolveDialAddr(targetHostPort))
		if err != nil {
			s.wire.Record(WireEvent{
				Time:       startTime,
				DurationMs: time.Since(startTime).Milliseconds(),
				Kind:       "passthrough",
				State:      "error",
				Method:     http.MethodConnect,
				Host:       targetHostPort,
				Error:      err.Error(),
			})
			http.Error(w, fmt.Sprintf("dial upstream %s: %v", targetHostPort, err), http.StatusBadGateway)
			return
		}
		s.wire.Record(WireEvent{
			Time:       startTime,
			DurationMs: time.Since(startTime).Milliseconds(),
			Kind:       "passthrough",
			State:      "done",
			Method:     http.MethodConnect,
			Host:       targetHostPort,
			Status:     http.StatusOK,
		})

		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = upConn.Close()
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		clientConn, clientBuf, err := hj.Hijack()
		if err != nil {
			_ = upConn.Close()
			return
		}

		_, _ = clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
			buffered := make([]byte, clientBuf.Reader.Buffered())
			n, _ := clientBuf.Read(buffered)
			if n > 0 {
				_, _ = upConn.Write(buffered[:n])
			}
		}

		go spliceTCP(clientConn, upConn)
		return
	}

	pid, procName := ResolveLoopbackClientPID(r.RemoteAddr, s.Addr())
	if s.cfg.RejectSelfPID && pid > 0 && pid == os.Getpid() {
		http.Error(w, "508 agt self-PID proxy loop rejected", http.StatusLoopDetected)
		return
	}

	// Configured LLM API domain: hijack and perform dynamic TLS MITM (h2 + http/1.1).
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, _, err := hj.Hijack()
	if err != nil {
		return
	}

	if _, err := clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		_ = clientConn.Close()
		return
	}

	hostname := stripHostPort(targetHostPort)
	tlsConn := tls.Server(clientConn, s.cfg.Authority.TLSConfigForHost(hostname))
	hsCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	err = tlsConn.HandshakeContext(hsCtx)
	cancel()
	if err != nil {
		_ = tlsConn.Close()
		return
	}

	s.connMetaMap.Store(tlsConn, connMeta{
		pid:        pid,
		procName:   procName,
		targetHost: targetHostPort,
	})
	if !s.mitmListener.Enqueue(tlsConn) {
		s.connMetaMap.Delete(tlsConn)
		_ = tlsConn.Close()
	}
}

func (s *Server) handleMITMRequest(w http.ResponseWriter, r *http.Request) {
	s.forwardHTTP(w, r, "https")
}

func (s *Server) forwardHTTP(w http.ResponseWriter, r *http.Request, defaultScheme string) {
	var meta connMeta
	if v := r.Context().Value(metaCtxKey{}); v != nil {
		meta = v.(connMeta)
	}

	scheme := defaultScheme
	if scheme == "" {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = meta.targetHost
	}

	provider, endpointKind := "", ""
	if r.Method == http.MethodPost {
		provider, endpointKind = providers.DetectEndpoint(host, r.URL.Path)
	}

	if provider == "" || endpointKind == "" {
		s.proxyTransparentHTTP(w, r, scheme, host)
		return
	}

	// Read LLM generation request body (up to 64 MiB).
	reqBody, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	_ = r.Body.Close()
	if err != nil {
		http.Error(w, fmt.Sprintf("read request body: %v", err), http.StatusBadRequest)
		return
	}

	sessHeader := r.Header.Get("X-Agt-Session")
	var parsedReq *providers.ParsedRequest
	switch endpointKind {
	case "anthropic_messages":
		parsedReq, err = providers.ParseAnthropicRequest(r.URL.Path, reqBody, sessHeader)
	case "openai_chat", "openai_responses":
		parsedReq, err = providers.ParseOpenAIRequest(endpointKind, reqBody, sessHeader)
	case "gemini":
		parsedReq, err = providers.ParseGeminiRequest(r.URL.Path, reqBody, sessHeader)
	}
	if err == nil && parsedReq != nil {
		// Parsers are per wire format; the host decides the provider (Grok speaks OpenAI's format).
		parsedReq.Provider = provider
	}
	if err != nil || parsedReq == nil {
		// Unparseable payload: proxy transparently without breaking the caller!
		r.Body = io.NopCloser(bytes.NewReader(reqBody))
		s.proxyTransparentHTTP(w, r, scheme, host)
		return
	}

	sess, err := s.cfg.Manager.ResolveOrCreateForMITM(parsedReq, meta.pid, meta.procName)
	if err != nil {
		r.Body = io.NopCloser(bytes.NewReader(reqBody))
		s.proxyTransparentHTTP(w, r, scheme, host)
		return
	}

	redactedURI := providers.RedactURL(r.URL)
	sess.AppendTrace(fmt.Sprintf(
		"REQ method=%s host=%s uri=%s model=%s pid=%d proc=%s stream=%t",
		r.Method, host, redactedURI, parsedReq.Model, meta.pid, meta.procName, parsedReq.Stream,
	))

	startTime := time.Now()
	wireID := s.wire.Record(WireEvent{
		Time:         startTime,
		Kind:         "mitm",
		State:        "in_flight",
		SessionID:    sess.ID,
		SessionLabel: sess.DisplayLabel(),
		Provider:     parsedReq.Provider,
		EndpointKind: endpointKind,
		Model:        parsedReq.Model,
		PID:          meta.pid,
		Process:      meta.procName,
		Method:       r.Method,
		Host:         host,
		Path:         redactedURI,
		Stream:       parsedReq.Stream,
		ReqBytes:     len(reqBody),
		ReqHeaders:   RedactHeaders(r.Header),
		ReqBody:      string(reqBody),
	})

	turnCtx, cancelTurn := context.WithCancel(r.Context())
	defer cancelTurn()

	// Hold outbound request if user executed `echo "pause" > ctl`!
	if sess.Info().State == "paused" {
		s.wire.Update(wireID, func(ev *WireEvent) { ev.State = "paused" })
	}
	if err := sess.WaitIfPaused(turnCtx); err != nil {
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.State = "error"
			ev.Status = 499
			ev.DurationMs = time.Since(startTime).Milliseconds()
			ev.Error = "request cancelled while paused"
		})
		http.Error(w, "request cancelled while paused", 499)
		return
	}

	// Requests go upstream exactly as the client sent them unless the user asked
	// for a change through ctl (or `agt up --reveal-thinking`).
	patch := sess.RequestPatch()
	outBody := providers.PatchRequestBody(endpointKind, parsedReq.Model, reqBody, patch)
	outPath := r.URL.Path
	if endpointKind == "gemini" && patch.Model != "" {
		outPath = rewriteGeminiModelPath(outPath, patch.Model)
	}
	bodyChanged := !bytes.Equal(outBody, reqBody)
	if !patch.IsZero() {
		cfgIn := providers.ReasoningConfigSummary(endpointKind, reqBody)
		cfgOut := providers.ReasoningConfigSummary(endpointKind, outBody)
		sess.AppendTrace(fmt.Sprintf("PATCH model=%q system_len=%d reveal_thinking=%t changed_body=%t cfg_in=%s cfg_out=%s",
			patch.Model, len(patch.System), patch.RevealThinking, bodyChanged, cfgIn, cfgOut))
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.State = "in_flight"
			ev.Patched = bodyChanged || outPath != r.URL.Path
			ev.PatchModel = patch.Model
			ev.PatchSystemLen = len(patch.System)
			ev.PatchRevealThinking = patch.RevealThinking
			ev.ConfigIn = cfgIn
			ev.ConfigOut = cfgOut
			if patch.Model != "" {
				ev.Model = patch.Model
			}
			if bodyChanged {
				ev.PatchedBody = string(outBody)
			}
		})
	} else {
		s.wire.Update(wireID, func(ev *WireEvent) { ev.State = "in_flight" })
	}

	targetURL := &url.URL{
		Scheme:   scheme,
		Host:     host,
		Path:     outPath,
		RawQuery: r.URL.RawQuery,
	}

	outReq, err := http.NewRequestWithContext(turnCtx, r.Method, targetURL.String(), bytes.NewReader(outBody))
	if err != nil {
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.State = "error"
			ev.DurationMs = time.Since(startTime).Milliseconds()
			ev.Error = err.Error()
		})
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	copyRequestHeaders(outReq.Header, r.Header)
	// The stream parser reads gzip; drop only encodings it can't (br, zstd).
	limitAcceptEncoding(outReq.Header)
	outReq.ContentLength = int64(len(outBody))

	sess.BeginTurn(cancelTurn)
	startTime = time.Now()

	resp, err := s.upstreamClient.Do(outReq)
	if err != nil {
		sess.AppendTrace(fmt.Sprintf("UPSTREAM_ERR err=%v", err))
		sess.FinishTurn(err)
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.State = "error"
			ev.Status = upstreamErrStatus(err)
			ev.DurationMs = time.Since(startTime).Milliseconds()
			ev.Error = err.Error()
		})
		http.Error(w, fmt.Sprintf("upstream error: %v", err), upstreamErrStatus(err))
		return
	}
	defer resp.Body.Close()

	respHeaders := RedactHeaders(resp.Header)
	s.wire.Update(wireID, func(ev *WireEvent) {
		ev.Status = resp.StatusCode
		ev.RespHeaders = respHeaders
	})

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	rc := http.NewResponseController(w)
	_ = rc.Flush()

	if resp.StatusCode >= 400 {
		var errCap bytes.Buffer
		nWritten, _ := io.Copy(io.MultiWriter(w, limitWriter(&errCap, 4096)), resp.Body)
		_ = rc.Flush()
		errMsg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(errCap.String()))
		sess.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventError, Err: errMsg})
		sess.FinishTurn(errors.New(errMsg))
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.State = "error"
			ev.Status = resp.StatusCode
			ev.DurationMs = time.Since(startTime).Milliseconds()
			ev.RespBytes = int(nWritten)
			ev.RespPreview = strings.TrimSpace(errCap.String())
			ev.Error = errMsg
		})
		return
	}

	if reqID := strings.TrimSpace(resp.Header.Get("Request-Id")); reqID != "" {
		sess.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventResponseID, ResponseID: reqID})
	} else if reqID := strings.TrimSpace(resp.Header.Get("X-Request-Id")); reqID != "" {
		sess.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventResponseID, ResponseID: reqID})
	}

	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	contentEnc := strings.ToLower(resp.Header.Get("Content-Encoding"))
	isSSE := strings.Contains(contentType, "text/event-stream") || parsedReq.Stream

	if isSSE {
		pr, pw := io.Pipe()
		parseDone := make(chan error, 1)
		var ssePreview bytes.Buffer
		var sseMu sync.Mutex
		emitWrapped := func(ev providers.StreamEvent) {
			sess.HandleStreamEvent(ev)
			sseMu.Lock()
			if ssePreview.Len() < maxWireRespBodyLen {
				switch ev.Kind {
				case providers.EventThinkingDelta:
					if ev.Text != "" {
						ssePreview.WriteString(ev.Text)
					}
				case providers.EventTextDelta:
					if ev.Text != "" {
						ssePreview.WriteString(ev.Text)
					}
				case providers.EventToolCall:
					fmt.Fprintf(&ssePreview, "\n[tool_call] %s(%s)\n", ev.ToolName, ev.ToolInput)
				case providers.EventError:
					fmt.Fprintf(&ssePreview, "\n[error] %s\n", ev.Err)
				}
			}
			sseMu.Unlock()
		}
		go func() {
			defer pr.Close()
			var parseReader io.Reader = pr
			if contentEnc == "gzip" {
				gz, gzErr := gzip.NewReader(pr)
				if gzErr != nil {
					parseDone <- gzErr
					return
				}
				defer gz.Close()
				parseReader = gz
			}
			switch endpointKind {
			case "anthropic_messages":
				parseDone <- providers.ParseAnthropicStream(parseReader, emitWrapped)
			case "openai_chat", "openai_responses":
				parseDone <- providers.ParseOpenAIStream(endpointKind, parseReader, emitWrapped)
			case "gemini":
				parseDone <- providers.ParseGeminiStream(parseReader, emitWrapped)
			default:
				_, _ = io.Copy(io.Discard, parseReader)
				parseDone <- nil
			}
		}()

		buf := make([]byte, 4096)
		var copyErr error
		var respBytes int
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				respBytes += n
				chunk := buf[:n]
				if _, wErr := w.Write(chunk); wErr != nil {
					copyErr = wErr
					break
				}
				_ = rc.Flush()
				_, _ = pw.Write(chunk)
			}
			if rErr != nil {
				if !errors.Is(rErr, io.EOF) {
					copyErr = rErr
				}
				break
			}
		}
		_ = pw.Close()
		parseErr := <-parseDone

		var turnErr error
		if copyErr != nil {
			turnErr = copyErr
		} else if parseErr != nil {
			turnErr = parseErr
		}
		durMs := time.Since(startTime).Milliseconds()
		sess.AppendTrace(fmt.Sprintf("RESP status=%d dur_ms=%d err=%v", resp.StatusCode, durMs, turnErr))
		sess.FinishTurn(turnErr)
		sseMu.Lock()
		preview := strings.TrimSpace(ssePreview.String())
		sseMu.Unlock()
		s.wire.Update(wireID, func(ev *WireEvent) {
			ev.DurationMs = durMs
			ev.RespBytes = respBytes
			ev.RespPreview = preview
			if turnErr != nil {
				ev.State = "error"
				ev.Error = turnErr.Error()
			} else {
				ev.State = "done"
			}
		})
		return
	}

	// Non-streaming JSON response: read, forward to client, and parse synchronously.
	rawResp, copyErr := io.ReadAll(resp.Body)
	if len(rawResp) > 0 {
		_, _ = w.Write(rawResp)
		_ = rc.Flush()
	}

	decodeBytes := rawResp
	if contentEnc == "gzip" {
		if gz, gzErr := gzip.NewReader(bytes.NewReader(rawResp)); gzErr == nil {
			decodeBytes, _ = io.ReadAll(gz)
			_ = gz.Close()
		}
	}
	switch endpointKind {
	case "anthropic_messages":
		providers.ParseAnthropicJSON(decodeBytes, sess.HandleStreamEvent)
	case "openai_chat", "openai_responses":
		providers.ParseOpenAIJSON(endpointKind, decodeBytes, sess.HandleStreamEvent)
	case "gemini":
		providers.ParseGeminiJSON(decodeBytes, sess.HandleStreamEvent)
	}
	durMs := time.Since(startTime).Milliseconds()
	sess.AppendTrace(fmt.Sprintf("RESP status=%d dur_ms=%d bytes=%d", resp.StatusCode, durMs, len(rawResp)))
	sess.FinishTurn(copyErr)
	s.wire.Update(wireID, func(ev *WireEvent) {
		ev.DurationMs = durMs
		ev.RespBytes = len(rawResp)
		ev.RespPreview = string(decodeBytes)
		if copyErr != nil {
			ev.State = "error"
			ev.Error = copyErr.Error()
		} else {
			ev.State = "done"
		}
	})
}

func (s *Server) proxyTransparentHTTP(w http.ResponseWriter, r *http.Request, scheme, host string) {
	var meta connMeta
	if v := r.Context().Value(metaCtxKey{}); v != nil {
		meta = v.(connMeta)
	}
	startTime := time.Now()
	redactedURI := providers.RedactURL(r.URL)
	targetURL := &url.URL{
		Scheme:   scheme,
		Host:     host,
		Path:     r.URL.Path,
		RawQuery: r.URL.RawQuery,
	}
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL.String(), r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	copyRequestHeaders(outReq.Header, r.Header)

	resp, err := s.upstreamClient.Do(outReq)
	if err != nil {
		s.wire.Record(WireEvent{
			Time:       startTime,
			DurationMs: time.Since(startTime).Milliseconds(),
			Kind:       "http",
			State:      "error",
			PID:        meta.pid,
			Process:    meta.procName,
			Method:     r.Method,
			Host:       host,
			Path:       redactedURI,
			Status:     upstreamErrStatus(err),
			ReqHeaders: RedactHeaders(r.Header),
			Error:      err.Error(),
		})
		http.Error(w, err.Error(), upstreamErrStatus(err))
		return
	}
	defer resp.Body.Close()

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	rc := http.NewResponseController(w)
	buf := make([]byte, 8192)
	var respBytes int
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			respBytes += n
			if _, wErr := w.Write(buf[:n]); wErr != nil {
				break
			}
			_ = rc.Flush()
		}
		if rErr != nil {
			break
		}
	}
	s.wire.Record(WireEvent{
		Time:        startTime,
		DurationMs:  time.Since(startTime).Milliseconds(),
		Kind:        "http",
		State:       "done",
		PID:         meta.pid,
		Process:     meta.procName,
		Method:      r.Method,
		Host:        host,
		Path:        redactedURI,
		Status:      resp.StatusCode,
		RespBytes:   respBytes,
		ReqHeaders:  RedactHeaders(r.Header),
		RespHeaders: RedactHeaders(resp.Header),
	})
}

var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Proxy-Connection":    true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// copyRequestHeaders forwards the client's headers upstream, minus hop-by-hop
// headers and X-Agt-* hints, which are meant for agt and not the provider.
func copyRequestHeaders(dst, src http.Header) {
	copyHeaders(dst, src)
	for k := range dst {
		if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Agt-") {
			dst.Del(k)
		}
	}
}

// limitAcceptEncoding keeps the client's Accept-Encoding but removes codings
// other than gzip and identity. If none are left the header is dropped, and
// Go's transport negotiates gzip and decodes it before the client sees it.
func limitAcceptEncoding(h http.Header) {
	raw := h.Values("Accept-Encoding")
	if len(raw) == 0 {
		return
	}
	var keep []string
	for _, v := range raw {
		for _, part := range strings.Split(v, ",") {
			part = strings.TrimSpace(part)
			name, _, _ := strings.Cut(part, ";")
			switch strings.ToLower(strings.TrimSpace(name)) {
			case "gzip", "x-gzip", "identity":
				keep = append(keep, part)
			}
		}
	}
	if len(keep) == 0 {
		h.Del("Accept-Encoding")
		return
	}
	h.Set("Accept-Encoding", strings.Join(keep, ", "))
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		if hopByHopHeaders[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func rewriteGeminiModelPath(path, newModel string) string {
	idx := strings.Index(path, "/models/")
	if idx < 0 {
		return path
	}
	rest := path[idx+len("/models/"):]
	colonIdx := strings.IndexByte(rest, ':')
	if colonIdx < 0 {
		return path
	}
	return path[:idx+len("/models/")] + url.PathEscape(newModel) + rest[colonIdx:]
}

func stripHostPort(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return strings.Trim(hostport, "[]")
}

func spliceTCP(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)
	halfCopy := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		if tc, ok := dst.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		} else {
			_ = dst.Close()
		}
	}
	go halfCopy(a, b)
	go halfCopy(b, a)
	wg.Wait()
	_ = a.Close()
	_ = b.Close()
}

type limitedBufWriter struct {
	buf *bytes.Buffer
	max int
}

func limitWriter(buf *bytes.Buffer, max int) io.Writer {
	return &limitedBufWriter{buf: buf, max: max}
}

func (l *limitedBufWriter) Write(p []byte) (int, error) {
	origLen := len(p)
	rem := l.max - l.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			p = p[:rem]
		}
		l.buf.Write(p)
	}
	return origLen, nil
}
