//go:build darwin

package webui

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/center-inc/agt/internal/agtop"
	"github.com/center-inc/agt/internal/daemon"
	"github.com/center-inc/agt/internal/proxy"
	"github.com/center-inc/agt/internal/session"
)

type Config struct {
	ListenAddr string
	MountPoint string
	StateDir   string
}

type DaemonInfo struct {
	Running        bool      `json:"running"`
	Version        string    `json:"version,omitempty"`
	PID            int       `json:"pid,omitempty"`
	MountPoint     string    `json:"mount_point"`
	Mounted        bool      `json:"mounted"`
	ProxyAddr      string    `json:"proxy_addr,omitempty"`
	CATrusted      bool      `json:"ca_trusted"`
	SystemProxy    bool      `json:"system_proxy"`
	RevealThinking bool      `json:"reveal_thinking,omitempty"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	WireLive       bool      `json:"wire_live"`
}

type AgentDTO struct {
	ID             string    `json:"id"`
	Label          string    `json:"label"`
	Provider       string    `json:"provider"`
	Slug           string    `json:"slug"`
	Aliases        []string  `json:"aliases,omitempty"`
	Source         string    `json:"source"`
	Parent         string    `json:"parent,omitempty"`
	State          string    `json:"state"`
	Paused         bool      `json:"paused"`
	Utility        bool      `json:"utility,omitempty"`
	Model          string    `json:"model"`
	ModelOverride  string    `json:"model_override,omitempty"`
	RevealThinking bool      `json:"reveal_thinking,omitempty"`
	PID            int       `json:"pid,omitempty"`
	Process        string    `json:"process,omitempty"`
	Turns          int       `json:"turns"`
	InputTokens    int64     `json:"input_tokens"`
	OutputTokens   int64     `json:"output_tokens"`
	Reasoning      int64     `json:"reasoning_tokens,omitempty"`
	CacheRead      int64     `json:"cache_read_tokens,omitempty"`
	CacheWrite     int64     `json:"cache_write_tokens,omitempty"`
	LastError      string    `json:"last_error,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
	Rate           float64   `json:"rate"`
	Hist           []float64 `json:"hist,omitempty"`
	Depth          int       `json:"depth"`
	Branch         string    `json:"branch,omitempty"`
	Children       int       `json:"children,omitempty"`
	VFSPath        string    `json:"vfs_path"`
	LastActivity   string    `json:"last_activity,omitempty"`
	LastChannel    string    `json:"last_channel,omitempty"`
}

type FleetTotals struct {
	Agents          int     `json:"agents"`
	Utility         int     `json:"utility"`
	Streaming       int     `json:"streaming"`
	Paused          int     `json:"paused"`
	Error           int     `json:"error"`
	InputTokens     int64   `json:"input_tokens"`
	OutputTokens    int64   `json:"output_tokens"`
	ReasoningTokens int64   `json:"reasoning_tokens"`
	CacheReadTokens int64   `json:"cache_read_tokens"`
	CacheWrite      int64   `json:"cache_write_tokens"`
	Rate            float64 `json:"rate"`
}

type SnapshotResponse struct {
	At        time.Time       `json:"at"`
	Daemon    DaemonInfo      `json:"daemon"`
	Agents    []AgentDTO      `json:"agents"`
	Totals    FleetTotals     `json:"totals"`
	WireStats proxy.WireStats `json:"wire_stats"`
	Error     string          `json:"error,omitempty"`
}

type VFSFileDTO struct {
	Name        string `json:"name"`
	Path        string `json:"path"`
	Mode        string `json:"mode"`
	Size        int64  `json:"size"`
	IsPipe      bool   `json:"is_pipe"`
	Writable    bool   `json:"writable"`
	Description string `json:"description"`
}

type SessionDetailResponse struct {
	Agent        AgentDTO        `json:"agent"`
	StatusRaw    string          `json:"status_raw"`
	CtlRaw       string          `json:"ctl_raw"`
	Thinking     string          `json:"thinking"`
	IO           string          `json:"io"`
	TraceRaw     string          `json:"trace_raw"`
	TraceEntries []TraceEntry    `json:"trace_entries"`
	Context      ContextSnapshot `json:"context"`
	ContextXML   string          `json:"context_xml"`
	Files        []VFSFileDTO    `json:"files"`
}

type WireAPIResponse struct {
	Events    []proxy.WireEvent `json:"events"`
	Stats     proxy.WireStats   `json:"stats"`
	Synthetic bool              `json:"synthetic,omitempty"`
}

var validSessionIDRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

type Server struct {
	cfg     Config
	sampler *agtop.Sampler

	mu       sync.RWMutex
	lastSnap SnapshotResponse
	wireLive bool

	ln      net.Listener
	httpSrv *http.Server
	stopCh  chan struct{}
	once    sync.Once
}

func NewServer(cfg Config) *Server {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:8898"
	}
	if cfg.StateDir == "" {
		cfg.StateDir = daemon.DefaultStateDir()
	}
	if cfg.MountPoint == "" {
		cfg.MountPoint = daemon.DefaultMountPoint()
	}
	s := &Server{
		cfg:     cfg,
		sampler: agtop.NewSampler(cfg.MountPoint),
		stopCh:  make(chan struct{}),
	}
	s.refreshSnapshot()
	return s
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.ln = ln

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleIndex)
	assetsSub, err := fs.Sub(assetsFS, "assets")
	if err != nil {
		_ = ln.Close()
		return err
	}
	mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServer(http.FS(assetsSub))))

	mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	mux.HandleFunc("GET /api/sessions/{id}", s.handleSessionDetail)
	mux.HandleFunc("POST /api/sessions/{id}/ctl", s.handleSessionCtl)
	mux.HandleFunc("POST /api/sessions/{id}/prompt", s.handleSessionPrompt)
	mux.HandleFunc("GET /api/wire", s.handleWire)
	mux.HandleFunc("POST /api/spawn", s.handleSpawn)
	mux.HandleFunc("POST /api/kill", s.handleKill)
	mux.HandleFunc("POST /api/proxy", s.handleProxyToggle)
	mux.HandleFunc("GET /api/events", s.handleEventsSSE)

	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go s.sampleLoop()
	go func() {
		_ = s.httpSrv.Serve(ln)
	}()
	return nil
}

func (s *Server) Addr() string {
	if s.ln != nil {
		return s.ln.Addr().String()
	}
	return s.cfg.ListenAddr
}

func (s *Server) URL() string {
	return "http://" + s.Addr()
}

func (s *Server) Close() error {
	var err error
	s.once.Do(func() {
		close(s.stopCh)
		if s.httpSrv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err = s.httpSrv.Shutdown(ctx)
			cancel()
		} else if s.ln != nil {
			err = s.ln.Close()
		}
	})
	return err
}

func (s *Server) sampleLoop() {
	ticker := time.NewTicker(750 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.refreshSnapshot()
		}
	}
}

func (s *Server) refreshSnapshot() SnapshotResponse {
	snap := s.sampler.Sample()

	dInfo := DaemonInfo{
		MountPoint: s.cfg.MountPoint,
		Mounted:    snap.Err == nil,
	}
	sessionExtras := make(map[string]session.SessionInfo)
	if st, err := daemon.QueryStatus(s.cfg.StateDir, true); err == nil && st.Running {
		dInfo = DaemonInfo{
			Running:        st.Running,
			Version:        st.Version,
			PID:            st.PID,
			MountPoint:     st.MountPoint,
			Mounted:        st.Mounted,
			ProxyAddr:      st.ProxyAddr,
			CATrusted:      st.CATrusted,
			SystemProxy:    st.SystemProxy,
			RevealThinking: st.RevealThinking,
			StartedAt:      st.StartedAt,
		}
		for _, si := range st.Sessions {
			sessionExtras[si.ID] = si
		}
	}

	// Build hierarchical list (including utility sessions; UI filters utility client-side).
	ordered := agtop.Visible(snap, agtop.View{ShowUtility: true, Sort: agtop.SortActivity})
	agents := make([]AgentDTO, 0, len(ordered))
	var totals FleetTotals

	for _, a := range ordered {
		label := a.Label()
		dto := AgentDTO{
			ID:           a.ID,
			Label:        label,
			Provider:     a.Provider,
			Slug:         a.Slug,
			Aliases:      a.Aliases,
			Source:       a.Source,
			Parent:       a.Parent,
			State:        a.State,
			Paused:       a.Paused,
			Utility:      a.Utility,
			Model:        a.Model,
			PID:          a.PID,
			Process:      a.Process,
			Turns:        a.Turns,
			InputTokens:  a.In,
			OutputTokens: a.Out,
			Reasoning:    a.Reasoning,
			CacheRead:    a.CacheRead,
			CacheWrite:   a.CacheWrite,
			LastError:    a.LastError,
			CreatedAt:    a.Created,
			UpdatedAt:    a.Updated,
			Rate:         a.Rate,
			Hist:         a.Hist,
			Depth:        a.Depth,
			Branch:       a.Branch,
			Children:     a.Children,
			VFSPath:      s.preferredVFSPath(a),
		}
		if extra, ok := sessionExtras[a.ID]; ok {
			dto.ModelOverride = extra.ModelOverride
			dto.RevealThinking = extra.RevealThinking
		} else {
			// Fallback: read status extras when daemon socket is unavailable.
			if raw, err := os.ReadFile(filepath.Join(s.cfg.MountPoint, "by-id", a.ID, "status")); err == nil {
				mo, rt := parseStatusExtras(raw)
				dto.ModelOverride = mo
				dto.RevealThinking = rt
			}
		}
		if lines := snap.Lines[label]; len(lines) > 0 {
			last := lines[len(lines)-1]
			dto.LastActivity = last.Text
			dto.LastChannel = last.Channel
		}

		agents = append(agents, dto)
		if dto.Utility {
			totals.Utility++
		} else {
			totals.Agents++
		}
		switch dto.State {
		case "streaming":
			totals.Streaming++
		case "paused":
			totals.Paused++
		case "error":
			totals.Error++
		}
		totals.InputTokens += dto.InputTokens
		totals.OutputTokens += dto.OutputTokens
		totals.ReasoningTokens += dto.Reasoning
		totals.CacheReadTokens += dto.CacheRead
		totals.CacheWrite += dto.CacheWrite
		totals.Rate += dto.Rate
	}

	wireResp := s.fetchWire(200, agents)
	dInfo.WireLive = !wireResp.Synthetic && dInfo.Running

	resp := SnapshotResponse{
		At:        snap.At,
		Daemon:    dInfo,
		Agents:    agents,
		Totals:    totals,
		WireStats: wireResp.Stats,
	}
	if snap.Err != nil {
		resp.Error = snap.Err.Error()
	}

	s.mu.Lock()
	s.lastSnap = resp
	s.wireLive = dInfo.WireLive
	s.mu.Unlock()
	return resp
}

func (s *Server) currentSnapshot() SnapshotResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastSnap
}

func (s *Server) preferredVFSPath(a agtop.Agent) string {
	if len(a.Aliases) > 0 {
		return filepath.Join(s.cfg.MountPoint, a.Aliases[0])
	}
	return filepath.Join(s.cfg.MountPoint, "by-id", a.ID)
}

func parseStatusExtras(data []byte) (modelOverride string, revealThinking bool) {
	for _, line := range strings.Split(string(data), "\n") {
		k, v, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		switch k {
		case "model_override":
			modelOverride = v
		case "reveal_thinking":
			revealThinking = v == "on" || v == "true"
		}
	}
	return modelOverride, revealThinking
}

func (s *Server) fetchWire(limit int, agents []AgentDTO) WireAPIResponse {
	c := daemon.NewControlClient(s.cfg.StateDir)
	u := fmt.Sprintf("http://unix/v1/wire?limit=%d", limit)
	resp, err := c.Get(u)
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			var wire daemon.WireSnapshotResponse
			if json.NewDecoder(resp.Body).Decode(&wire) == nil {
				return WireAPIResponse{Events: wire.Events, Stats: wire.Stats}
			}
		}
	}

	// Fallback: synthesize wire events from each session's `trace` file.
	traces := make(map[string]string, len(agents))
	for _, a := range agents {
		if b, rErr := os.ReadFile(filepath.Join(s.cfg.MountPoint, "by-id", a.ID, "trace")); rErr == nil {
			traces[a.ID] = string(b)
		}
	}
	events, stats := SynthesizeWireEvents(agents, traces)
	if limit > 0 && len(events) > limit {
		events = events[len(events)-limit:]
	}
	return WireAPIResponse{Events: events, Stats: stats, Synthetic: true}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	data, err := assetsFS.ReadFile("assets/index.html")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(data)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.currentSnapshot())
}

func (s *Server) handleWire(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	snap := s.currentSnapshot()
	writeJSON(w, http.StatusOK, s.fetchWire(limit, snap.Agents))
}

func (s *Server) handleSessionDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validSessionIDRe.MatchString(id) {
		http.Error(w, "invalid session id", http.StatusBadRequest)
		return
	}

	dir := filepath.Join(s.cfg.MountPoint, "by-id", id)
	statusRaw, err := os.ReadFile(filepath.Join(dir, "status"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Find matching AgentDTO from latest snapshot (for rate/hist/tree) or build from status.
	var agent AgentDTO
	found := false
	snap := s.currentSnapshot()
	for _, a := range snap.Agents {
		if a.ID == id {
			agent = a
			found = true
			break
		}
	}
	if !found {
		parsed := agtop.ParseStatus(statusRaw)
		if parsed.ID == "" {
			parsed.ID = id
		}
		mo, rt := parseStatusExtras(statusRaw)
		agent = AgentDTO{
			ID:             parsed.ID,
			Label:          parsed.Label(),
			Provider:       parsed.Provider,
			Slug:           parsed.Slug,
			Aliases:        parsed.Aliases,
			Source:         parsed.Source,
			Parent:         parsed.Parent,
			State:          parsed.State,
			Paused:         parsed.Paused,
			Utility:        parsed.Utility,
			Model:          parsed.Model,
			ModelOverride:  mo,
			RevealThinking: rt,
			PID:            parsed.PID,
			Process:        parsed.Process,
			Turns:          parsed.Turns,
			InputTokens:    parsed.In,
			OutputTokens:   parsed.Out,
			Reasoning:      parsed.Reasoning,
			CacheRead:      parsed.CacheRead,
			CacheWrite:     parsed.CacheWrite,
			LastError:      parsed.LastError,
			CreatedAt:      parsed.Created,
			UpdatedAt:      parsed.Updated,
			VFSPath:        s.preferredVFSPath(parsed),
		}
	}

	readFile := func(name string) []byte {
		b, _ := os.ReadFile(filepath.Join(dir, name))
		return b
	}

	ctlRaw := readFile("ctl")
	thinkingRaw := readFile("thinking")
	ioRaw := readFile("io")
	traceRaw := readFile("trace")
	contextRaw := readFile("context")
	contextXMLRaw := readFile("context.xml")

	type fileSpec struct {
		name     string
		isPipe   bool
		writable bool
		desc     string
	}
	specs := []fileSpec{
		{"ctl", false, true, "Plan 9 control plane (pause, resume, cancel, model, system, reveal-thinking, clear)"},
		{"status", false, false, "Key-value session status, process PID, model, and token counters"},
		{"thinking", false, false, "Accumulated + live Chain-of-Thought / reasoning transcript"},
		{"thinking.pipe", true, false, "0ms XNU FIFO emitting live per-turn CoT stream with clean turn EOF"},
		{"io", false, true, "Assistant replies; write a prompt to run a turn"},
		{"io.pipe", true, false, "0ms XNU FIFO streaming per-turn assistant replies"},
		{"in.pipe", true, true, "0ms XNU FIFO reading piped input until EOF -> 1 turn"},
		{"trace", false, false, "Redacted HTTP wire, tool-call, patch & PID audit log"},
		{"context", false, false, "Live conversation messages snapshot (JSONL)"},
		{"context.xml", false, false, "Live conversation synthesized as chat.xml"},
	}

	files := make([]VFSFileDTO, 0, len(specs))
	for _, sp := range specs {
		fp := filepath.Join(agent.VFSPath, sp.name)
		var size int64
		mode := "-r--r-----"
		if sp.isPipe {
			mode = "lrwxr-xr-x"
		}
		if fi, sErr := os.Lstat(filepath.Join(dir, sp.name)); sErr == nil {
			mode = fi.Mode().String()
			if !sp.isPipe {
				size = fi.Size()
			}
		}
		files = append(files, VFSFileDTO{
			Name:        sp.name,
			Path:        fp,
			Mode:        mode,
			Size:        size,
			IsPipe:      sp.isPipe,
			Writable:    sp.writable,
			Description: sp.desc,
		})
	}

	writeJSON(w, http.StatusOK, SessionDetailResponse{
		Agent:        agent,
		StatusRaw:    string(statusRaw),
		CtlRaw:       string(ctlRaw),
		Thinking:     string(thinkingRaw),
		IO:           string(ioRaw),
		TraceRaw:     string(traceRaw),
		TraceEntries: ParseTraceLines(string(traceRaw)),
		Context:      ParseContextJSONL(contextRaw),
		ContextXML:   string(contextXMLRaw),
		Files:        files,
	})
}

func (s *Server) handleSessionCtl(w http.ResponseWriter, r *http.Request) {
	if !isLocalOrigin(r) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	id := r.PathValue("id")
	if !validSessionIDRe.MatchString(id) {
		http.Error(w, "invalid session id", http.StatusBadRequest)
		return
	}
	var req struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd := strings.TrimSpace(req.Command)
	if cmd == "" {
		http.Error(w, "command is required", http.StatusBadRequest)
		return
	}
	if err := agtop.WriteCtl(s.cfg.MountPoint, id, cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.refreshSnapshot()
	ctlRaw, _ := os.ReadFile(filepath.Join(s.cfg.MountPoint, "by-id", id, "ctl"))
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"command": cmd,
		"ctl_raw": string(ctlRaw),
	})
}

func (s *Server) handleSessionPrompt(w http.ResponseWriter, r *http.Request) {
	if !isLocalOrigin(r) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	id := r.PathValue("id")
	if !validSessionIDRe.MatchString(id) {
		http.Error(w, "invalid session id", http.StatusBadRequest)
		return
	}
	var req struct {
		Prompt string `json:"prompt"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		http.Error(w, "prompt is required", http.StatusBadRequest)
		return
	}
	ioPath := filepath.Join(s.cfg.MountPoint, "by-id", id, "io")
	f, err := os.OpenFile(ioPath, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if _, err := f.WriteString(prompt + "\n"); err != nil {
		_ = f.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := f.Close(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSpawn(w http.ResponseWriter, r *http.Request) {
	if !isLocalOrigin(r) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	s.proxyControlPOST(w, r, "http://unix/v1/spawn")
}

func (s *Server) handleKill(w http.ResponseWriter, r *http.Request) {
	if !isLocalOrigin(r) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	s.proxyControlPOST(w, r, "http://unix/v1/kill")
}

func (s *Server) handleProxyToggle(w http.ResponseWriter, r *http.Request) {
	if !isLocalOrigin(r) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	s.proxyControlPOST(w, r, "http://unix/v1/proxy")
}

func (s *Server) proxyControlPOST(w http.ResponseWriter, r *http.Request, target string) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 256<<10))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c := daemon.NewControlClient(s.cfg.StateDir)
	resp, err := c.Post(target, "application/json", bytes.NewReader(body))
	if err != nil {
		http.Error(w, fmt.Sprintf("agtd unavailable: %v", err), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusOK {
		s.refreshSnapshot()
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(out)
}

func (s *Server) handleEventsSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	var writeMu sync.Mutex
	sendEvent := func(name string, payload any) bool {
		b, err := json.Marshal(payload)
		if err != nil {
			return true
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, b); err != nil {
			return false
		}
		_ = rc.Flush()
		return true
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// 1. Immediate initial state push.
	snap := s.currentSnapshot()
	if !sendEvent("snapshot", snap) {
		return
	}
	wireInit := s.fetchWire(200, snap.Agents)
	if !sendEvent("wire_snapshot", wireInit) {
		return
	}

	// 2. Stream live firehose events from agtd.sock /v1/tail (with reconnect).
	go s.streamDaemonFirehose(ctx, sendEvent)

	// 3. Stream live wire events from agtd.sock /v1/wire/stream if supported.
	go s.streamDaemonWire(ctx, sendEvent)

	// 4. Periodic snapshot ticks + keepalive.
	snapTicker := time.NewTicker(900 * time.Millisecond)
	defer snapTicker.Stop()
	keepaliveTicker := time.NewTicker(15 * time.Second)
	defer keepaliveTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-snapTicker.C:
			if !sendEvent("snapshot", s.currentSnapshot()) {
				return
			}
		case <-keepaliveTicker.C:
			writeMu.Lock()
			_, err := io.WriteString(w, ": keepalive\n\n")
			_ = rc.Flush()
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func (s *Server) streamDaemonFirehose(ctx context.Context, send func(string, any) bool) {
	client := daemon.NewControlStreamClient(s.cfg.StateDir)
	linesParam := "150"
	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/v1/tail?all=1&lines="+linesParam, nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-time.After(1500 * time.Millisecond):
				continue
			}
		}
		linesParam = "0"
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
		for scanner.Scan() {
			var ev session.FirehoseEvent
			if json.Unmarshal(scanner.Bytes(), &ev) != nil {
				continue
			}
			if !send("firehose", ev) {
				_ = resp.Body.Close()
				return
			}
		}
		_ = resp.Body.Close()
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-time.After(800 * time.Millisecond):
		}
	}
}

func (s *Server) streamDaemonWire(ctx context.Context, send func(string, any) bool) {
	client := daemon.NewControlStreamClient(s.cfg.StateDir)
	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/v1/wire/stream?limit=0", nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		if resp.StatusCode == http.StatusNotFound {
			// Running daemon predates /v1/wire/stream; refresh synthesized wire snapshots periodically.
			_ = resp.Body.Close()
			t := time.NewTicker(2 * time.Second)
			for {
				select {
				case <-ctx.Done():
					t.Stop()
					return
				case <-s.stopCh:
					t.Stop()
					return
				case <-t.C:
					snap := s.currentSnapshot()
					if !send("wire_snapshot", s.fetchWire(200, snap.Agents)) {
						t.Stop()
						return
					}
				}
			}
		}
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			var ev proxy.WireEvent
			if json.Unmarshal(scanner.Bytes(), &ev) != nil {
				continue
			}
			if !send("wire", ev) {
				_ = resp.Body.Close()
				return
			}
		}
		_ = resp.Body.Close()
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-time.After(800 * time.Millisecond):
		}
	}
}

func isLocalOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	h := u.Hostname()
	return h == "127.0.0.1" || h == "localhost" || h == "::1"
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
