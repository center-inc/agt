//go:build darwin

package daemon

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/center-inc/agt/internal/ca"
	"github.com/center-inc/agt/internal/providers"
	"github.com/center-inc/agt/internal/proxy"
	"github.com/center-inc/agt/internal/session"
	"github.com/center-inc/agt/internal/version"
	"github.com/center-inc/agt/internal/vfs"
)

type Config struct {
	StateDir            string
	MountPoint          string
	ListenAddr          string
	ExtraMITMHosts      []string
	RevealThinking      bool // new agents start with reveal-thinking on (requests are patched)
	EnableSystemProxy   bool
	RejectSelfPID       bool
	AnthropicBaseURL    string
	OpenAIBaseURL       string
	GeminiBaseURL       string
	GrokBaseURL         string
	UpstreamTLSConfig   *tls.Config
	HostTargetOverrides map[string]string
}

func DefaultStateDir() string {
	if v := os.Getenv("AGT_STATE_DIR"); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".agt")
}

func DefaultMountPoint() string {
	if v := os.Getenv("AGT_MOUNT"); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".agt", "fs")
}

func ControlSocketPath(stateDir string) string {
	abs, err := filepath.Abs(stateDir)
	if err == nil {
		stateDir = abs
	}
	direct := filepath.Join(stateDir, "run", "agtd.sock")
	// Darwin sockaddr_un.sun_path has a strict 104-byte limit (returns EINVAL if exceeded).
	if len(direct) <= 96 {
		return direct
	}
	sum := sha256.Sum256([]byte(stateDir))
	shortDir := fmt.Sprintf("/tmp/agt-%d-%s", os.Getuid(), hex.EncodeToString(sum[:6]))
	_ = os.MkdirAll(shortDir, 0o700)
	_ = os.Chmod(shortDir, 0o700)
	return filepath.Join(shortDir, "ctl.sock")
}

func PIDFilePath(stateDir string) string {
	return filepath.Join(stateDir, "run", "agtd.pid")
}

type StatusResponse struct {
	Running         bool                  `json:"running"`
	Version         string                `json:"version"`
	PID             int                   `json:"pid"`
	MountPoint      string                `json:"mount_point"`
	Mounted         bool                  `json:"mounted"`
	NFSPort         int                   `json:"nfs_port"`
	ProxyAddr       string                `json:"proxy_addr"`
	StateDir        string                `json:"state_dir"`
	CACertPath      string                `json:"ca_cert_path"`
	CABundlePath    string                `json:"ca_bundle_path"`
	CATrusted       bool                  `json:"ca_trusted"`
	SystemProxy     bool                  `json:"system_proxy"`
	RevealThinking  bool                  `json:"reveal_thinking,omitempty"`
	SessionCount    int                   `json:"session_count"`
	ActiveStreaming int64                 `json:"active_streaming"`
	StartedAt       time.Time             `json:"started_at"`
	Sessions        []session.SessionInfo `json:"sessions,omitempty"`
}

type SpawnRequest struct {
	Provider string `json:"provider"`
	Name     string `json:"name"`
	Model    string `json:"model,omitempty"`
	System   string `json:"system,omitempty"`
}

// KillRequest names an agent by ID, alias, slug, or unique ID prefix.
type KillRequest struct {
	Target string `json:"target"`
}

type ProxyToggleRequest struct {
	Enable bool `json:"enable"`
}

type Daemon struct {
	cfg        Config
	startedAt  time.Time
	authority  *ca.Authority
	manager    *session.Manager
	proxySrv   *proxy.Server
	mountSrv   *vfs.MountServer
	sysProxy   SystemProxyManager
	ctlLn      net.Listener
	ctlHTTP    *http.Server
	shutdownCh chan struct{}
	closeOnce  sync.Once
}

func New(cfg Config) (*Daemon, error) {
	if cfg.StateDir == "" {
		cfg.StateDir = DefaultStateDir()
	}
	if cfg.MountPoint == "" {
		cfg.MountPoint = DefaultMountPoint()
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:8899"
	}

	absState, err := filepath.Abs(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	cfg.StateDir = absState

	absMount, err := filepath.Abs(cfg.MountPoint)
	if err != nil {
		return nil, err
	}
	cfg.MountPoint = absMount

	if err := os.MkdirAll(filepath.Join(cfg.StateDir, "run"), 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(cfg.StateDir, 0o700)
	_ = os.Chmod(filepath.Join(cfg.StateDir, "run"), 0o700)

	auth, err := ca.LoadOrCreate(filepath.Join(cfg.StateDir, "ca"))
	if err != nil {
		return nil, err
	}

	directClient := providers.NewDirectClient(providers.ClientConfig{
		StateDir:         cfg.StateDir,
		AnthropicBaseURL: cfg.AnthropicBaseURL,
		OpenAIBaseURL:    cfg.OpenAIBaseURL,
		GeminiBaseURL:    cfg.GeminiBaseURL,
		GrokBaseURL:      cfg.GrokBaseURL,
		TLSConfig:        cfg.UpstreamTLSConfig,
	})

	mgr, err := session.NewManager(filepath.Join(cfg.StateDir, "run", "pipes"), directClient)
	if err != nil {
		return nil, err
	}

	mgr.SetProcessAncestry(proxy.ProcessAncestors)
	mgr.SetRevealThinkingDefault(cfg.RevealThinking)

	pSrv, err := proxy.NewServer(proxy.Config{
		ListenAddr:          cfg.ListenAddr,
		Authority:           auth,
		Manager:             mgr,
		ExtraMITMHosts:      cfg.ExtraMITMHosts,
		RejectSelfPID:       cfg.RejectSelfPID,
		UpstreamTLSConfig:   cfg.UpstreamTLSConfig,
		HostTargetOverrides: cfg.HostTargetOverrides,
	})
	if err != nil {
		mgr.Close()
		return nil, err
	}

	mSrv, err := vfs.NewMountServer(cfg.MountPoint, mgr)
	if err != nil {
		mgr.Close()
		return nil, err
	}

	return &Daemon{
		cfg:        cfg,
		authority:  auth,
		manager:    mgr,
		proxySrv:   pSrv,
		mountSrv:   mSrv,
		shutdownCh: make(chan struct{}),
	}, nil
}

func (d *Daemon) Start() error {
	d.startedAt = time.Now()

	// Go already turns a broken FIFO write into EPIPE; this also keeps a foreground
	// daemon alive when whatever reads its stdout/stderr goes away. It is scoped to the
	// daemon so CLI commands like `agt tail | head` still exit on a closed pipe.
	signal.Ignore(syscall.SIGPIPE)

	if err := d.proxySrv.Start(); err != nil {
		return fmt.Errorf("start MITM proxy: %w", err)
	}

	if err := d.mountSrv.StartAndMount(); err != nil {
		_ = d.proxySrv.Close()
		return fmt.Errorf("mount VFS: %w", err)
	}

	sockPath := ControlSocketPath(d.cfg.StateDir)
	_ = os.Remove(sockPath)
	ctlLn, err := net.Listen("unix", sockPath)
	if err != nil {
		_ = d.mountSrv.Close()
		_ = d.proxySrv.Close()
		return fmt.Errorf("listen control socket: %w", err)
	}
	_ = os.Chmod(sockPath, 0o600)
	d.ctlLn = ctlLn

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status", d.handleStatus)
	mux.HandleFunc("/v1/sessions", d.handleSessions)
	mux.HandleFunc("/v1/spawn", d.handleSpawn)
	mux.HandleFunc("/v1/kill", d.handleKill)
	mux.HandleFunc("/v1/proxy", d.handleProxyToggle)
	mux.HandleFunc("/v1/tail", d.handleTail)
	mux.HandleFunc("/v1/wire", d.handleWire)
	mux.HandleFunc("/v1/wire/stream", d.handleWireStream)
	mux.HandleFunc("/v1/shutdown", d.handleShutdown)

	d.ctlHTTP = &http.Server{Handler: mux}
	go func() {
		_ = d.ctlHTTP.Serve(ctlLn)
	}()

	_ = os.WriteFile(PIDFilePath(d.cfg.StateDir), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)

	if d.cfg.EnableSystemProxy {
		go func() {
			if _, err := d.sysProxy.Enable(d.proxySrv.Addr()); err != nil {
				fmt.Fprintf(os.Stderr, "warning: failed to enable macOS system proxy: %v\n", err)
			}
		}()
	}

	return nil
}

func (d *Daemon) ShutdownCh() <-chan struct{} {
	return d.shutdownCh
}

func (d *Daemon) Manager() *session.Manager { return d.manager }
func (d *Daemon) Authority() *ca.Authority  { return d.authority }
func (d *Daemon) ProxyAddr() string         { return d.proxySrv.Addr() }
func (d *Daemon) MountPoint() string        { return d.mountSrv.MountPoint() }

func (d *Daemon) Close() error {
	var retErr error
	d.closeOnce.Do(func() {
		select {
		case <-d.shutdownCh:
		default:
			close(d.shutdownCh)
		}

		var errs []error
		// Tear down external resources (system proxy, TCP proxy port, NFS mount,
		// session pipes) BEFORE closing the control socket so `agt down` does not
		// return while port 8899 or the mount point are still held by this process.
		//
		// Only undo what this daemon did: Disable with no recorded services switches off
		// the web proxy on every network service, clobbering a user's own proxy settings.
		if d.sysProxy.Enabled() {
			_ = d.sysProxy.Disable()
		}

		if d.proxySrv != nil {
			if err := d.proxySrv.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if d.mountSrv != nil {
			if err := d.mountSrv.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if d.manager != nil {
			d.manager.Close()
		}

		if d.ctlHTTP != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = d.ctlHTTP.Shutdown(ctx)
			cancel()
		}
		if d.ctlLn != nil {
			_ = d.ctlLn.Close()
		}
		_ = os.Remove(ControlSocketPath(d.cfg.StateDir))
		_ = os.Remove(PIDFilePath(d.cfg.StateDir))
		retErr = errors.Join(errs...)
	})
	return retErr
}

func (d *Daemon) BuildStatus(includeSessions bool) StatusResponse {
	list := d.manager.ListSessions()
	var infos []session.SessionInfo
	if includeSessions {
		infos = make([]session.SessionInfo, 0, len(list))
		for _, s := range list {
			infos = append(infos, s.Info())
		}
	}
	var mountPoint string
	var mounted bool
	var nfsPort int
	if d.mountSrv != nil {
		mountPoint = d.mountSrv.MountPoint()
		mounted = vfs.IsMountedDarwin(mountPoint)
		nfsPort = d.mountSrv.Port()
	}
	var proxyAddr string
	if d.proxySrv != nil {
		proxyAddr = d.proxySrv.Addr()
	}
	return StatusResponse{
		Running:         true,
		Version:         version.Get(),
		PID:             os.Getpid(),
		MountPoint:      mountPoint,
		Mounted:         mounted,
		NFSPort:         nfsPort,
		ProxyAddr:       proxyAddr,
		StateDir:        d.cfg.StateDir,
		CACertPath:      d.authority.CertPath(),
		CABundlePath:    d.authority.BundlePath(),
		CATrusted:       d.authority.IsTrustedDarwin(),
		SystemProxy:     d.sysProxy.Enabled(),
		RevealThinking:  d.cfg.RevealThinking,
		SessionCount:    len(list),
		ActiveStreaming: d.manager.ActiveStreamingCount(),
		StartedAt:       d.startedAt,
		Sessions:        infos,
	}
}

func (d *Daemon) handleStatus(w http.ResponseWriter, r *http.Request) {
	select {
	case <-d.shutdownCh:
		// Keep reporting Running=true while Close() finishes releasing the proxy
		// port and NFS mount so `agt down` waits for teardown to complete.
		writeJSON(w, http.StatusOK, StatusResponse{
			Running: true,
			PID:     os.Getpid(),
		})
		return
	default:
	}
	inc := r.URL.Query().Get("sessions") == "1"
	writeJSON(w, http.StatusOK, d.BuildStatus(inc))
}

func (d *Daemon) handleSessions(w http.ResponseWriter, r *http.Request) {
	list := d.manager.ListSessions()
	infos := make([]session.SessionInfo, 0, len(list))
	for _, s := range list {
		infos = append(infos, s.Info())
	}
	writeJSON(w, http.StatusOK, infos)
}

func (d *Daemon) handleKill(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req KillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sess, err := d.manager.Find(req.Target)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	info := sess.Info()
	if _, err := d.manager.Kill(sess.ID); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, info)
}

func (d *Daemon) handleSpawn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req SpawnRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sess, err := d.manager.Spawn(req.Provider, req.Name, req.Model, req.System)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, sess.Info())
}

func (d *Daemon) handleProxyToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ProxyToggleRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Enable {
		svcs, err := d.sysProxy.Enable(d.proxySrv.Addr())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "services": svcs, "proxy": d.proxySrv.Addr()})
		return
	}
	_ = d.sysProxy.Disable()
	writeJSON(w, http.StatusOK, map[string]any{"enabled": false})
}

func (d *Daemon) handleShutdown(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"shutting_down": true})
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = d.Close()
	}()
}

func (d *Daemon) handleTail(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lines := 25
	if v := q.Get("lines"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			lines = n
		}
	}
	target := strings.ToLower(strings.TrimSpace(q.Get("target")))
	channel := strings.ToLower(strings.TrimSpace(q.Get("channel")))
	includeUtility := q.Get("all") == "1"

	// A by-provider/<p>/<slug> target names a session whose firehose label is usually
	// its alias (claude1), not its slug, so resolve slugs to a session id up front.
	normProv := providers.NormalizeProvider(target)
	slugID := ""
	if target != "" && normProv == "" {
		for _, p := range providers.All {
			if s := d.manager.GetByProviderSlug(p, target); s != nil {
				slugID = s.ID
				break
			}
		}
	}

	matches := func(ev session.FirehoseEvent) bool {
		if ev.IsUtility && !includeUtility {
			return false
		}
		if channel != "" && strings.ToLower(ev.Channel) != channel {
			return false
		}
		if target == "" {
			return true
		}
		if normProv != "" {
			return ev.Provider == normProv
		}
		lbl := strings.ToLower(ev.Label)
		sid := strings.ToLower(ev.SessionID)
		// Exact label (claude1), "<provider>/<slug>" label of an alias-less session, or
		// session id prefix. A plain substring match made `claude1` also match claude10.
		return lbl == target || strings.HasSuffix(lbl, "/"+target) ||
			strings.HasPrefix(sid, target) || (slugID != "" && ev.SessionID == slugID)
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	_ = rc.Flush()

	backlog, ch, unsub := d.manager.Firehose().Subscribe(lines)
	defer unsub()

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, ev := range backlog {
		if matches(ev) {
			if err := enc.Encode(ev); err != nil {
				return
			}
		}
	}
	_ = rc.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-d.shutdownCh:
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if matches(ev) {
				if err := enc.Encode(ev); err != nil {
					return
				}
				_ = rc.Flush()
			}
		}
	}
}

type WireSnapshotResponse struct {
	Events []proxy.WireEvent `json:"events"`
	Stats  proxy.WireStats   `json:"stats"`
}

func (d *Daemon) handleWire(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			limit = n
		}
	}
	events, stats := d.proxySrv.Wire().Snapshot(limit)
	writeJSON(w, http.StatusOK, WireSnapshotResponse{Events: events, Stats: stats})
}

func (d *Daemon) handleWireStream(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			limit = n
		}
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	_ = rc.Flush()

	backlog, ch, unsub := d.proxySrv.Wire().Subscribe(limit)
	defer unsub()

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, ev := range backlog {
		if err := enc.Encode(ev); err != nil {
			return
		}
	}
	_ = rc.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-d.shutdownCh:
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if err := enc.Encode(ev); err != nil {
				return
			}
			_ = rc.Flush()
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

// Client helper for CLI talking over the Unix control socket

func NewControlClient(stateDir string) *http.Client {
	return newControlClient(stateDir, 5*time.Second)
}

// NewControlStreamClient is NewControlClient without a timeout, for long-lived streams.
func NewControlStreamClient(stateDir string) *http.Client {
	return newControlClient(stateDir, 0)
}

func newControlClient(stateDir string, timeout time.Duration) *http.Client {
	sock := ControlSocketPath(stateDir)
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy: nil,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sock)
			},
		},
	}
}

func QueryStatus(stateDir string, withSessions bool) (*StatusResponse, error) {
	c := NewControlClient(stateDir)
	u := "http://unix/v1/status"
	if withSessions {
		u += "?sessions=1"
	}
	resp, err := c.Get(u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("daemon status HTTP %d", resp.StatusCode)
	}
	var st StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func FormatShellEnv(proxyAddr, certPath, bundlePath string, fish bool) string {
	var b strings.Builder
	if !strings.HasPrefix(proxyAddr, "http://") {
		proxyAddr = "http://" + proxyAddr
	}
	if bundlePath == "" {
		bundlePath = certPath
	}
	noProxy := "127.0.0.1,localhost,::1,.local"
	// NODE_EXTRA_CA_CERTS appends to Node's built-in roots (rootCA.pem is ideal).
	// SSL_CERT_FILE, REQUESTS_CA_BUNDLE, and CURL_CA_BUNDLE replace the system root store
	// in Go (e.g. agy), OpenSSL, Python requests/httpx, and curl, so they MUST point to
	// the combined ca-bundle.pem (system roots + agt Root CA).
	vars := [][2]string{
		{"HTTPS_PROXY", proxyAddr},
		{"HTTP_PROXY", proxyAddr},
		{"NO_PROXY", noProxy},
		{"no_proxy", noProxy},
		{"NODE_EXTRA_CA_CERTS", certPath},
		{"SSL_CERT_FILE", bundlePath},
		{"REQUESTS_CA_BUNDLE", bundlePath},
		{"CURL_CA_BUNDLE", bundlePath},
	}
	for _, kv := range vars {
		if fish {
			fmt.Fprintf(&b, "set -gx %s %q;\n", kv[0], kv[1])
		} else {
			fmt.Fprintf(&b, "export %s=%q\n", kv[0], kv[1])
		}
	}
	return b.String()
}

func FormatShellUnset(fish bool) string {
	keys := []string{
		"HTTPS_PROXY",
		"HTTP_PROXY",
		"NO_PROXY",
		"no_proxy",
		"NODE_EXTRA_CA_CERTS",
		"SSL_CERT_FILE",
		"REQUESTS_CA_BUNDLE",
		"CURL_CA_BUNDLE",
	}
	var b strings.Builder
	for _, k := range keys {
		if fish {
			fmt.Fprintf(&b, "set -e %s;\n", k)
		} else {
			fmt.Fprintf(&b, "unset %s\n", k)
		}
	}
	return b.String()
}
