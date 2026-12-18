//go:build darwin

package daemon

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/ca"
	"github.com/center-inc/agt/internal/proxy"
	"github.com/center-inc/agt/internal/session"
)

// TestShutdownReleasesProxyBeforeControlSocket verifies that when a daemon shuts
// down via /v1/shutdown, its proxy TCP port is already free by the time the
// control socket stops answering QueryStatus (preventing `agt down && agt up`
// from hitting "address already in use").
func TestShutdownReleasesProxyBeforeControlSocket(t *testing.T) {
	stateDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(stateDir, "run"), 0o700); err != nil {
		t.Fatal(err)
	}
	auth, err := ca.LoadOrCreate(filepath.Join(stateDir, "ca"))
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := session.NewManager(filepath.Join(stateDir, "run", "pipes"), nil)
	if err != nil {
		t.Fatal(err)
	}
	pSrv, err := proxy.NewServer(proxy.Config{
		ListenAddr: "127.0.0.1:0",
		Authority:  auth,
		Manager:    mgr,
	})
	if err != nil {
		mgr.Close()
		t.Fatal(err)
	}
	if err := pSrv.Start(); err != nil {
		mgr.Close()
		t.Fatal(err)
	}
	proxyAddr := pSrv.Addr()

	sockPath := ControlSocketPath(stateDir)
	ctlLn, err := net.Listen("unix", sockPath)
	if err != nil {
		_ = pSrv.Close()
		mgr.Close()
		t.Fatal(err)
	}

	d := &Daemon{
		cfg:        Config{StateDir: stateDir, RevealThinking: true},
		authority:  auth,
		manager:    mgr,
		proxySrv:   pSrv,
		ctlLn:      ctlLn,
		shutdownCh: make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status", d.handleStatus)
	mux.HandleFunc("/v1/shutdown", d.handleShutdown)
	d.ctlHTTP = &http.Server{Handler: mux}
	go func() { _ = d.ctlHTTP.Serve(ctlLn) }()
	t.Cleanup(func() { _ = d.Close() })

	// Trigger shutdown just like `agt down`.
	c := NewControlClient(stateDir)
	resp, err := c.Post("http://unix/v1/shutdown", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /v1/shutdown: %v", err)
	}
	_ = resp.Body.Close()

	// Poll QueryStatus just like `agt down` until the control socket disappears.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, qErr := QueryStatus(stateDir, false); qErr != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Immediately re-bind the exact proxy address; must succeed on the first try.
	ln, err := net.Listen("tcp", proxyAddr)
	if err != nil {
		t.Fatalf("proxy port %s still bound after control socket closed: %v", proxyAddr, err)
	}
	_ = ln.Close()
}
