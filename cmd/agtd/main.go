//go:build darwin

// agtd is the agt daemon: it serves the synthetic filesystem over NFS, mounts it,
// and runs the local LLM MITM proxy. It runs in the foreground; `agt up` starts it
// in the background and `agt down` stops it.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/center-inc/agt/internal/daemon"
	"github.com/center-inc/agt/internal/version"
)

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	// The system-proxy crash-recovery watchdog re-executes this binary.
	if len(os.Args) > 1 && os.Args[1] == "__proxy-watchdog" {
		daemon.RunProxyWatchdog(os.Args[2:])
		return
	}
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "agtd: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("agtd", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: agtd [flags]   (normally started via `agt up`)\n\n")
		fs.PrintDefaults()
	}
	mountPoint := fs.String("mount", daemon.DefaultMountPoint(), "mount path for the agt filesystem")
	listenAddr := fs.String("listen", "127.0.0.1:8899", "local MITM proxy listen address")
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	sysProxy := fs.Bool("system-proxy", false, "configure macOS system HTTP/HTTPS proxy while running")
	var extraHosts multiFlag
	fs.Var(&extraHosts, "mitm-host", "additional hostname to TLS-intercept (repeatable)")
	revealThinking := fs.Bool("reveal-thinking", false, "patch requests so providers send readable reasoning the client didn't ask for (off: forward requests untouched)")
	showVersion := fs.Bool("version", false, "print version and exit")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	if *showVersion {
		fmt.Println(version.String("agtd"))
		return nil
	}

	if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.Running {
		return fmt.Errorf("already running (pid %d), mounted at %s", st.PID, st.MountPoint)
	}

	d, err := daemon.New(daemon.Config{
		StateDir:          *stateDir,
		MountPoint:        *mountPoint,
		ListenAddr:        *listenAddr,
		ExtraMITMHosts:    extraHosts,
		EnableSystemProxy: *sysProxy,
		RevealThinking:    *revealThinking,
		RejectSelfPID:     true,
	})
	if err != nil {
		return err
	}
	if err := d.Start(); err != nil {
		return err
	}
	fmt.Printf("agtd listening on %s, mounted at %s (pid %d)\n", d.ProxyAddr(), d.MountPoint(), os.Getpid())

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-sigCh:
	case <-d.ShutdownCh():
	}
	return d.Close()
}
