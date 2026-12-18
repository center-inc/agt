//go:build darwin

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/center-inc/agt/internal/agtop"
	"github.com/center-inc/agt/internal/ca"
	"github.com/center-inc/agt/internal/daemon"
	"github.com/center-inc/agt/internal/session"
	"github.com/center-inc/agt/internal/version"
	"github.com/center-inc/agt/internal/vfs"
	"github.com/center-inc/agt/internal/webui"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "up":
		err = cmdUp(args)
	case "down":
		err = cmdDown(args)
	case "status":
		err = cmdStatus(args)
	case "ls":
		err = cmdLS(args)
	case "tail":
		err = cmdTail(args)
	case "top":
		err = agtop.Main(args, daemon.DefaultMountPoint())
	case "ui", "web":
		err = cmdUI(args)
	case "env":
		err = cmdEnv(args)
	case "ca":
		err = cmdCA(args)
	case "proxy":
		err = cmdProxy(args)
	case "spawn":
		err = cmdSpawn(args)
	case "kill":
		err = cmdKill(args)
	case "version", "--version", "-v":
		err = cmdVersion(args)
	case "help", "-h", "--help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`agt — agents as files: a synthetic filesystem & LLM wire proxy for macOS

Usage:
  agt up [--foreground] [--mount ~/.agt/fs] [--listen 127.0.0.1:8899] [--system-proxy] [--reveal-thinking]
  agt down
  agt status [--json]
  agt ls [--json]
  agt tail [agent|provider|path] [-n 25] [--thinking] [--channel <name>] [--json] [--no-color]
  agt top [-d 1s] [--all] [--once] [--mount ~/.agt/fs]   (same as agtop)
  agt ui [--listen 127.0.0.1:8898] [--mount ~/.agt/fs] [--no-open]
  agt env [--fish] [--unset]
  agt ca [path | bundle | trust]
  agt proxy [on | off | status]
  agt spawn <claude|openai|gemini|grok> <name> [--model <id>] [--system <prompt>]
  agt kill <agent>...        (ID, alias like claude1, name, or ~/.agt/fs/<agent> path)
  agt version [--json]

Examples:
  agt ca trust
  agt up
  eval "$(agt env)"
  tail -f ~/.agt/fs/log
  agt tail
  tee -a thinking.log < ~/.agt/fs/claude1/thinking.pipe
  mkdir ~/.agt/fs/by-provider/claude/reviewer
  tee ~/.agt/fs/reviewer/in.pipe < ~/.agt/fs/claude1/thinking.pipe
  echo "pause" > ~/.agt/fs/claude1/ctl
`)
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

// agtdPath finds the agtd binary: next to this agt executable first (so a
// ./bin build or a brew prefix stays self-consistent), then on $PATH.
func agtdPath() (string, error) {
	if exe, err := os.Executable(); err == nil {
		if resolved, err := filepath.EvalSymlinks(exe); err == nil {
			exe = resolved
		}
		sibling := filepath.Join(filepath.Dir(exe), "agtd")
		if st, err := os.Stat(sibling); err == nil && !st.IsDir() {
			return sibling, nil
		}
	}
	if p, err := exec.LookPath("agtd"); err == nil {
		return p, nil
	}
	return "", fmt.Errorf("agtd not found next to agt or on $PATH (run `make install`)")
}

func cmdUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	foreground := fs.Bool("foreground", false, "run agtd in the foreground of this terminal")
	mountPoint := fs.String("mount", daemon.DefaultMountPoint(), "mount path for the agt filesystem")
	listenAddr := fs.String("listen", "127.0.0.1:8899", "local MITM proxy listen address")
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	sysProxy := fs.Bool("system-proxy", false, "configure macOS system HTTP/HTTPS proxy while running")
	revealThinking := fs.Bool("reveal-thinking", false, "patch requests so providers send readable reasoning the client didn't ask for (off: forward requests untouched)")
	var extraHosts multiFlag
	fs.Var(&extraHosts, "mitm-host", "additional hostname to TLS-intercept (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.Running {
		fmt.Printf("agtd is already running (pid %d)\n", st.PID)
		fmt.Printf("  Mount: %s\n  Proxy: http://%s\n", st.MountPoint, st.ProxyAddr)
		return nil
	}

	agtd, err := agtdPath()
	if err != nil {
		return err
	}
	daemonArgs := []string{
		"--mount", *mountPoint,
		"--listen", *listenAddr,
		"--state-dir", *stateDir,
	}
	if *sysProxy {
		daemonArgs = append(daemonArgs, "--system-proxy")
	}
	if *revealThinking {
		daemonArgs = append(daemonArgs, "--reveal-thinking")
	}
	for _, h := range extraHosts {
		daemonArgs = append(daemonArgs, "--mitm-host", h)
	}

	if *foreground {
		// Replace this process so signals and output go straight to agtd.
		return syscall.Exec(agtd, append([]string{agtd}, daemonArgs...), os.Environ())
	}

	if err := os.MkdirAll(filepath.Join(*stateDir, "logs"), 0o700); err != nil {
		return err
	}
	logPath := filepath.Join(*stateDir, "logs", "agtd.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	var logOffset int64
	if fi, statErr := logFile.Stat(); statErr == nil {
		logOffset = fi.Size()
	}

	cmd := exec.Command(agtd, daemonArgs...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("start agtd: %w", err)
	}
	_ = logFile.Close()

	// Detect early daemon exit (e.g. bind failure or mount error) instead of
	// sitting through the full startup timeout.
	exitCh := make(chan error, 1)
	go func() { exitCh <- cmd.Wait() }()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.Mounted {
			fmt.Printf("agt up (agtd pid %d)\n", st.PID)
			fmt.Printf("  Mounted:    %s\n", st.MountPoint)
			fmt.Printf("  MITM Proxy: http://%s\n", st.ProxyAddr)
			if st.RevealThinking {
				fmt.Printf("  Reveal CoT: on (default for new agents)\n")
			}
			fmt.Printf("  Root CA:    %s (trusted=%t)\n", st.CACertPath, st.CATrusted)
			fmt.Printf("  Watch Live: tail -f %s/log   (or `agt tail`)\n", st.MountPoint)
			if !st.CATrusted {
				fmt.Printf("\nTip: run `agt ca trust` once to trust the local CA in macOS Keychain,\n     or run `eval \"$(agt env)\"` in any terminal session.\n")
			} else {
				fmt.Printf("\nTip: run `eval \"$(agt env)\"` in your shell or `agt proxy on` system-wide.\n")
			}
			return nil
		}
		select {
		case waitErr := <-exitCh:
			if msg := readLogTail(logPath, logOffset); msg != "" {
				return fmt.Errorf("agtd failed to start: %s", msg)
			}
			if waitErr != nil {
				return fmt.Errorf("agtd exited during startup: %w (check %s)", waitErr, logPath)
			}
			return fmt.Errorf("agtd exited during startup (check %s)", logPath)
		case <-time.After(80 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for agtd to mount %s (check %s)", *mountPoint, logPath)
}

func readLogTail(path string, offset int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return ""
		}
	}
	b, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func cmdDown(args []string) error {
	fs := flag.NewFlagSet("down", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	mountPoint := fs.String("mount", daemon.DefaultMountPoint(), "mount path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	st, err := daemon.QueryStatus(*stateDir, false)
	if err == nil && st.Running {
		c := daemon.NewControlClient(*stateDir)
		resp, postErr := c.Post("http://unix/v1/shutdown", "application/json", strings.NewReader("{}"))
		if postErr == nil {
			_ = resp.Body.Close()
		}
		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) {
			if _, qErr := daemon.QueryStatus(*stateDir, false); qErr != nil {
				break
			}
			time.Sleep(60 * time.Millisecond)
		}
		if st.PID > 0 {
			pidDeadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(pidDeadline) {
				if err := syscall.Kill(st.PID, 0); err == syscall.ESRCH {
					break
				}
				time.Sleep(40 * time.Millisecond)
			}
		}
		_ = vfs.ForceUnmountDarwin(st.MountPoint)
		fmt.Printf("agt stopped and unmounted %s\n", st.MountPoint)
		return nil
	}

	// Fallback if control socket was unreachable: check PID file & force unmount.
	if b, pErr := os.ReadFile(daemon.PIDFilePath(*stateDir)); pErr == nil {
		if pid, cErr := strconv.Atoi(strings.TrimSpace(string(b))); cErr == nil && pid > 0 {
			if p, fErr := os.FindProcess(pid); fErr == nil {
				_ = p.Signal(syscall.SIGTERM)
			}
		}
		_ = os.Remove(daemon.PIDFilePath(*stateDir))
	}
	_ = vfs.ForceUnmountDarwin(*mountPoint)
	fmt.Println("agt stopped")
	return nil
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	st, err := daemon.QueryStatus(*stateDir, true)
	if err != nil {
		if *asJSON {
			fmt.Println(`{"running":false}`)
			return nil
		}
		fmt.Println("agtd: stopped")
		return nil
	}

	if *asJSON {
		b, _ := json.MarshalIndent(st, "", "  ")
		fmt.Println(string(b))
		return nil
	}

	fmt.Printf("Daemon:       running (pid %d)\n", st.PID)
	fmt.Printf("Mount:        %s (mounted=%t, nfs_port=%d)\n", st.MountPoint, st.Mounted, st.NFSPort)
	fmt.Printf("MITM Proxy:   http://%s\n", st.ProxyAddr)
	fmt.Printf("System Proxy: %t\n", st.SystemProxy)
	if st.RevealThinking {
		fmt.Printf("Reveal CoT:   on (default for new agents)\n")
	}
	fmt.Printf("Root CA:      %s (keychain_trusted=%t)\n", st.CACertPath, st.CATrusted)
	if st.CABundlePath != "" {
		fmt.Printf("CA Bundle:    %s\n", st.CABundlePath)
	}
	fmt.Printf("Sessions:     %d (%d streaming)\n", st.SessionCount, st.ActiveStreaming)
	return nil
}

func cmdLS(args []string) error {
	fs := flag.NewFlagSet("ls", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	st, err := daemon.QueryStatus(*stateDir, true)
	if err != nil {
		return fmt.Errorf("agtd is not running (start with `agt up`)")
	}

	if *asJSON {
		b, _ := json.MarshalIndent(st.Sessions, "", "  ")
		fmt.Println(string(b))
		return nil
	}

	if len(st.Sessions) == 0 {
		fmt.Printf("No active sessions under %s yet.\n", st.MountPoint)
		return nil
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tALIASES\tPROVIDER\tSTATE\tMODEL\tTURNS\tIN/OUT TOK\tPROC\tPATH")
	for _, s := range st.Sessions {
		aliases := "-"
		if len(s.TopAliases) > 0 {
			aliases = strings.Join(s.TopAliases, ",")
		}
		proc := "-"
		if s.PID > 0 {
			proc = fmt.Sprintf("%s(%d)", s.Process, s.PID)
		}
		vpath := filepath.Join(st.MountPoint, "by-provider", s.Provider, s.Slug)
		fmt.Fprintf(
			tw,
			"%s\t%s\t%s\t%s\t%s\t%d\t%d/%d\t%s\t%s\n",
			s.ID, aliases, s.Provider, s.State, s.Model, s.Turns, s.InputTokens, s.OutputTokens, proc, vpath,
		)
	}
	return tw.Flush()
}

func cmdEnv(args []string) error {
	fs := flag.NewFlagSet("env", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	listenAddr := fs.String("listen", "127.0.0.1:8899", "fallback proxy address if daemon not running")
	fish := fs.Bool("fish", false, "emit fish shell syntax")
	unset := fs.Bool("unset", false, "emit unset statements for proxy and CA variables")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *unset {
		fmt.Print(daemon.FormatShellUnset(*fish))
		return nil
	}

	proxyAddr := *listenAddr
	if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.ProxyAddr != "" {
		proxyAddr = st.ProxyAddr
	}
	auth, err := ca.LoadOrCreate(filepath.Join(*stateDir, "ca"))
	if err != nil {
		return err
	}

	fmt.Print(daemon.FormatShellEnv(proxyAddr, auth.CertPath(), auth.BundlePath(), *fish))
	return nil
}

func cmdCA(args []string) error {
	sub := "path"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("ca", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	if err := fs.Parse(args); err != nil {
		return err
	}

	auth, err := ca.LoadOrCreate(filepath.Join(*stateDir, "ca"))
	if err != nil {
		return err
	}

	switch sub {
	case "path":
		fmt.Println(auth.CertPath())
	case "bundle":
		fmt.Println(auth.BundlePath())
	case "trust":
		if err := auth.TrustDarwin(); err != nil {
			return err
		}
		fmt.Printf("Trusted %s in macOS login keychain.\n", auth.CertPath())
	default:
		return fmt.Errorf("unknown `ca` subcommand %q (expected `path`, `bundle`, or `trust`)", sub)
	}
	return nil
}

func cmdProxy(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: agt proxy <on|off|status>")
	}
	sub := args[0]
	fs := flag.NewFlagSet("proxy", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	switch sub {
	case "status":
		st, err := daemon.QueryStatus(*stateDir, false)
		if err != nil {
			fmt.Println("system_proxy: off (daemon stopped)")
			return nil
		}
		fmt.Printf("system_proxy: %t (proxy=http://%s)\n", st.SystemProxy, st.ProxyAddr)
		return nil

	case "on", "off":
		enable := sub == "on"
		c := daemon.NewControlClient(*stateDir)
		body, _ := json.Marshal(daemon.ProxyToggleRequest{Enable: enable})
		resp, err := c.Post("http://unix/v1/proxy", "application/json", bytes.NewReader(body))
		if err != nil {
			if !enable {
				// Emergency direct off even if daemon is not running!
				svcs, _ := daemon.ListActiveNetworkServicesDarwin()
				daemon.DisableServicesProxyDarwin(svcs)
				fmt.Println("macOS system proxy disabled directly via networksetup.")
				return nil
			}
			return fmt.Errorf("agtd is not running (run `agt up` first): %w", err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("%s", strings.TrimSpace(string(out)))
		}
		fmt.Println(strings.TrimSpace(string(out)))
		return nil

	default:
		return fmt.Errorf("unknown `proxy` subcommand %q (expected on, off, or status)", sub)
	}
}

func cmdSpawn(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: agt spawn <claude|openai|gemini|grok> <name> [--model <id>] [--system <prompt>]")
	}
	provider := args[0]
	name := args[1]

	fs := flag.NewFlagSet("spawn", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	model := fs.String("model", "", "optional model ID")
	sysPrompt := fs.String("system", "", "optional system prompt")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}

	st, err := daemon.QueryStatus(*stateDir, false)
	if err != nil {
		return fmt.Errorf("agtd is not running (run `agt up` first)")
	}

	c := daemon.NewControlClient(*stateDir)
	body, _ := json.Marshal(daemon.SpawnRequest{
		Provider: provider,
		Name:     name,
		Model:    *model,
		System:   *sysPrompt,
	})
	resp, err := c.Post("http://unix/v1/spawn", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s", strings.TrimSpace(string(raw)))
	}

	var info struct {
		ID       string `json:"id"`
		Provider string `json:"provider"`
		Slug     string `json:"slug"`
		Model    string `json:"model"`
	}
	_ = json.Unmarshal(raw, &info)
	dir := filepath.Join(st.MountPoint, "by-provider", info.Provider, info.Slug)
	fmt.Printf("Spawned %s (%s, model=%s)\n", info.Slug, info.ID, info.Model)
	fmt.Printf("  Directory:     %s\n", dir)
	fmt.Printf("  Send prompt:   echo \"hello\" > %s/io\n", dir)
	fmt.Printf("  Pipe input:    cat prompt.txt > %s/in.pipe\n", dir)
	fmt.Printf("  Stream CoT:    tee -a thinking.log < %s/thinking.pipe\n", dir)
	return nil
}

func cmdTail(args []string) error {
	// Allow optional positional target before or after flags (e.g. `agt tail claude1 -n 50`).
	var flagArgs []string
	var posArgs []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flagArgs = append(flagArgs, a)
			// Flags taking a separate value argument:
			if (a == "-n" || a == "--lines" || a == "-lines" || a == "--channel" || a == "-channel" || a == "--state-dir" || a == "-state-dir") && i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
		} else {
			posArgs = append(posArgs, a)
		}
	}

	fs := flag.NewFlagSet("tail", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	lines := fs.Int("n", 25, "number of recent events to show initially")
	thinkingOnly := fs.Bool("thinking", false, "only show chain-of-thought events")
	channel := fs.String("channel", "", "filter by channel (session, user, thinking, tool, io, ctl, error)")
	asJSON := fs.Bool("json", false, "output structured NDJSON events")
	noColor := fs.Bool("no-color", false, "disable ANSI colors")
	includeAll := fs.Bool("all", false, "include background utility helper requests")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}

	st, err := daemon.QueryStatus(*stateDir, false)
	if err != nil {
		return fmt.Errorf("agtd is not running (start with `agt up`)")
	}

	target := ""
	if len(posArgs) > 0 {
		target = normalizeTailTarget(posArgs[0], st.MountPoint)
	}
	chFilter := *channel
	if *thinkingOnly && chFilter == "" {
		chFilter = "thinking"
	}

	useColor := !*noColor && !*asJSON && os.Getenv("NO_COLOR") == "" && isFileTTY(os.Stdout)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	q := url.Values{}
	q.Set("lines", strconv.Itoa(*lines))
	if target != "" {
		q.Set("target", target)
	}
	if chFilter != "" {
		q.Set("channel", chFilter)
	}
	if *includeAll {
		q.Set("all", "1")
	}

	reqURL := "http://unix/v1/tail?" + q.Encode()
	printedHeader := false
	client := daemon.NewControlStreamClient(*stateDir)

	for {
		if ctx.Err() != nil {
			return nil
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Daemon may be restarting (`agt down && agt up`); wait briefly and reconnect.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(400 * time.Millisecond):
				continue
			}
		}

		if !printedHeader && isFileTTY(os.Stderr) && !*asJSON {
			printedHeader = true
			scope := st.MountPoint
			if target != "" {
				scope = fmt.Sprintf("%s (filter=%s)", st.MountPoint, target)
			}
			if useColor {
				fmt.Fprintf(os.Stderr, "\033[90m==> Watching %s via http://%s (Ctrl+C to stop) <==\033[0m\n", scope, st.ProxyAddr)
			} else {
				fmt.Fprintf(os.Stderr, "==> Watching %s via http://%s (Ctrl+C to stop) <==\n", scope, st.ProxyAddr)
			}
		}

		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
		for scanner.Scan() {
			raw := scanner.Bytes()
			if *asJSON {
				fmt.Println(string(raw))
				continue
			}
			var ev session.FirehoseEvent
			if json.Unmarshal(raw, &ev) != nil {
				continue
			}
			if useColor {
				fmt.Print(formatColorFirehoseEvent(ev))
			} else {
				fmt.Print(ev.FormatLine())
			}
		}
		_ = resp.Body.Close()

		if ctx.Err() != nil {
			return nil
		}
		// Reconnect seamlessly with lines=0 so we don't duplicate backlog if daemon restarted.
		q.Set("lines", "0")
		reqURL = "http://unix/v1/tail?" + q.Encode()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(400 * time.Millisecond):
		}
	}
}

func normalizeTailTarget(raw, mountPoint string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if abs, err := filepath.Abs(raw); err == nil {
		cleanMount := filepath.Clean(mountPoint)
		if abs == cleanMount || abs == filepath.Join(cleanMount, "log") || abs == filepath.Join(cleanMount, "log.pipe") {
			return ""
		}
		if rel, rErr := filepath.Rel(cleanMount, abs); rErr == nil && !strings.HasPrefix(rel, "..") {
			parts := strings.Split(filepath.ToSlash(rel), "/")
			switch parts[0] {
			case "by-provider":
				if len(parts) == 2 || (len(parts) == 3 && (parts[2] == "log" || parts[2] == "log.pipe")) {
					return parts[1]
				}
				if len(parts) >= 3 {
					return parts[2]
				}
			case "by-id":
				if len(parts) >= 2 {
					return parts[1]
				}
			default:
				return parts[0]
			}
		}
	}
	return raw
}

func isFileTTY(f *os.File) bool {
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}

var agentPalette = []string{
	"\033[38;5;208m", // warm orange (claude)
	"\033[38;5;42m",  // emerald green (openai/codex)
	"\033[38;5;75m",  // sky blue (gemini)
	"\033[38;5;252m", // silver (grok)
	"\033[38;5;214m", // gold
	"\033[38;5;177m", // orchid
	"\033[38;5;81m",  // cyan-blue
}

func formatColorFirehoseEvent(ev session.FirehoseEvent) string {
	const reset = "\033[0m"
	const dim = "\033[90m"

	agentColor := agentPalette[int(ev.Seq)%len(agentPalette)]
	switch ev.Provider {
	case "claude":
		if ev.Seq <= 1 {
			agentColor = agentPalette[0]
		}
	case "openai":
		if ev.Seq <= 2 {
			agentColor = agentPalette[1]
		}
	case "gemini":
		if ev.Seq <= 3 {
			agentColor = agentPalette[2]
		}
	case "grok":
		if ev.Seq <= 4 {
			agentColor = agentPalette[3]
		}
	}

	ts := ev.Time.Local().Format("15:04:05.000")
	tag := ev.Label
	if ev.Channel != "" && ev.Channel != "session" {
		tag = ev.Label + ":" + ev.Channel
	}
	clean := strings.ReplaceAll(strings.ReplaceAll(ev.Text, "\r", ""), "\n", " ")

	switch ev.Channel {
	case "thinking":
		return fmt.Sprintf("%s%s%s %s[%s]%s \033[2;3m%s%s\n", dim, ts, reset, agentColor, tag, reset, clean, reset)
	case "tool", "tool_result":
		return fmt.Sprintf("%s%s%s %s[%s]%s \033[36m%s%s\n", dim, ts, reset, agentColor, tag, reset, clean, reset)
	case "user":
		return fmt.Sprintf("%s%s%s %s[%s]%s \033[1m%s%s\n", dim, ts, reset, agentColor, tag, reset, clean, reset)
	case "error":
		return fmt.Sprintf("%s%s%s %s[%s]%s \033[31m%s%s\n", dim, ts, reset, agentColor, tag, reset, clean, reset)
	case "session", "ctl":
		return fmt.Sprintf("%s%s%s %s[%s]%s \033[35m%s%s\n", dim, ts, reset, agentColor, tag, reset, clean, reset)
	default:
		return fmt.Sprintf("%s%s%s %s[%s]%s %s\n", dim, ts, reset, agentColor, tag, reset, clean)
	}
}

func cmdKill(args []string) error {
	fs := flag.NewFlagSet("kill", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	// Accept flags before or after the agent names.
	var targets []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			return err
		}
		if fs.NArg() == 0 {
			break
		}
		targets = append(targets, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(targets) == 0 {
		return fmt.Errorf("usage: agt kill <agent>...   (see `agt ls`)")
	}

	st, err := daemon.QueryStatus(*stateDir, false)
	if err != nil {
		return fmt.Errorf("agtd is not running (start with `agt up`)")
	}

	c := daemon.NewControlClient(*stateDir)
	var failed int
	for _, t := range targets {
		body, _ := json.Marshal(daemon.KillRequest{Target: normalizeTailTarget(t, st.MountPoint)})
		resp, err := c.Post("http://unix/v1/kill", "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "agt kill %s: %s\n", t, strings.TrimSpace(string(raw)))
			failed++
			continue
		}
		var info session.SessionInfo
		_ = json.Unmarshal(raw, &info)
		fmt.Printf("killed %s (%s/%s)\n", info.ID, info.Provider, info.Slug)
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d agents not killed", failed, len(targets))
	}
	return nil
}

func cmdVersion(args []string) error {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	daemonVersion := ""
	if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.Running {
		daemonVersion = st.Version
		if daemonVersion == "" {
			daemonVersion = "unknown" // agtd built before it reported a version
		}
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(map[string]string{
			"version":      version.Get(),
			"agtd_version": daemonVersion,
		})
	}
	fmt.Println(version.String("agt"))
	switch {
	case daemonVersion == "":
		fmt.Println("agtd not running")
	case daemonVersion != version.Get():
		fmt.Printf("agtd %s (running; differs from agt, restart with `agt down && agt up`)\n", daemonVersion)
	default:
		fmt.Printf("agtd %s (running)\n", daemonVersion)
	}
	return nil
}

func cmdUI(args []string) error {
	fs := flag.NewFlagSet("ui", flag.ContinueOnError)
	listenAddr := fs.String("listen", "127.0.0.1:8898", "HTTP listen address for the web UI")
	mountPoint := fs.String("mount", daemon.DefaultMountPoint(), "mount path for the agt filesystem")
	stateDir := fs.String("state-dir", daemon.DefaultStateDir(), "state directory")
	noOpen := fs.Bool("no-open", false, "do not open the browser automatically")
	if err := fs.Parse(args); err != nil {
		return err
	}

	srv := webui.NewServer(webui.Config{
		ListenAddr: *listenAddr,
		MountPoint: *mountPoint,
		StateDir:   *stateDir,
	})
	if err := srv.Start(); err != nil {
		return fmt.Errorf("start web UI: %w", err)
	}
	defer srv.Close()

	uiURL := srv.URL()
	fmt.Printf("agt ui listening on %s\n", uiURL)
	fmt.Printf("  Mount: %s\n", *mountPoint)
	if st, err := daemon.QueryStatus(*stateDir, false); err == nil && st.Running {
		fmt.Printf("  Proxy: http://%s (agtd pid %d)\n", st.ProxyAddr, st.PID)
	} else {
		fmt.Printf("  Note:  agtd does not appear to be running (start with `agt up`)\n")
	}
	fmt.Println("  Press Ctrl+C to stop.")

	if !*noOpen {
		_ = exec.Command("open", uiURL).Start()
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	return nil
}
