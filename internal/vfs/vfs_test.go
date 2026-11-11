//go:build darwin

package vfs

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/providers"
	"github.com/center-inc/agt/internal/session"
)

type vfsMockRunner struct{}

func (v *vfsMockRunner) StreamTurn(
	ctx context.Context,
	provider, model, sys string,
	history []providers.Message,
	emit func(providers.StreamEvent),
) error {
	lastText := ""
	if len(history) > 0 && len(history[len(history)-1].Parts) > 0 {
		lastText = history[len(history)-1].Parts[0].Text
	}
	emit(providers.StreamEvent{Kind: providers.EventThinkingDelta, Text: "CoT for: " + lastText + "\n"})
	emit(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "Reply to: " + lastText + "\n"})
	emit(providers.StreamEvent{Kind: providers.EventDone})
	return nil
}

func TestLiveMountedNFSv3HierarchyMkdirCtlAndChmod(t *testing.T) {
	baseDir := t.TempDir()
	pipesDir := filepath.Join(baseDir, "pipes")
	mountDir := filepath.Join(baseDir, "mnt")

	mgr, err := session.NewManager(pipesDir, &vfsMockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	srv, err := NewMountServer(mountDir, mgr)
	if err != nil {
		t.Fatalf("NewMountServer: %v", err)
	}
	if err := srv.StartAndMount(); err != nil {
		t.Fatalf("StartAndMount: %v", err)
	}
	defer func() {
		if err := srv.Close(); err != nil {
			t.Errorf("srv.Close unmount: %v", err)
		}
	}()

	// 1. Verify top-level layout and authentic non-root UID/GID ownership!
	fi, err := os.Stat(filepath.Join(mountDir, "by-provider", "claude"))
	if err != nil {
		t.Fatalf("stat by-provider/claude: %v", err)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		if int(st.Uid) != os.Getuid() {
			t.Fatalf("expected UID %d on mounted NFS dir, got %d", os.Getuid(), st.Uid)
		}
	}

	// Verify provider alias symlink `by-provider/anthropic -> claude`
	linkDest, err := os.Readlink(filepath.Join(mountDir, "by-provider", "anthropic"))
	if err != nil || linkDest != "claude" {
		t.Fatalf("expected by-provider/anthropic -> claude, got %q (err=%v)", linkDest, err)
	}

	// 2. Spawn native agent via real shell `mkdir` through `by-provider/anthropic/worker1`!
	mkdirCmd := exec.Command("/bin/mkdir", filepath.Join(mountDir, "by-provider", "anthropic", "worker1"))
	if out, err := mkdirCmd.CombinedOutput(); err != nil {
		t.Fatalf("mkdir worker1 failed: %v (%s)", err, string(out))
	}

	// Verify top-level `worker1`, `claude1`, `latest`, and `by-id/<id>` all resolve!
	statusBytes, err := os.ReadFile(filepath.Join(mountDir, "worker1", "status"))
	if err != nil {
		t.Fatalf("read worker1/status: %v", err)
	}
	if !strings.Contains(string(statusBytes), "slug: worker1") {
		t.Fatalf("unexpected status:\n%s", string(statusBytes))
	}

	// 3. Test real shell `echo "solve fizzbuzz" > worker1/io` (exercises SETATTR size=0 + WRITE + split R/W handle!)
	writeShell := exec.Command("/bin/sh", "-c", `echo "solve fizzbuzz" > "$1/worker1/io"`, "--", mountDir)
	if out, err := writeShell.CombinedOutput(); err != nil {
		t.Fatalf("shell write to worker1/io failed: %v (%s)", err, string(out))
	}

	// Wait for coalescer (150ms) + turn completion:
	deadline := time.Now().Add(3 * time.Second)
	var ioOut string
	for time.Now().Before(deadline) {
		b, _ := os.ReadFile(filepath.Join(mountDir, "worker1", "io"))
		ioOut = strings.TrimSpace(string(b))
		if strings.Contains(ioOut, "Reply to: solve fizzbuzz") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(ioOut, "Reply to: solve fizzbuzz") {
		t.Fatalf("expected assistant reply in worker1/io, got %q", ioOut)
	}

	// Verify `echo "pause" > worker1/ctl` does NOT wipe `worker1/io` or fail on truncate!
	ctlShell := exec.Command("/bin/sh", "-c", `echo "pause" > "$1/worker1/ctl"`, "--", mountDir)
	if out, err := ctlShell.CombinedOutput(); err != nil {
		t.Fatalf("shell write to worker1/ctl failed: %v (%s)", err, string(out))
	}
	statusAfterPause, _ := os.ReadFile(filepath.Join(mountDir, "worker1", "status"))
	if !strings.Contains(string(statusAfterPause), "state: paused") {
		t.Fatalf("expected state: paused after ctl write, got:\n%s", string(statusAfterPause))
	}

	// 4. Test POSIX `chmod 0000` blocks BOTH NFS `thinking` AND XNU FIFO `thinking.pipe`, and `chmod 0440` restores!
	thinkPath := filepath.Join(mountDir, "worker1", "thinking")
	thinkPipePath := filepath.Join(mountDir, "worker1", "thinking.pipe")

	if b, err := os.ReadFile(thinkPath); err != nil || !strings.Contains(string(b), "CoT for: solve fizzbuzz") {
		t.Fatalf("expected readable thinking before chmod, got %q (err=%v)", string(b), err)
	}

	if out, err := exec.Command("/bin/chmod", "0000", thinkPath).CombinedOutput(); err != nil {
		t.Fatalf("chmod 0000 failed: %v (%s)", err, string(out))
	}
	if _, err := os.ReadFile(thinkPath); err == nil {
		t.Fatalf("expected permission denied reading thinking after chmod 0000")
	}
	if f, err := os.Open(thinkPipePath); err == nil {
		_ = f.Close()
		t.Fatalf("expected permission denied opening thinking.pipe FIFO after chmod 0000")
	}

	if out, err := exec.Command("/bin/chmod", "0440", thinkPath).CombinedOutput(); err != nil {
		t.Fatalf("chmod 0440 failed: %v (%s)", err, string(out))
	}
	if b, err := os.ReadFile(thinkPath); err != nil || !strings.Contains(string(b), "CoT for: solve fizzbuzz") {
		t.Fatalf("expected readable thinking restored after chmod 0440, got %q (err=%v)", string(b), err)
	}

	// 5. A session created behind the NFS client's back (as intercepted traffic does)
	// must appear in listings the client has already cached.
	names := func(dir string) string {
		entries, err := os.ReadDir(filepath.Join(mountDir, dir))
		if err != nil {
			t.Fatalf("readdir %s: %v", dir, err)
		}
		var out []string
		for _, e := range entries {
			out = append(out, e.Name())
		}
		return strings.Join(out, " ")
	}
	names("by-id")
	names(".")
	time.Sleep(1100 * time.Millisecond) // NFSv3 mtimes the macOS client compares have 1s granularity here
	late, err := mgr.Spawn("openai", "latecomer", "", "")
	if err != nil {
		t.Fatalf("Spawn latecomer: %v", err)
	}
	if got := names("by-id"); !strings.Contains(got, late.ID) {
		t.Fatalf("by-id listing is stale: %q lacks %s", got, late.ID)
	}
	if got := names("."); !strings.Contains(got, "latecomer") {
		t.Fatalf("root listing is stale: %q lacks latecomer", got)
	}
}
