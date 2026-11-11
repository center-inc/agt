package session

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/providers"
)

func TestFindResolvesIDAliasSlugAndPrefix(t *testing.T) {
	mgr, err := NewManager(t.TempDir(), &mockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	w, err := mgr.Spawn("claude", "worker", "", "")
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	for _, ref := range []string{w.ID, w.ID[:6], "worker", "claude1", "latest", "WORKER"} {
		got, err := mgr.Find(ref)
		if err != nil || got != w {
			t.Fatalf("Find(%q) = %v, %v; want worker", ref, got, err)
		}
	}
	if _, err := mgr.Find("nope"); err == nil {
		t.Fatalf("Find(nope) should fail")
	}

	// Same slug under two providers: the top-level alias (first spawned) wins,
	// matching what ~/.agt/fs/dup points at.
	g, err := mgr.Spawn("gemini", "dup", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Spawn("openai", "dup", "", ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := mgr.Find("dup"); got != g {
		t.Fatalf("Find(dup) = %v; want the gemini agent that owns the top-level name", got)
	}
	// Without a top-level alias, a slug shared across providers is ambiguous.
	mgr.mu.Lock()
	delete(mgr.byTopAlias, "dup")
	mgr.mu.Unlock()
	if _, err := mgr.Find("dup"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("Find(dup) err = %v; want ambiguous", err)
	}
}

func TestKillRemovesSessionEverywhere(t *testing.T) {
	pipes := t.TempDir()
	mgr, err := NewManager(pipes, &mockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	a, _ := mgr.Spawn("claude", "alpha", "", "")
	b, _ := mgr.Spawn("claude", "beta", "", "")
	pipeDir := filepath.Dir(b.thinkingPipe.Path())

	before := mgr.TreeChangedAt()
	time.Sleep(time.Millisecond)
	if _, err := mgr.Kill(b.ID); err != nil {
		t.Fatalf("Kill: %v", err)
	}

	if mgr.GetByID(b.ID) != nil || mgr.GetBySeq(b.Seq) != nil ||
		mgr.GetByProviderSlug("claude", "beta") != nil || mgr.GetByTopAlias("beta") != nil ||
		mgr.GetByTopAlias("claude2") != nil {
		t.Fatalf("killed session still indexed")
	}
	if got := mgr.Latest(); got != a {
		t.Fatalf("Latest = %v; want alpha after killing the newest", got)
	}
	if n := len(mgr.ListSessions()); n != 1 {
		t.Fatalf("ListSessions len = %d; want 1", n)
	}
	if !mgr.TreeChangedAt().After(before) {
		t.Fatalf("Kill should bump TreeChangedAt")
	}
	if _, err := os.Stat(pipeDir); !os.IsNotExist(err) {
		t.Fatalf("pipe dir %s should be removed, stat err = %v", pipeDir, err)
	}
	if _, err := mgr.Kill(b.ID); err == nil {
		t.Fatalf("second Kill should fail")
	}
}

func TestKillCancelsTurnAndReleasesParkedRequests(t *testing.T) {
	started := make(chan struct{})
	runner := &mockRunner{fn: func(ctx context.Context, _, _, _ string, _ []providers.Message, _ func(providers.StreamEvent)) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}
	mgr, err := NewManager(t.TempDir(), runner)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	// In-flight turn is cancelled.
	busy, _ := mgr.Spawn("claude", "busy", "", "")
	done := make(chan struct{})
	go func() { busy.SubmitPrompt("hello"); close(done) }()
	<-started
	if _, err := mgr.Kill(busy.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Kill did not cancel the in-flight turn")
	}

	// A request parked by `pause` is rejected rather than sent upstream.
	parked, _ := mgr.Spawn("claude", "parked", "", "")
	if err := parked.ExecCtl("pause"); err != nil {
		t.Fatal(err)
	}
	waitErr := make(chan error, 1)
	go func() { waitErr <- parked.WaitIfPaused(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	if _, err := mgr.Kill(parked.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waitErr:
		if !errors.Is(err, ErrKilled) {
			t.Fatalf("WaitIfPaused err = %v; want ErrKilled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("parked request not released by Kill")
	}
}

func TestReapIdleUtilityKeepsConversations(t *testing.T) {
	mgr, err := NewManager(t.TempDir(), &mockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	conv, _ := mgr.Spawn("claude", "conv", "", "")
	util, err := mgr.ResolveOrCreateForMITM(&providers.ParsedRequest{
		Provider:      providers.ProviderClaude,
		EndpointKind:  "anthropic_messages",
		Model:         "claude-haiku-5-5",
		MaxTokens:     64,
		IsUtilityHint: true,
		Messages:      []providers.Message{{Role: "user", Parts: []providers.Part{{Kind: providers.PartText, Text: "quota"}}}},
	}, 4242, "claude")
	if err != nil || !util.IsUtility {
		t.Fatalf("expected utility session, got %v (err %v)", util, err)
	}

	if n := mgr.ReapIdleUtility(time.Now(), 5*time.Minute); n != 0 {
		t.Fatalf("fresh utility session reaped (%d)", n)
	}
	if n := mgr.ReapIdleUtility(time.Now().Add(time.Hour), 5*time.Minute); n != 1 {
		t.Fatalf("ReapIdleUtility removed %d sessions, want 1", n)
	}
	if mgr.GetByID(util.ID) != nil {
		t.Fatalf("idle utility session still present")
	}
	if mgr.GetByID(conv.ID) == nil {
		t.Fatalf("conversation was reaped")
	}
}

func TestFirehoseLogKeepsEverythingOnDisk(t *testing.T) {
	dir := t.TempDir()
	fh, err := NewFirehose(dir)
	if err != nil {
		t.Fatalf("NewFirehose: %v", err)
	}
	// Past the old 32 MiB in-memory cap.
	line := strings.Repeat("x", 1<<20-1) + "\n"
	const n = 34
	for i := 0; i < n; i++ {
		fh.Publish(FirehoseEvent{Provider: providers.ProviderClaude, Label: "big", Channel: "io", Text: line})
	}
	size, _ := fh.StatLog("")
	if size < n<<20 {
		t.Fatalf("log size %d, want at least %d (log stopped growing)", size, n<<20)
	}
	if psize, _ := fh.StatLog("claude"); psize != size {
		t.Fatalf("provider log size %d, want %d", psize, size)
	}
	tail := make([]byte, 64)
	if _, err := fh.ReadLogAt("", tail, size-64); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadLogAt tail: %v", err)
	}
	if !strings.Contains(string(tail), "xxxx") || !strings.HasSuffix(string(tail), "\n") {
		t.Fatalf("unexpected tail %q", tail)
	}
	logPath := filepath.Join(dir, "_firehose", "all.log")
	if st, err := os.Stat(logPath); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("log file %s: %v mode=%v, want 0600", logPath, err, st.Mode().Perm())
	}
	fh.Close()
	if _, err := os.Stat(logPath); !os.IsNotExist(err) {
		t.Fatalf("log file should be removed on Close, stat err = %v", err)
	}
}
