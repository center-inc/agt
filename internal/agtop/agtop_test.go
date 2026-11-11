//go:build darwin

package agtop

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeMount builds a plain-directory stand-in for a mounted agt tree.
type fakeMount struct {
	t   *testing.T
	dir string
}

func newFakeMount(t *testing.T) *fakeMount {
	t.Helper()
	m := &fakeMount{t: t, dir: t.TempDir()}
	for _, d := range []string{"by-id", "by-provider/claude", "by-provider/openai", "by-provider/gemini"} {
		if err := os.MkdirAll(filepath.Join(m.dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	m.write("log", "")
	return m
}

func (m *fakeMount) write(rel, content string) {
	m.t.Helper()
	p := filepath.Join(m.dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		m.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		m.t.Fatal(err)
	}
}

func (m *fakeMount) appendTo(rel, content string) {
	m.t.Helper()
	f, err := os.OpenFile(filepath.Join(m.dir, rel), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		m.t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(content); err != nil {
		m.t.Fatal(err)
	}
}

const claudeStatus = `id: aaa111
provider: claude
slug: refactor-auth-aaa111
aliases: claude1
source: mitm
utility: false
state: streaming
paused: false
model: claude-opus-5-5
pid: 4821
process: claude
turns: 3
input_tokens: 1200
output_tokens: 34000
reasoning_tokens: 900
cache_read_tokens: 2500000
created_at: 2026-11-11T05:00:00Z
updated_at: 2026-11-11T05:24:59Z
`

func TestParseStatus(t *testing.T) {
	a := ParseStatus([]byte(claudeStatus))
	if a.ID != "aaa111" || a.Provider != "claude" || a.Label() != "claude1" || a.State != "streaming" ||
		a.PID != 4821 || a.Turns != 3 || a.In != 1200 || a.Out != 34000 || a.CacheRead != 2500000 || a.Utility {
		t.Fatalf("unexpected parse: %+v", a)
	}
	if a.Updated.IsZero() || a.Created.IsZero() {
		t.Fatalf("timestamps not parsed: %+v", a)
	}

	// A last_error value containing ": " must survive intact.
	e := ParseStatus([]byte("id: b\nstate: error\nlast_error: HTTP 404: { \"error\": 1 }\n"))
	if e.LastError != `HTTP 404: { "error": 1 }` {
		t.Fatalf("last_error = %q", e.LastError)
	}

	// Daemons without a `utility` field: an intercepted session with no alias is a helper.
	old := ParseStatus([]byte("id: c\nprovider: claude\nslug: quota-c\nsource: mitm\nstate: idle\n"))
	if !old.Utility || old.Label() != "claude/quota-c" {
		t.Fatalf("legacy utility inference failed: %+v", old)
	}
	spawned := ParseStatus([]byte("id: d\nprovider: openai\nslug: reviewer\nsource: spawned\nstate: idle\n"))
	if spawned.Utility {
		t.Fatalf("spawned session misread as utility")
	}
}

func TestParseLogLine(t *testing.T) {
	label, ll, ok := ParseLogLine(`21:38:36.751 [claude1:tool] Bash({"command": "ls [x]"})`)
	if !ok || label != "claude1" || ll.Channel != "tool" || ll.Clock != "21:38:36" || ll.Text != `Bash({"command": "ls [x]"})` {
		t.Fatalf("got %q %+v %v", label, ll, ok)
	}
	label, ll, ok = ParseLogLine("21:00:00.000 [claude/fix-auth] + session model=x")
	if !ok || label != "claude/fix-auth" || ll.Channel != "" {
		t.Fatalf("got %q %+v %v", label, ll, ok)
	}
	if _, _, ok := ParseLogLine("continuation of a multi-line message"); ok {
		t.Fatal("garbage line parsed")
	}
}

func TestSamplerRatesLogAndDiscovery(t *testing.T) {
	m := newFakeMount(t)
	m.write("by-id/aaa111/status", claudeStatus)
	m.write("by-id/aaa111/thinking", "")
	m.write("by-id/aaa111/io", "")
	m.write("by-id/bbb222/status", "id: bbb222\nprovider: gemini\nslug: hello-bbb222\naliases: agy1\nsource: mitm\nstate: idle\n")
	m.write("by-provider/gemini/hello-bbb222/status", "id: bbb222\nprovider: gemini\nslug: hello-bbb222\naliases: agy1\nsource: mitm\nstate: idle\n")
	m.write("by-provider/gemini/log", "")
	m.write("log", "21:00:00.000 [claude1:user] refactor auth\n21:00:01.000 [claude1:thinking] partial")

	s := NewSampler(m.dir)
	clock := time.Date(2026, 11, 11, 5, 25, 0, 0, time.UTC)
	s.now = func() time.Time { return clock }

	snap := s.Sample()
	if snap.Err != nil {
		t.Fatal(snap.Err)
	}
	if len(snap.Agents) != 2 || snap.Agents[0].Rate != 0 {
		t.Fatalf("first sample: %+v", snap.Agents)
	}
	if s.slugID["gemini/hello-bbb222"] != "bbb222" {
		t.Fatalf("session not discovered through by-provider: %v", s.slugID)
	}
	if got := snap.Lines["claude1"]; len(got) != 1 || got[0].Channel != "user" {
		t.Fatalf("partial trailing log line must be held back, got %+v", got)
	}

	// bbb222 goes away entirely.
	for _, d := range []string{"by-id/bbb222", "by-provider/gemini/hello-bbb222"} {
		if err := os.RemoveAll(filepath.Join(m.dir, d)); err != nil {
			t.Fatal(err)
		}
	}

	// 800 bytes of new output over 2 seconds = 100 tok/s.
	m.appendTo("by-id/aaa111/thinking", strings.Repeat("x", 600))
	m.appendTo("by-id/aaa111/io", strings.Repeat("y", 200))
	m.appendTo("log", " thought\n21:00:02.000 [claude1:tool] Bash(ls)\n")
	clock = clock.Add(2 * time.Second)

	snap = s.Sample()
	if len(snap.Agents) != 1 {
		t.Fatalf("a session whose status vanished must be dropped: %+v", snap.Agents)
	}
	a := snap.Agents[0]
	if a.Rate != 100 {
		t.Fatalf("rate = %v, want 100", a.Rate)
	}
	if len(a.Hist) != 2 || a.Hist[1] != 100 {
		t.Fatalf("hist = %v", a.Hist)
	}
	got := snap.Lines["claude1"]
	if len(got) != 3 || got[1].Text != "partial thought" || got[2].Channel != "tool" {
		t.Fatalf("log lines = %+v", got)
	}

	// The daemon restarts and the log starts over.
	m.write("log", "22:00:00.000 [claude1:user] hi\n")
	clock = clock.Add(time.Second)
	snap = s.Sample()
	if got := snap.Lines["claude1"]; len(got) != 1 || got[0].Text != "hi" {
		t.Fatalf("after log reset: %+v", got)
	}
}

func TestSamplerUnmounted(t *testing.T) {
	snap := NewSampler(filepath.Join(t.TempDir(), "nope")).Sample()
	if snap.Err == nil || !strings.Contains(snap.Err.Error(), "not mounted") {
		t.Fatalf("err = %v", snap.Err)
	}
	lines := Render(snap, View{}, 80, 10)
	if len(lines) != 10 || !strings.Contains(strings.Join(lines, "\n"), "not mounted") {
		t.Fatalf("unmounted frame:\n%s", strings.Join(lines, "\n"))
	}
}

func TestWriteCtl(t *testing.T) {
	m := newFakeMount(t)
	m.write("by-id/aaa111/ctl", "state idle\n")
	if err := WriteCtl(m.dir, "aaa111", "pause"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(m.dir, "by-id/aaa111/ctl"))
	if string(b) != "pause\n" {
		t.Fatalf("ctl = %q", b)
	}
	if err := WriteCtl(m.dir, "missing", "pause"); err == nil {
		t.Fatal("expected an error for a missing session")
	}
}

func testSnapshot() Snapshot {
	now := time.Date(2026, 11, 11, 5, 25, 0, 0, time.UTC)
	return Snapshot{
		At:    now,
		Mount: "/m",
		Agents: []Agent{
			{ID: "a", Provider: "claude", Aliases: []string{"claude1"}, State: "idle", Model: "claude-opus-5-5", In: 10, Out: 20, Updated: now.Add(-time.Minute)},
			{ID: "b", Provider: "openai", Aliases: []string{"codex1"}, State: "streaming", Model: "gpt", In: 5000, Out: 9000, Rate: 42, Hist: []float64{0, 21, 42}, Updated: now.Add(-time.Hour)},
			{ID: "c", Provider: "claude", Slug: "quota-c", State: "idle", Utility: true, Updated: now},
			{ID: "d", Provider: "gemini", Aliases: []string{"agy1"}, State: "error", LastError: "HTTP 404: nope", Updated: now.Add(-2 * time.Minute)},
		},
		Lines: map[string][]LogLine{"codex1": {{Clock: "05:24:59", Channel: "tool", Text: "Bash(ls)\x1b[2J"}}},
	}
}

func labels(agents []Agent) string {
	var out []string
	for _, a := range agents {
		out = append(out, a.Label())
	}
	return strings.Join(out, ",")
}

func TestVisibleOrdering(t *testing.T) {
	snap := testSnapshot()
	if got := labels(Visible(snap, View{})); got != "codex1,claude1,agy1" {
		t.Fatalf("activity order = %s", got)
	}
	if got := labels(Visible(snap, View{Sort: SortTokens})); got != "codex1,claude1,agy1" {
		t.Fatalf("token order = %s", got)
	}
	if got := labels(Visible(snap, View{Sort: SortName, ShowUtility: true})); got != "agy1,claude/quota-c,claude1,codex1" {
		t.Fatalf("name order = %s", got)
	}
}

func TestRenderFrame(t *testing.T) {
	snap := testSnapshot()
	for _, size := range [][2]int{{160, 40}, {100, 24}, {60, 12}, {44, 4}} {
		w, h := size[0], size[1]
		lines := Render(snap, View{SelID: "d"}, w, h)
		if len(lines) != h {
			t.Fatalf("%dx%d: got %d lines", w, h, len(lines))
		}
		for i, l := range lines {
			if n := len([]rune(l)); n > w {
				t.Fatalf("%dx%d: line %d is %d cells wide: %q", w, h, i, n, l)
			}
			if strings.ContainsRune(l, '\x1b') {
				t.Fatalf("%dx%d: escape sequence leaked into an uncolored frame: %q", w, h, l)
			}
		}
	}

	frame := strings.Join(Render(snap, View{SelID: "d"}, 160, 40), "\n")
	for _, want := range []string{"3 agents", "1 streaming", "1 error", "> agy1", "HTTP 404: nope", "tool Bash(ls)", "/m/by-id/d", "▄█"} {
		if !strings.Contains(frame, want) {
			t.Errorf("frame missing %q:\n%s", want, frame)
		}
	}
	if strings.Contains(frame, "quota-c") {
		t.Errorf("utility session shown by default:\n%s", frame)
	}

	colored := strings.Join(Render(snap, View{Color: true}, 160, 40), "\n")
	if !strings.Contains(colored, "\033[32m") || strings.Contains(colored, "\x1b[2J") {
		t.Errorf("color frame wrong or agent escape sequence leaked")
	}
}

// treeSnapshot: lead (idle) has two subagents, one of which is streaming and has its
// own subagent; solo is a more recently updated top-level agent; orphan's parent is gone.
func treeSnapshot() Snapshot {
	now := time.Date(2026, 11, 11, 5, 25, 0, 0, time.UTC)
	at := func(sec int) time.Time { return now.Add(-time.Duration(sec) * time.Second) }
	return Snapshot{
		At:    now,
		Mount: "/m",
		Agents: []Agent{
			{ID: "lead", Provider: "claude", Aliases: []string{"claude1"}, State: "idle", In: 100, Out: 100, Updated: at(300)},
			{ID: "s1", Provider: "claude", Aliases: []string{"claude2"}, Parent: "lead", State: "idle", In: 10, Out: 10, Updated: at(200)},
			{ID: "s2", Provider: "claude", Aliases: []string{"claude3"}, Parent: "lead", State: "streaming", In: 20, Out: 20, Updated: at(100)},
			{ID: "g1", Provider: "claude", Aliases: []string{"claude4"}, Parent: "s2", State: "idle", In: 5, Out: 5, Updated: at(150)},
			{ID: "solo", Provider: "openai", Aliases: []string{"codex1"}, State: "idle", In: 1, Out: 1, Updated: at(10)},
			{ID: "orphan", Provider: "gemini", Aliases: []string{"agy1"}, Parent: "vanished", State: "idle", Updated: at(400)},
			{ID: "util", Provider: "claude", Slug: "title-x", Parent: "lead", Utility: true, State: "idle", Updated: at(1)},
		},
	}
}

func names(agents []Agent) string {
	var out []string
	for _, a := range agents {
		out = append(out, a.Name())
	}
	return strings.Join(out, "\n")
}

func TestVisibleHierarchy(t *testing.T) {
	snap := treeSnapshot()

	// The lead outranks the fresher solo agent because a subagent of it is streaming;
	// within the family the streaming branch comes first.
	want := "claude1\n├─ claude3\n│  └─ claude4\n└─ claude2\ncodex1\nagy1"
	got := Visible(snap, View{})
	if names(got) != want {
		t.Fatalf("tree:\n%s\nwant:\n%s", names(got), want)
	}
	if got[0].Children != 2 || got[0].Depth != 0 || got[2].Depth != 2 || got[5].Depth != 0 {
		t.Fatalf("depth/children wrong: %+v", got)
	}

	// Utility helpers nest under their parent when shown.
	if n := names(Visible(snap, View{ShowUtility: true, Sort: SortName})); !strings.Contains(n, "claude1\n├─ claude/title-x\n├─ claude2\n└─ claude3\n   └─ claude4") {
		t.Fatalf("utility nesting:\n%s", n)
	}

	// Token sort ranks a parent by its subtree total.
	if n := names(Visible(snap, View{Sort: SortTokens})); !strings.HasPrefix(n, "claude1\n├─ claude3\n│  └─ claude4\n└─ claude2\ncodex1") {
		t.Fatalf("token tree:\n%s", n)
	}

	// Flat mode: no nesting, plain activity order.
	flat := Visible(snap, View{Flat: true})
	if labels(flat) != "claude3,codex1,claude4,claude2,claude1,agy1" {
		t.Fatalf("flat order = %s", labels(flat))
	}
	for _, a := range flat {
		if a.Branch != "" || a.Depth != 0 {
			t.Fatalf("flat view has branch: %+v", a)
		}
	}

	// A parent cycle must neither hang nor drop agents.
	loop := Snapshot{Agents: []Agent{{ID: "x", Parent: "y"}, {ID: "y", Parent: "x"}, {ID: "z", Parent: "z"}}}
	if got := Visible(loop, View{}); len(got) != 3 {
		t.Fatalf("cycle: got %d agents", len(got))
	}
}

func TestRenderHierarchy(t *testing.T) {
	snap := treeSnapshot()
	for _, w := range []int{160, 80, 44} {
		for i, l := range Render(snap, View{SelID: "lead"}, w, 30) {
			if n := len([]rune(l)); n > w {
				t.Fatalf("width %d: line %d is %d cells: %q", w, i, n, l)
			}
		}
	}
	frame := strings.Join(Render(snap, View{SelID: "lead"}, 160, 30), "\n")
	for _, want := range []string{"6 agents (3 sub)", "> claude1", "  │  └─ claude4", "subagents 3 (tree in 135 out 135)", "t tree:on"} {
		if !strings.Contains(frame, want) {
			t.Errorf("frame missing %q:\n%s", want, frame)
		}
	}
	child := strings.Join(Render(snap, View{SelID: "g1"}, 160, 30), "\n")
	if !strings.Contains(child, "parent claude3") {
		t.Errorf("child detail lacks parent:\n%s", child)
	}
	if a := ParseStatus([]byte("id: s1\nparent: lead\nsource: mitm\naliases: claude2\n")); a.Parent != "lead" {
		t.Errorf("parent not parsed: %+v", a)
	}
}

func TestDetailPaneWrapsProse(t *testing.T) {
	reply := "Hello! Everything is working properly. How can I assist you with your project or task today? " +
		"I can read files, run commands, and explain code whenever you are ready to begin."
	now := time.Date(2026, 11, 11, 5, 25, 0, 0, time.UTC)
	snap := Snapshot{
		At: now, Mount: "/m",
		Agents: []Agent{{ID: "a", Provider: "gemini", Aliases: []string{"agy1"}, State: "idle", Updated: now}},
		Lines: map[string][]LogLine{"agy1": {
			{Clock: "05:24:58", Channel: "user", Text: "test"},
			{Clock: "05:24:59", Channel: "tool", Text: "Bash(" + strings.Repeat("x", 300) + ")"},
			{Clock: "05:25:00", Channel: "io", Text: reply},
		}},
	}
	const w = 70
	lines := Render(snap, View{}, w, 30)
	var prose []string
	for _, l := range lines {
		if n := len([]rune(l)); n > w {
			t.Fatalf("line is %d cells: %q", n, l)
		}
		if strings.HasPrefix(l, "05:25:00 io") || (len(prose) > 0 && strings.HasPrefix(l, strings.Repeat(" ", 21)) && strings.TrimSpace(l) != "") {
			prose = append(prose, strings.TrimSpace(strings.TrimPrefix(l, "05:25:00 io")))
		}
	}
	if got := strings.Join(prose, " "); got != reply {
		t.Fatalf("wrapped reply does not reassemble:\n got %q\nwant %q", got, reply)
	}
	if len(prose) < 3 {
		t.Fatalf("reply was not wrapped: %q", prose)
	}
	toolRows := 0
	for _, l := range lines {
		if strings.Contains(l, "xxxx") {
			toolRows++
			if !strings.HasSuffix(strings.TrimRight(l, " "), "…") {
				t.Fatalf("tool call row not truncated: %q", l)
			}
		}
	}
	if toolRows != 1 {
		t.Fatalf("tool call spans %d rows, want 1:\n%s", toolRows, strings.Join(lines, "\n"))
	}
}

func TestSplitKeys(t *testing.T) {
	got := strings.Join(splitKeys([]byte("jj\x1b[As\x1bOBq\x1b")), "|")
	if want := "j|j|\x1b[A|s|\x1bOB|q|\x1b"; got != want {
		t.Fatalf("splitKeys = %q, want %q", got, want)
	}
}

func TestHumanAndSparkline(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1500: "1.5k", 161000: "161k", 1323715: "1.32M"} {
		if got := Human(n); got != want {
			t.Errorf("Human(%d) = %q, want %q", n, got, want)
		}
	}
	if got := Sparkline([]float64{0, 50, 100}, 5); got != "   ▄█" {
		t.Errorf("Sparkline = %q", got)
	}
	if got := Sparkline(nil, 3); got != "   " {
		t.Errorf("empty Sparkline = %q", got)
	}
}
