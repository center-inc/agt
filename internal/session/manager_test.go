package session

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/providers"
)

type mockRunner struct {
	calls atomic.Int64
	fn    func(ctx context.Context, provider, model, sys string, history []providers.Message, emit func(providers.StreamEvent)) error
}

func (m *mockRunner) StreamTurn(
	ctx context.Context,
	provider, model, sys string,
	history []providers.Message,
	emit func(providers.StreamEvent),
) error {
	m.calls.Add(1)
	if m.fn != nil {
		return m.fn(ctx, provider, model, sys, history, emit)
	}
	emit(providers.StreamEvent{Kind: providers.EventThinkingDelta, Text: "step 1\n"})
	emit(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "done\n"})
	emit(providers.StreamEvent{Kind: providers.EventDone})
	return nil
}

func TestStitchingUtilityIsolationAndChatXML(t *testing.T) {
	mgr, err := NewManager(t.TempDir(), &mockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	// Turn 1 of Claude Code with <system-reminder>
	req1 := &providers.ParsedRequest{
		Provider:     providers.ProviderClaude,
		EndpointKind: "anthropic_messages",
		Model:        "claude-sonnet-4-20250514",
		SystemPrompt: "You are Claude Code.",
		SessionHint:  "sess-uuid-1234",
		Messages: []providers.Message{
			{
				Role: "user",
				Parts: []providers.Part{
					{Kind: providers.PartText, Text: "<system-reminder>gitBranch=main</system-reminder>\nRefactor auth middleware!"},
				},
			},
		},
	}
	s1, err := mgr.ResolveOrCreateForMITM(req1, 4242, "claude")
	if err != nil {
		t.Fatalf("ResolveOrCreateForMITM turn1: %v", err)
	}
	if got := mgr.GetByTopAlias("claude1"); got != s1 {
		t.Fatalf("expected claude1 -> s1, got %v", got)
	}
	if !strings.HasPrefix(s1.Slug(), "refactor-auth-middleware-") {
		t.Fatalf("unexpected slug %q", s1.Slug())
	}

	s1.BeginTurn(func() {})
	s1.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventThinkingDelta, Text: "Inspecting auth.go & <tokens>..."})
	s1.HandleStreamEvent(providers.StreamEvent{
		Kind:      providers.EventToolCall,
		ToolID:    "toolu_1",
		ToolName:  "Bash",
		ToolInput: `{"command":"git diff --color"}`,
	})
	s1.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "Running diff."})
	s1.FinishTurn(nil)

	// Claude Code fires a 1-turn Haiku utility request sharing SessionHint!
	utilReq := &providers.ParsedRequest{
		Provider:      providers.ProviderClaude,
		EndpointKind:  "anthropic_messages",
		Model:         "claude-3-5-haiku-latest",
		SessionHint:   "sess-uuid-1234",
		MaxTokens:     128,
		IsUtilityHint: true,
		Messages: []providers.Message{
			{Role: "user", Parts: []providers.Part{{Kind: providers.PartText, Text: "Generate 3 word title"}}},
		},
	}
	sUtil, err := mgr.ResolveOrCreateForMITM(utilReq, 4242, "claude")
	if err != nil {
		t.Fatalf("ResolveOrCreateForMITM util: %v", err)
	}
	if sUtil.ID == s1.ID || !sUtil.IsUtility {
		t.Fatalf("expected utility request isolated from claude1; got id=%s isUtility=%v", sUtil.ID, sUtil.IsUtility)
	}
	if mgr.Latest() != s1 {
		t.Fatalf("utility request must not steal latest symlink")
	}

	// Turn 2 of primary session with ANSI color escape in tool_result and mutated <system-reminder>
	req2 := &providers.ParsedRequest{
		Provider:     providers.ProviderClaude,
		EndpointKind: "anthropic_messages",
		Model:        "claude-sonnet-4-20250514",
		SessionHint:  "sess-uuid-1234",
		Messages: []providers.Message{
			{
				Role: "user",
				Parts: []providers.Part{
					{Kind: providers.PartText, Text: "<system-reminder>time=later</system-reminder>\nRefactor auth middleware!"},
				},
			},
			{
				Role: "assistant",
				Parts: []providers.Part{
					{Kind: providers.PartToolCall, ToolID: "toolu_1", ToolName: "Bash", ToolInput: `{"command":"git diff --color"}`},
					{Kind: providers.PartText, Text: "Running diff."},
				},
			},
			{
				Role: "user",
				Parts: []providers.Part{
					{Kind: providers.PartToolResult, ToolID: "toolu_1", ToolOutput: "\x1b[32m+func VerifyJWT()\x1b[0m\n"},
				},
			},
		},
	}
	s2, err := mgr.ResolveOrCreateForMITM(req2, 4242, "claude")
	if err != nil {
		t.Fatalf("ResolveOrCreateForMITM turn2: %v", err)
	}
	if s2.ID != s1.ID {
		t.Fatalf("expected turn 2 to stitch to %s, got %s", s1.ID, s2.ID)
	}

	// Verify context.xml is strictly valid XML even with ANSI escapes & angle brackets!
	xmlBytes := s1.ReadSnapshot(SlotContextXML)
	var parsed any
	if err := xml.Unmarshal(xmlBytes, &parsed); err != nil {
		t.Fatalf("context.xml failed xml.Unmarshal: %v\nXML:\n%s", err, string(xmlBytes))
	}
}

func TestXNUFIFOStreamingZeroTokenPulseAndInPipe(t *testing.T) {
	runner := &mockRunner{}
	mgr, err := NewManager(t.TempDir(), runner)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	worker, err := mgr.Spawn("claude", "worker1", "", "Be concise.")
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}

	// 1. Test blocking read on thinking.pipe + clean EOF when writing to in.pipe!
	readCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		f, err := os.Open(worker.ThinkingPipePath())
		if err != nil {
			errCh <- err
			return
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil {
			errCh <- err
			return
		}
		readCh <- string(b)
	}()

	// Give reader goroutine a moment to park in XNU open(O_RDONLY)
	time.Sleep(40 * time.Millisecond)

	if err := os.WriteFile(worker.InPipePath(), []byte("hello from in.pipe\n"), 0o600); err != nil {
		t.Fatalf("write in.pipe: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf("thinking.pipe read error: %v", err)
	case got := <-readCh:
		if strings.TrimSpace(got) != "step 1" {
			t.Fatalf("expected 'step 1', got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for thinking.pipe EOF")
	}

	// 2. Test 0-thinking turn still wakes and delivers clean EOF to waiting reader!
	zeroDone := make(chan string, 1)
	go func() {
		f, err := os.Open(worker.ThinkingPipePath())
		if err != nil {
			errCh <- err
			return
		}
		defer f.Close()
		b, _ := io.ReadAll(f)
		zeroDone <- string(b)
	}()
	time.Sleep(40 * time.Millisecond)

	worker.BeginTurn(func() {})
	worker.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "no CoT this turn"})
	worker.FinishTurn(nil)

	select {
	case got := <-zeroDone:
		if got != "" {
			t.Fatalf("expected empty CoT with clean EOF, got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for 0-token thinking.pipe pulse EOF")
	}

	// 3. Test ctl pause / resume gate!
	if err := worker.ExecCtl("pause\nmodel claude-opus-4-1\n"); err != nil {
		t.Fatalf("ExecCtl: %v", err)
	}
	if mOver := worker.RequestPatch().Model; mOver != "claude-opus-4-1" {
		t.Fatalf("expected model override claude-opus-4-1, got %q", mOver)
	}

	unblocked := make(chan struct{})
	go func() {
		_ = worker.WaitIfPaused(context.Background())
		close(unblocked)
	}()
	select {
	case <-unblocked:
		t.Fatalf("WaitIfPaused should block while paused")
	case <-time.After(80 * time.Millisecond):
	}
	if err := worker.ExecCtl("resume"); err != nil {
		t.Fatalf("ExecCtl resume: %v", err)
	}
	select {
	case <-unblocked:
	case <-time.After(1 * time.Second):
		t.Fatalf("WaitIfPaused did not unblock on resume")
	}
}

func userReq(hint, text string) *providers.ParsedRequest {
	return &providers.ParsedRequest{
		Provider:     providers.ProviderClaude,
		EndpointKind: "anthropic_messages",
		Model:        "claude-opus-5-5",
		SessionHint:  hint,
		Messages: []providers.Message{
			{Role: "user", Parts: []providers.Part{{Kind: providers.PartText, Text: text}}},
		},
	}
}

func TestSubagentParentAttribution(t *testing.T) {
	mgr, err := NewManager(t.TempDir(), &mockRunner{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	// Process tree: 100 (lead agent) -> 150 (shell) -> 200 (agent launched from a tool).
	mgr.SetProcessAncestry(func(pid int) []int {
		switch pid {
		case 200:
			return []int{150, 100}
		case 300:
			return []int{150, 100}
		}
		return nil
	})

	lead, err := mgr.ResolveOrCreateForMITM(userReq("sess-A", "Audit the auth package and fix what you find."), 100, "claude")
	if err != nil {
		t.Fatal(err)
	}
	if lead.ParentID != "" {
		t.Fatalf("top-level agent got parent %q", lead.ParentID)
	}

	// An unrelated agent in the same process, started while the lead is idle, is a sibling.
	sibling, _ := mgr.ResolveOrCreateForMITM(userReq("sess-B", "Write release notes for v2."), 100, "claude")
	if sibling.ID == lead.ID || sibling.ParentID != "" {
		t.Fatalf("same-process session must not be nested: parent=%q", sibling.ParentID)
	}

	// 1. The lead delegates the same prompt to two subagents (Claude Code's Agent tool).
	const prompt = "Review internal/auth for token\n  validation bugs and report findings."
	const promptB = "Review internal/session for race conditions and report findings."
	lead.BeginTurn(func() {})
	lead.HandleStreamEvent(providers.StreamEvent{
		Kind: providers.EventToolCall, ToolID: "toolu_a", ToolName: "Agent",
		ToolInput: `{"description":"auth review","prompt":"Review internal/auth for token\n  validation bugs and report findings."}`,
	})
	lead.HandleStreamEvent(providers.StreamEvent{
		Kind: providers.EventToolCall, ToolID: "toolu_b", ToolName: "Agent",
		ToolInput: `{"description":"session review","prompt":"` + promptB + `"}`,
	})
	lead.HandleStreamEvent(providers.StreamEvent{
		Kind: providers.EventToolCall, ToolID: "toolu_c", ToolName: "Bash", ToolInput: `{"command":"go test ./..."}`,
	})
	lead.FinishTurn(nil)

	// Process ancestry: the lead is waiting on its Bash tool, which launched a new
	// agent process. No prompt links them; the process tree does.
	shellChild, _ := mgr.ResolveOrCreateForMITM(userReq("", "Summarize the failing tests."), 200, "codex")
	if shellChild.ParentID != lead.ID {
		t.Fatalf("process-descendant parent = %q, want %s", shellChild.ParentID, lead.ID)
	}

	subA, _ := mgr.ResolveOrCreateForMITM(userReq("sess-A", "<system-reminder>ctx</system-reminder>\n"+prompt), 100, "claude")
	subB, _ := mgr.ResolveOrCreateForMITM(userReq("sess-A", promptB), 100, "claude")
	if subA.ID == subB.ID {
		t.Fatalf("distinct subagents merged into one session")
	}
	if subA.ParentID != lead.ID || subB.ParentID != lead.ID {
		t.Fatalf("subagents not attributed to lead %s: %q %q", lead.ID, subA.ParentID, subB.ParentID)
	}
	if !strings.Contains(string(subA.ReadSnapshot(SlotStatus)), "parent: "+lead.ID+"\n") {
		t.Fatalf("status lacks parent:\n%s", subA.ReadSnapshot(SlotStatus))
	}
	if strings.Contains(string(lead.ReadSnapshot(SlotStatus)), "parent:") {
		t.Fatalf("top-level status has a parent line")
	}
	if subA.Info().ParentID != lead.ID {
		t.Fatalf("SessionInfo.ParentID = %q", subA.Info().ParentID)
	}

	// 2. A subagent delegates in turn: grandchild nests under the subagent, not the lead.
	subA.BeginTurn(func() {})
	subA.HandleStreamEvent(providers.StreamEvent{
		Kind: providers.EventToolCall, ToolID: "toolu_d", ToolName: "Task",
		ToolInput: `{"prompt":"List every exported function in internal/auth/jwt.go."}`,
	})
	subA.FinishTurn(nil)
	grand, _ := mgr.ResolveOrCreateForMITM(userReq("sess-A", "List every exported function in internal/auth/jwt.go."), 100, "claude")
	if grand.ParentID != subA.ID {
		t.Fatalf("grandchild parent = %q, want %s", grand.ParentID, subA.ID)
	}

	// 3. A utility helper sharing the harness session id nests under that session's primary.
	util := userReq("sess-A", "Generate 3 word title")
	util.IsUtilityHint = true
	helper, _ := mgr.ResolveOrCreateForMITM(util, 100, "claude")
	if !helper.IsUtility || helper.ParentID != lead.ID {
		t.Fatalf("utility helper parent = %q (utility=%v), want %s", helper.ParentID, helper.IsUtility, lead.ID)
	}

	// Once every agent in the ancestor process is idle, a descendant process is not
	// attributed (e.g. the user typing in an IDE terminal after its agent finished).
	// The lead's turn 2 arrives with tool results, then ends with plain text.
	req2 := userReq("sess-A", "Audit the auth package and fix what you find.")
	req2.Messages = append(req2.Messages,
		providers.Message{Role: "assistant", Parts: []providers.Part{{Kind: providers.PartToolCall, ToolID: "toolu_c", ToolName: "Bash", ToolInput: `{"command":"go test ./..."}`}}},
		providers.Message{Role: "user", Parts: []providers.Part{{Kind: providers.PartToolResult, ToolID: "toolu_c", ToolOutput: "ok"}}},
	)
	if again, _ := mgr.ResolveOrCreateForMITM(req2, 100, "claude"); again.ID != lead.ID {
		t.Fatalf("turn 2 did not stitch to the lead")
	}
	lead.BeginTurn(func() {})
	lead.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "All done."})
	lead.FinishTurn(nil)
	// subA was interrupted an hour ago with its Task call unanswered: also not a parent.
	subA.mu.Lock()
	subA.updatedAt = time.Now().Add(-time.Hour)
	subA.mu.Unlock()
	later, _ := mgr.ResolveOrCreateForMITM(userReq("", "Explain this repository to me."), 300, "claude")
	if later.ParentID != "" {
		t.Fatalf("idle ancestor process must not adopt a new session, got parent %q", later.ParentID)
	}
}

func geminiReq(model string, utility bool, msgs ...providers.Message) *providers.ParsedRequest {
	return &providers.ParsedRequest{
		Provider: providers.ProviderGemini, EndpointKind: "gemini", Model: model,
		IsUtilityHint: utility, Messages: msgs,
	}
}

func textMsg(role, text string) providers.Message {
	return providers.Message{Role: role, Parts: []providers.Part{{Kind: providers.PartText, Text: text}}}
}

func runTurn(s *Session, reply string) {
	s.BeginTurn(func() {})
	s.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: reply})
	s.FinishTurn(nil)
}

// A harness that fires a title helper and the real turn at the same instant, with the
// same opening message, must get two sessions with two intact replies.
func TestParallelRequestsWithSameOpeningMessageStaySeparate(t *testing.T) {
	const realReply = "Hello! Everything is working properly."

	t.Run("helper recognized as utility", func(t *testing.T) {
		mgr, err := NewManager(t.TempDir(), &mockRunner{})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		title, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.5-flash-lite", true, textMsg("user", "test")), 7, "agy")
		real, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false, textMsg("user", "test")), 7, "agy")
		if title.ID == real.ID || !title.IsUtility || real.IsUtility {
			t.Fatalf("helper and real turn not separated: %s %s", title.ID, real.ID)
		}
		// Interleaved streams.
		title.BeginTurn(func() {})
		real.BeginTurn(func() {})
		title.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "Test Conversation"})
		title.FinishTurn(nil)
		real.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: realReply})
		real.FinishTurn(nil)

		if got := strings.TrimSpace(string(real.ReadSnapshot(SlotIO))); got != realReply {
			t.Fatalf("real io = %q", got)
		}
		if mgr.GetByTopAlias("agy1") != real {
			t.Fatalf("the real conversation must own the agy1 alias")
		}
		log, _ := mgr.Firehose().ReadLog("")
		if !strings.Contains(string(log), "[agy1:io] "+realReply) || strings.Contains(string(log), "Test Conversation") {
			t.Fatalf("firehose log wrong:\n%s", log)
		}
		// Turn 2 stitches to the real conversation even though the helper saw "test" first.
		turn2, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false,
			textMsg("user", "test"), textMsg("assistant", realReply), textMsg("user", "thanks")), 7, "agy")
		if turn2.ID != real.ID {
			t.Fatalf("turn 2 went to %s, want the real conversation %s", turn2.ID, real.ID)
		}
		// A later helper with the same opening message is still isolated.
		again, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.5-flash-lite", true, textMsg("user", "test")), 7, "agy")
		if again.ID == real.ID {
			t.Fatalf("late helper merged into the conversation")
		}
	})

	t.Run("helper not recognized", func(t *testing.T) {
		mgr, err := NewManager(t.TempDir(), &mockRunner{})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		first, _ := mgr.ResolveOrCreateForMITM(geminiReq("some-helper-model", false, textMsg("user", "test")), 7, "agy")
		second, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false, textMsg("user", "test")), 7, "agy")
		if first.ID == second.ID {
			t.Fatalf("parallel duplicate requests share session %s", first.ID)
		}
		first.BeginTurn(func() {})
		second.BeginTurn(func() {})
		second.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: realReply})
		first.HandleStreamEvent(providers.StreamEvent{Kind: providers.EventTextDelta, Text: "Test Conversation"})
		first.FinishTurn(nil)
		second.FinishTurn(nil)
		if got := strings.TrimSpace(string(second.ReadSnapshot(SlotIO))); got != realReply {
			t.Fatalf("second io = %q", got)
		}
		if got := strings.TrimSpace(string(first.ReadSnapshot(SlotIO))); got != "Test Conversation" {
			t.Fatalf("first io = %q", got)
		}
		log, _ := mgr.Firehose().ReadLog("")
		if !strings.Contains(string(log), realReply) || !strings.Contains(string(log), "Test Conversation") {
			t.Fatalf("a reply is missing from the firehose log:\n%s", log)
		}

		// The follow-up carries the real reply, so it belongs to the second session...
		turn2, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false,
			textMsg("user", "test"), textMsg("assistant", realReply), textMsg("user", "thanks")), 7, "agy")
		if turn2.ID != second.ID {
			t.Fatalf("turn 2 went to %s, want %s (the session that gave that reply)", turn2.ID, second.ID)
		}
		runTurn(turn2, "You're welcome.")
		// ...and stays there.
		turn3, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false,
			textMsg("user", "test"), textMsg("assistant", realReply), textMsg("user", "thanks"),
			textMsg("assistant", "You're welcome."), textMsg("user", "bye")), 7, "agy")
		if turn3.ID != second.ID {
			t.Fatalf("turn 3 went to %s, want %s", turn3.ID, second.ID)
		}

		// The turn fails fast and the client retries immediately: a retry, not a fork.
		turn3.BeginTurn(func() {})
		turn3.FinishTurn(errors.New("HTTP 429"))
		retry, _ := mgr.ResolveOrCreateForMITM(geminiReq("gemini-3.6-flash", false,
			textMsg("user", "test"), textMsg("assistant", realReply), textMsg("user", "thanks"),
			textMsg("assistant", "You're welcome."), textMsg("user", "bye")), 7, "agy")
		if retry.ID != second.ID {
			t.Fatalf("retry forked into %s", retry.ID)
		}
	})
}

func TestContextXMLAttrsAreXMLEscapedNotGoQuoted(t *testing.T) {
	out := RenderContextXML("id", "claude", `m\x"<`, "slug", "idle", "", 0, []providers.Message{{
		Role:  "assistant",
		Parts: []providers.Part{{Kind: providers.PartToolCall, ToolID: "t1", ToolName: `C:\tool`, ToolInput: "{}"}},
	}})
	var doc struct {
		Model string `xml:"model,attr"`
		Msgs  []struct {
			Calls []struct {
				Name string `xml:"name,attr"`
			} `xml:"tool-call"`
		} `xml:"message"`
	}
	if err := xml.Unmarshal(out, &doc); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, out)
	}
	if doc.Model != `m\x"<` || doc.Msgs[0].Calls[0].Name != `C:\tool` {
		t.Fatalf("attrs did not round-trip: model=%q name=%q\n%s", doc.Model, doc.Msgs[0].Calls[0].Name, out)
	}
}

func TestReadSnapshotAtMatchesSnapshot(t *testing.T) {
	mgr, err := NewManager(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	sess, err := mgr.Spawn("claude", "reader", "", "")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		sess.AppendTrace("line with some payload")
	}
	full := sess.ReadSnapshot(SlotTrace)
	if got := sess.SnapshotSize(SlotTrace); got != int64(len(full)) {
		t.Fatalf("SnapshotSize = %d, want %d", got, len(full))
	}
	var rebuilt []byte
	buf := make([]byte, 37)
	for off := int64(0); ; {
		n, err := sess.ReadSnapshotAt(SlotTrace, buf, off)
		rebuilt = append(rebuilt, buf[:n]...)
		off += int64(n)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if string(rebuilt) != string(full) {
		t.Fatalf("chunked read differs from snapshot")
	}
	if got := sess.SnapshotSize(SlotStatus); got != int64(len(sess.ReadSnapshot(SlotStatus))) {
		t.Fatalf("SnapshotSize(status) mismatch")
	}
}
