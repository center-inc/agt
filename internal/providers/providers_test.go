package providers

import (
	"net/url"
	"strings"
	"testing"
)

func TestAnthropicSSEAndLosslessPatch(t *testing.T) {
	rawReq := []byte(`{"model":"claude-sonnet-4-5","max_tokens":4096,"stream":true,"metadata":{"user_id":"user_123_session_8f3a1c9e-4b20-4111-9999-abcdef012345"},"messages":[{"role":"user","content":[{"type":"text","text":"<system-reminder>ignore</system-reminder>refactor auth.go","cache_control":{"type":"ephemeral"}}]}]}`)
	parsed, err := ParseAnthropicRequest("/v1/messages", rawReq, "")
	if err != nil {
		t.Fatalf("ParseAnthropicRequest: %v", err)
	}
	if parsed.SessionHint != "8f3a1c9e-4b20-4111-9999-abcdef012345" {
		t.Fatalf("unexpected SessionHint: %q", parsed.SessionHint)
	}
	if got := StripSystemReminders(parsed.Messages[0].Parts[0].Text); got != "refactor auth.go" {
		t.Fatalf("StripSystemReminders got %q", got)
	}
	agyWrapped := "<USER_REQUEST>\nWhat is 37 * 43?\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\neffort\n</USER_SETTINGS_CHANGE>"
	if got := StripSystemReminders(agyWrapped); got != "What is 37 * 43?" {
		t.Fatalf("StripSystemReminders agyWrapped got %q", got)
	}

	vertexProbe, err := ParseAnthropicRequest("/v1/projects/p/locations/us/publishers/anthropic/models/claude-sonnet-5-5@default:rawPredict", []byte(`{"max_tokens":1024,"messages":[{"role":"user","content":"ping"}]}`), "")
	if err != nil {
		t.Fatalf("ParseAnthropicRequest vertexProbe: %v", err)
	}
	if vertexProbe.Model != "claude-sonnet-5-5" || !vertexProbe.IsUtilityHint {
		t.Fatalf("expected vertexProbe model=claude-sonnet-5-5 IsUtilityHint=true, got model=%q util=%v", vertexProbe.Model, vertexProbe.IsUtilityHint)
	}

	ccDelta, err := ParseAnthropicRequest("/v1/messages", []byte(`{"model":"claude-opus-5-5","stream":true,"system":"x-anthropic-billing-header: cc_version=2.1.322; cc_prev_req=req_011CgvG8hqeZ3VmpHKsJ5tsG; cc_turn_index=2;","messages":[{"role":"user","content":"What is 8*3?"}]}`), "")
	if err != nil {
		t.Fatalf("ParseAnthropicRequest ccDelta: %v", err)
	}
	if ccDelta.PreviousResponseID != "req_011CgvG8hqeZ3VmpHKsJ5tsG" || ccDelta.IsUtilityHint {
		t.Fatalf("expected PreviousResponseID=req_011CgvG8hqeZ3VmpHKsJ5tsG IsUtilityHint=false, got prev=%q util=%v", ccDelta.PreviousResponseID, ccDelta.IsUtilityHint)
	}

	// Without an opt-in, nothing about the request changes.
	adaptiveReq := []byte(`{"model":"claude-opus-5-5","thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`)
	if got := PatchRequestBody("anthropic_messages", "claude-opus-5-5", adaptiveReq, RequestPatch{}); string(got) != string(adaptiveReq) {
		t.Fatalf("zero patch changed the body: %s", got)
	}
	if got := PatchRequestBody("anthropic_messages", "", adaptiveReq, RequestPatch{Model: "claude-sonnet-5-5"}); strings.Contains(string(got), "summarized") {
		t.Fatalf("model override alone should not touch thinking display: %s", got)
	}

	reveal := RequestPatch{RevealThinking: true}
	patchedAdaptive := PatchRequestBody("anthropic_messages", "claude-opus-5-5", adaptiveReq, reveal)
	if !strings.Contains(string(patchedAdaptive), `"display":"summarized"`) {
		t.Fatalf("expected reveal-thinking to add display=summarized, got %s", string(patchedAdaptive))
	}

	// When the client omits `thinking` on an adaptive-capable model, reveal-thinking injects it,
	// unless incompatible options (forced tool_choice, custom temperature, tiny max_tokens) are set.
	omittedReq := []byte(`{"model":"claude-opus-5-5","max_tokens":16000,"messages":[{"role":"user","content":"hi"}]}`)
	patchedOmitted := PatchRequestBody("anthropic_messages", "claude-opus-5-5", omittedReq, reveal)
	if !strings.Contains(string(patchedOmitted), `"thinking":{"type":"adaptive","display":"summarized"}`) {
		t.Fatalf("expected reveal-thinking to inject adaptive summarized thinking, got %s", string(patchedOmitted))
	}
	forcedToolReq := []byte(`{"model":"claude-opus-5-5","max_tokens":16000,"tool_choice":{"type":"any"},"messages":[{"role":"user","content":"hi"}]}`)
	if got := PatchRequestBody("anthropic_messages", "claude-opus-5-5", forcedToolReq, reveal); strings.Contains(string(got), `"thinking"`) {
		t.Fatalf("should not inject thinking with forced tool_choice: %s", got)
	}
	tinyReq := []byte(`{"model":"claude-opus-5-5","max_tokens":128,"messages":[{"role":"user","content":"title"}]}`)
	if got := PatchRequestBody("anthropic_messages", "claude-opus-5-5", tinyReq, reveal); strings.Contains(string(got), `"thinking"`) {
		t.Fatalf("should not inject thinking for tiny max_tokens probe: %s", got)
	}
	disabledReq := []byte(`{"model":"claude-opus-5-5","thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`)
	if got := PatchRequestBody("anthropic_messages", "claude-opus-5-5", disabledReq, reveal); string(got) != string(disabledReq) {
		t.Fatalf("should not override explicit thinking.type=disabled: %s", got)
	}

	geminiReq := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`)
	if got := PatchRequestBody("gemini", "gemini-4-carbon", geminiReq, RequestPatch{}); string(got) != string(geminiReq) {
		t.Fatalf("zero patch changed the gemini body: %s", got)
	}
	patchedGemini := PatchRequestBody("gemini", "gemini-4-carbon", geminiReq, reveal)
	if !strings.Contains(string(patchedGemini), `"includeThoughts":true`) {
		t.Fatalf("expected reveal-thinking to add includeThoughts=true, got %s", string(patchedGemini))
	}

	responsesReq := []byte(`{"model":"gpt-5.6-sol","reasoning":{"effort":"high"},"input":"hi"}`)
	if got := PatchRequestBody("openai_responses", "", responsesReq, RequestPatch{}); string(got) != string(responsesReq) {
		t.Fatalf("zero patch changed the responses body: %s", got)
	}
	if got := PatchRequestBody("openai_responses", "", responsesReq, reveal); !strings.Contains(string(got), `"summary":"auto"`) {
		t.Fatalf("expected reveal-thinking to add reasoning.summary=auto, got %s", got)
	}

	patched := PatchRequestBody("anthropic_messages", "", rawReq, RequestPatch{Model: "claude-opus-4-1"})
	if !strings.Contains(string(patched), `"cache_control":{"type":"ephemeral"}`) {
		t.Fatalf("PatchRequestBody lost cache_control: %s", string(patched))
	}
	if !strings.Contains(string(patched), `"model":"claude-opus-4-1"`) {
		t.Fatalf("PatchRequestBody failed to override model: %s", string(patched))
	}

	sse := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_01","model":"claude-sonnet-4-5","usage":{"input_tokens":120,"output_tokens":1}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Let me inspect auth.go..."}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"read_file","input":{}}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"auth.go\"}"}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":1}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":2,"content_block":{"type":"text","text":""}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"Reading auth.go now."}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","usage":{"output_tokens":45}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")

	var think, text, tool string
	var usage Usage
	if err := ParseAnthropicStream(strings.NewReader(sse), func(ev StreamEvent) {
		switch ev.Kind {
		case EventThinkingDelta:
			think += ev.Text
		case EventTextDelta:
			text += ev.Text
		case EventToolCall:
			tool = ev.ToolName + ":" + ev.ToolInput
		case EventUsage:
			usage = ev.Usage
		}
	}); err != nil {
		t.Fatalf("ParseAnthropicStream: %v", err)
	}
	if think != "Let me inspect auth.go..." {
		t.Fatalf("think=%q", think)
	}
	if text != "Reading auth.go now." {
		t.Fatalf("text=%q", text)
	}
	if tool != `read_file:{"path":"auth.go"}` {
		t.Fatalf("tool=%q", tool)
	}
	if usage.InputTokens != 120 || usage.OutputTokens != 45 {
		t.Fatalf("usage=%+v", usage)
	}
}

func TestOpenAIResponsesAndGeminiRedaction(t *testing.T) {
	u, _ := url.Parse("https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse&key=AIzaSySuperSecret")
	redacted := RedactURL(u)
	if strings.Contains(redacted, "AIzaSySuperSecret") || !strings.Contains(redacted, "key=REDACTED") {
		t.Fatalf("RedactURL leaked secret: %s", redacted)
	}

	codexSSE := strings.Join([]string{
		`data: {"type":"response.created","response":{"id":"resp_99","model":"codex-mini"}}`,
		`data: {"type":"response.reasoning_summary_text.delta","delta":"Checking tests..."}`,
		`data: {"type":"response.output_text.delta","delta":"All 12 tests pass."}`,
		`data: {"type":"response.completed","response":{"id":"resp_99","usage":{"input_tokens":80,"output_tokens":30,"output_tokens_details":{"reasoning_tokens":18}}}}`,
		``,
	}, "\n")

	var think, out string
	var uMeta Usage
	if err := ParseOpenAIStream("openai_responses", strings.NewReader(codexSSE), func(ev StreamEvent) {
		switch ev.Kind {
		case EventThinkingDelta:
			think += ev.Text
		case EventTextDelta:
			out += ev.Text
		case EventUsage:
			uMeta = ev.Usage
		}
	}); err != nil {
		t.Fatalf("ParseOpenAIStream: %v", err)
	}
	if think != "Checking tests..." || out != "All 12 tests pass." || uMeta.ReasoningTokens != 18 {
		t.Fatalf("unexpected codex parse: think=%q out=%q usage=%+v", think, out, uMeta)
	}
}

func TestGeminiHelperRequestsAreUtility(t *testing.T) {
	body := []byte(`{"contents":[{"role":"user","parts":[{"text":"test"}]}]}`)
	lite, err := ParseGeminiRequest("/v1/publishers/google/models/gemini-3.5-flash-lite:streamGenerateContent", body, "")
	if err != nil || !lite.IsUtilityHint {
		t.Fatalf("flash-lite one-shot not flagged utility (err=%v)", err)
	}
	real, err := ParseGeminiRequest("/v1/publishers/google/models/gemini-3.6-flash:streamGenerateContent", body, "")
	if err != nil || real.IsUtilityHint {
		t.Fatalf("real agent turn flagged utility (err=%v)", err)
	}
	multi := []byte(`{"contents":[{"role":"user","parts":[{"text":"a"}]},{"role":"model","parts":[{"text":"b"}]},{"role":"user","parts":[{"text":"c"}]}]}`)
	conv, err := ParseGeminiRequest("/v1/publishers/google/models/gemini-3.5-flash-lite:streamGenerateContent", multi, "")
	if err != nil || conv.IsUtilityHint {
		t.Fatalf("multi-turn flash-lite conversation flagged utility (err=%v)", err)
	}
}

func TestOpenAIResponsesFailedSurfacesNestedError(t *testing.T) {
	sse := "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"error\":{\"code\":\"server_error\",\"message\":\"boom\"}}}\n\n"
	var errs []string
	if err := ParseOpenAIStream("openai_responses", strings.NewReader(sse), func(ev StreamEvent) {
		if ev.Kind == EventError {
			errs = append(errs, ev.Err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if len(errs) != 1 || errs[0] != "boom" {
		t.Fatalf("errors = %q, want [boom]", errs)
	}
}

func TestOpenAIChatStreamEmitsModelAndIDOnce(t *testing.T) {
	var sse strings.Builder
	for i := 0; i < 5; i++ {
		sse.WriteString(`data: {"id":"chatcmpl-1","model":"gpt-x","choices":[{"delta":{"content":"a"}}]}` + "\n\n")
	}
	var models, ids int
	_ = ParseOpenAIStream("openai_chat", strings.NewReader(sse.String()), func(ev StreamEvent) {
		switch ev.Kind {
		case EventModel:
			models++
		case EventResponseID:
			ids++
		}
	})
	if models != 1 || ids != 1 {
		t.Fatalf("model events=%d id events=%d, want 1 each", models, ids)
	}
}

func TestLegacyBudgetThinking(t *testing.T) {
	for model, want := range map[string]bool{
		"claude-opus-5-5":            false,
		"claude-sonnet-5-5":          false,
		"claude-haiku-5-5":           false,
		"claude-opus-4-6":            false,
		"claude-haiku-4-5":           true,
		"claude-sonnet-4-5-20250929": true,
		"claude-opus-4-1":            true,
		"claude-sonnet-4-20250514":   true,
		"claude-3-7-sonnet-latest":   true,
	} {
		if got := legacyBudgetThinking(model); got != want {
			t.Errorf("legacyBudgetThinking(%q) = %v, want %v", model, got, want)
		}
	}
}
