package providers

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGrokEndpointsAndAliases(t *testing.T) {
	cases := []struct {
		host, path     string
		provider, kind string
	}{
		{"cli-chat-proxy.grok.com", "/v1/responses", ProviderGrok, "openai_responses"},
		{"api.x.ai", "/v1/responses", ProviderGrok, "openai_responses"},
		{"api.x.ai:443", "/v1/chat/completions", ProviderGrok, "openai_chat"},
		{"api.x.ai", "/v1/messages", ProviderGrok, "anthropic_messages"},
		{"api.x.ai", "/v1/models", "", ""},
		{"cli-chat-proxy.grok.com", "/v1/user", "", ""},
		{"api.openai.com", "/v1/responses", ProviderOpenAI, "openai_responses"},
		// Only x.ai itself and its subdomains count, not hosts that merely end in "x.ai".
		{"api.fireworks.ai", "/inference/v1/chat/completions", ProviderOpenAI, "openai_chat"},
	}
	for _, c := range cases {
		p, k := DetectEndpoint(c.host, c.path)
		if p != c.provider || k != c.kind {
			t.Errorf("DetectEndpoint(%q, %q) = %q, %q; want %q, %q", c.host, c.path, p, k, c.provider, c.kind)
		}
	}
	if hostIs("notx.ai", "x.ai") {
		t.Errorf("hostIs(notx.ai, x.ai) should be false")
	}
	for _, alias := range []string{"grok", "xai", "XAI", "x.ai"} {
		if got := NormalizeProvider(alias); got != ProviderGrok {
			t.Errorf("NormalizeProvider(%q) = %q; want grok", alias, got)
		}
	}
	if DefaultModel("grok") != "grok-4.7" {
		t.Errorf("DefaultModel(grok) = %q", DefaultModel("grok"))
	}
}

func TestGrokSpawnUsesResponsesAPI(t *testing.T) {
	var gotPath, gotAuth string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, ev := range []string{
			`{"type":"response.created","response":{"id":"resp_1","model":"grok-4.7"}}`,
			`{"type":"response.reasoning_summary_text.delta","delta":"Thinking it over."}`,
			`{"type":"response.output_text.delta","delta":"Hello from Grok"}`,
			`{"type":"response.completed","response":{"id":"resp_1","usage":{"input_tokens":12,"output_tokens":5}}}`,
		} {
			_, _ = io.WriteString(w, "data: "+ev+"\n\n")
		}
	}))
	defer srv.Close()

	t.Setenv("XAI_API_KEY", "xai-test")
	c := NewDirectClient(ClientConfig{StateDir: t.TempDir(), GrokBaseURL: srv.URL})
	var text, thinking strings.Builder
	var usage Usage
	err := c.StreamTurn(context.Background(), "xai", "", "be brief", []Message{
		{Role: "user", Parts: []Part{{Kind: PartText, Text: "hi"}}},
	}, func(ev StreamEvent) {
		switch ev.Kind {
		case EventTextDelta:
			text.WriteString(ev.Text)
		case EventThinkingDelta:
			thinking.WriteString(ev.Text)
		case EventUsage:
			usage = ev.Usage
		}
	})
	if err != nil {
		t.Fatalf("StreamTurn: %v", err)
	}
	if gotPath != "/v1/responses" || gotAuth != "Bearer xai-test" {
		t.Fatalf("request path=%q auth=%q", gotPath, gotAuth)
	}
	if gotBody["model"] != "grok-4.7" || gotBody["instructions"] != "be brief" || gotBody["store"] != false {
		t.Fatalf("unexpected request body: %v", gotBody)
	}
	if input, _ := gotBody["input"].([]any); len(input) != 1 {
		t.Fatalf("expected 1 input message, got %v", gotBody["input"])
	}
	if text.String() != "Hello from Grok" || thinking.String() != "Thinking it over." {
		t.Fatalf("text=%q thinking=%q", text.String(), thinking.String())
	}
	if usage.InputTokens != 12 || usage.OutputTokens != 5 {
		t.Fatalf("usage = %+v", usage)
	}
}
