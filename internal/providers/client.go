package providers

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ClientConfig configures direct upstream streaming requests for spawned headless agents.
type ClientConfig struct {
	StateDir         string
	AnthropicBaseURL string
	OpenAIBaseURL    string
	GeminiBaseURL    string
	GrokBaseURL      string
	TLSConfig        *tls.Config // optional custom RootCAs for E2E mock servers
}

type DirectClient struct {
	cfg  ClientConfig
	http *http.Client
}

func NewDirectClient(cfg ClientConfig) *DirectClient {
	if cfg.AnthropicBaseURL == "" {
		cfg.AnthropicBaseURL = envOrDefault("AGT_ANTHROPIC_BASE_URL", "https://api.anthropic.com")
	}
	if cfg.OpenAIBaseURL == "" {
		cfg.OpenAIBaseURL = envOrDefault("AGT_OPENAI_BASE_URL", "https://api.openai.com")
	}
	if cfg.GeminiBaseURL == "" {
		cfg.GeminiBaseURL = envOrDefault("AGT_GEMINI_BASE_URL", "https://generativelanguage.googleapis.com")
	}
	if cfg.GrokBaseURL == "" {
		cfg.GrokBaseURL = envOrDefault("AGT_GROK_BASE_URL", "https://api.x.ai")
	}

	tr := &http.Transport{
		Proxy:                 nil, // CRITICAL: never route spawned agent calls back into system/env HTTPS_PROXY!
		TLSClientConfig:       cfg.TLSConfig,
		ForceAttemptHTTP2:     true,
		ResponseHeaderTimeout: 60 * time.Second,
		IdleConnTimeout:       90 * time.Second,
	}
	return &DirectClient{
		cfg:  cfg,
		http: &http.Client{Transport: tr},
	}
}

func DefaultModel(provider string) string {
	switch NormalizeProvider(provider) {
	case ProviderClaude:
		return "claude-opus-5-5"
	case ProviderOpenAI:
		return "gpt-5.6-sol"
	case ProviderGemini:
		return "gemini-pro-latest" // Google's alias for the newest Gemini Pro
	case ProviderGrok:
		return "grok-4.7"
	default:
		return "claude-opus-5-5"
	}
}

// legacyBudgetThinking reports whether an Anthropic model predates adaptive
// thinking and still takes {"type":"enabled","budget_tokens":N}. Current models
// reject budget_tokens with a 400.
func legacyBudgetThinking(model string) bool {
	m := strings.ToLower(model)
	if strings.HasPrefix(m, "claude-3") {
		return true
	}
	for _, old := range []string{"-4-0", "-4-1", "-4-5", "sonnet-4-2025", "opus-4-2025"} {
		if strings.Contains(m, old) {
			return true
		}
	}
	return false
}

func (c *DirectClient) resolveKey(provider string) (string, error) {
	p := NormalizeProvider(provider)
	switch p {
	case ProviderClaude:
		if k := os.Getenv("ANTHROPIC_API_KEY"); k != "" {
			return k, nil
		}
	case ProviderOpenAI:
		if k := os.Getenv("OPENAI_API_KEY"); k != "" {
			return k, nil
		}
	case ProviderGemini:
		if k := os.Getenv("GEMINI_API_KEY"); k != "" {
			return k, nil
		}
		if k := os.Getenv("GOOGLE_API_KEY"); k != "" {
			return k, nil
		}
	case ProviderGrok:
		if k := os.Getenv("XAI_API_KEY"); k != "" {
			return k, nil
		}
	}

	if c.cfg.StateDir != "" {
		authPath := filepath.Join(c.cfg.StateDir, "auth.json")
		if b, err := os.ReadFile(authPath); err == nil {
			var keys map[string]string
			if json.Unmarshal(b, &keys) == nil {
				if v := keys[p]; v != "" {
					return v, nil
				}
			}
		}
	}

	envVar := map[string]string{
		ProviderClaude: "ANTHROPIC_API_KEY",
		ProviderOpenAI: "OPENAI_API_KEY",
		ProviderGemini: "GEMINI_API_KEY",
		ProviderGrok:   "XAI_API_KEY",
	}[p]
	return "", fmt.Errorf("missing %s (export it before running `agt up` or add %q to ~/.agt/auth.json)", envVar, p)
}

// StreamTurn executes a single streaming LLM turn for a native spawned agent.
func (c *DirectClient) StreamTurn(
	ctx context.Context,
	provider string,
	model string,
	systemPrompt string,
	history []Message,
	emit func(StreamEvent),
) error {
	p := NormalizeProvider(provider)
	if model == "" {
		model = DefaultModel(p)
	}
	apiKey, err := c.resolveKey(p)
	if err != nil {
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}

	switch p {
	case ProviderClaude:
		return c.streamAnthropic(ctx, apiKey, model, systemPrompt, history, emit)
	case ProviderOpenAI:
		return c.streamOpenAI(ctx, apiKey, model, systemPrompt, history, emit)
	case ProviderGemini:
		return c.streamGemini(ctx, apiKey, model, systemPrompt, history, emit)
	case ProviderGrok:
		return c.streamGrok(ctx, apiKey, model, systemPrompt, history, emit)
	default:
		err := fmt.Errorf("unsupported provider %q", provider)
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}
}

func (c *DirectClient) streamAnthropic(
	ctx context.Context,
	apiKey, model, systemPrompt string,
	history []Message,
	emit func(StreamEvent),
) error {
	var msgs []map[string]any
	for _, m := range history {
		var txt []string
		for _, pt := range m.Parts {
			if pt.Kind == PartText && pt.Text != "" {
				txt = append(txt, pt.Text)
			}
		}
		if len(txt) == 0 {
			continue
		}
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		msgs = append(msgs, map[string]any{
			"role":    role,
			"content": strings.Join(txt, "\n"),
		})
	}

	reqMap := map[string]any{
		"model":      model,
		"max_tokens": 64000,
		"stream":     true,
		"messages":   msgs,
	}
	if legacyBudgetThinking(model) {
		// Older models have smaller output caps; only 3.7 and the 4.x line can think.
		reqMap["max_tokens"] = 8192
		if m := strings.ToLower(model); !strings.HasPrefix(m, "claude-3") || strings.Contains(m, "3-7") {
			reqMap["thinking"] = map[string]any{"type": "enabled", "budget_tokens": 2048}
		}
	} else {
		// Adaptive thinking; "summarized" so thinking.pipe gets readable text
		// (current models stream empty thinking blocks by default).
		reqMap["thinking"] = map[string]any{"type": "adaptive", "display": "summarized"}
	}
	if systemPrompt != "" {
		reqMap["system"] = systemPrompt
	}

	body, err := json.Marshal(reqMap)
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(c.cfg.AnthropicBaseURL, "/") + "/v1/messages"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("x-api-key", apiKey)
	req.Header.Set("anthropic-version", "2023-06-01")

	resp, err := c.http.Do(req)
	if err != nil {
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		msg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBytes)))
		emit(StreamEvent{Kind: EventError, Err: msg})
		emit(StreamEvent{Kind: EventDone})
		return fmt.Errorf("%s", msg)
	}

	return ParseAnthropicStream(resp.Body, emit)
}

func (c *DirectClient) streamOpenAI(
	ctx context.Context,
	apiKey, model, systemPrompt string,
	history []Message,
	emit func(StreamEvent),
) error {
	var msgs []map[string]any
	if systemPrompt != "" {
		msgs = append(msgs, map[string]any{"role": "system", "content": systemPrompt})
	}
	for _, m := range history {
		var txt []string
		for _, pt := range m.Parts {
			if pt.Kind == PartText && pt.Text != "" {
				txt = append(txt, pt.Text)
			}
		}
		if len(txt) == 0 {
			continue
		}
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		msgs = append(msgs, map[string]any{"role": role, "content": strings.Join(txt, "\n")})
	}

	body, err := json.Marshal(map[string]any{
		"model":          model,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
		"messages":       msgs,
	})
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(c.cfg.OpenAIBaseURL, "/") + "/v1/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		msg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBytes)))
		emit(StreamEvent{Kind: EventError, Err: msg})
		emit(StreamEvent{Kind: EventDone})
		return fmt.Errorf("%s", msg)
	}

	return ParseOpenAIStream("openai_chat", resp.Body, emit)
}

func (c *DirectClient) streamGemini(
	ctx context.Context,
	apiKey, model, systemPrompt string,
	history []Message,
	emit func(StreamEvent),
) error {
	var contents []map[string]any
	for _, m := range history {
		var txt []string
		for _, pt := range m.Parts {
			if pt.Kind == PartText && pt.Text != "" {
				txt = append(txt, pt.Text)
			}
		}
		if len(txt) == 0 {
			continue
		}
		role := "user"
		if m.Role == "assistant" {
			role = "model"
		}
		contents = append(contents, map[string]any{
			"role":  role,
			"parts": []map[string]string{{"text": strings.Join(txt, "\n")}},
		})
	}

	reqMap := map[string]any{
		"contents": contents,
		"generationConfig": map[string]any{
			"thinkingConfig": map[string]any{"includeThoughts": true},
		},
	}
	if systemPrompt != "" {
		reqMap["systemInstruction"] = map[string]any{
			"parts": []map[string]string{{"text": systemPrompt}},
		}
	}

	body, err := json.Marshal(reqMap)
	if err != nil {
		return err
	}

	// The key goes in a header, not ?key=: http.Client errors quote the full URL, and
	// those messages end up in the session's status, trace and the firehose log.
	endpoint := strings.TrimRight(c.cfg.GeminiBaseURL, "/") + "/v1beta/models/" + url.PathEscape(model) + ":streamGenerateContent?alt=sse"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("x-goog-api-key", apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		msg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBytes)))
		emit(StreamEvent{Kind: EventError, Err: msg})
		emit(StreamEvent{Kind: EventDone})
		return fmt.Errorf("%s", msg)
	}

	return ParseGeminiStream(resp.Body, emit)
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// streamGrok runs a turn against xAI's Responses API, which xAI recommends over
// Chat Completions. Turns are stateless (store=false): the full history is sent.
func (c *DirectClient) streamGrok(
	ctx context.Context,
	apiKey, model, systemPrompt string,
	history []Message,
	emit func(StreamEvent),
) error {
	var input []map[string]any
	for _, m := range history {
		var txt []string
		for _, pt := range m.Parts {
			if pt.Kind == PartText && pt.Text != "" {
				txt = append(txt, pt.Text)
			}
		}
		if len(txt) == 0 {
			continue
		}
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		input = append(input, map[string]any{"role": role, "content": strings.Join(txt, "\n")})
	}

	payload := map[string]any{
		"model":  model,
		"stream": true,
		"store":  false,
		"input":  input,
	}
	if systemPrompt != "" {
		payload["instructions"] = systemPrompt
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(c.cfg.GrokBaseURL, "/") + "/v1/responses"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		emit(StreamEvent{Kind: EventError, Err: err.Error()})
		emit(StreamEvent{Kind: EventDone})
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		msg := fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBytes)))
		emit(StreamEvent{Kind: EventError, Err: msg})
		emit(StreamEvent{Kind: EventDone})
		return fmt.Errorf("%s", msg)
	}

	return ParseOpenAIStream("openai_responses", resp.Body, emit)
}
