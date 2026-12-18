package providers

import (
	"bytes"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
)

const (
	ProviderClaude = "claude"
	ProviderOpenAI = "openai"
	ProviderGemini = "gemini"
	ProviderGrok   = "grok"
)

// All lists the canonical provider names, in display order.
var All = []string{ProviderClaude, ProviderOpenAI, ProviderGemini, ProviderGrok}

// NormalizeProvider maps aliases ("anthropic" -> "claude", "codex" -> "openai",
// "google" -> "gemini", "xai" -> "grok").
func NormalizeProvider(name string) string {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "claude", "anthropic":
		return ProviderClaude
	case "openai", "codex", "chatgpt":
		return ProviderOpenAI
	case "gemini", "google", "agy", "antigravity":
		return ProviderGemini
	case "grok", "xai", "x.ai":
		return ProviderGrok
	default:
		return ""
	}
}

type PartKind string

const (
	PartText       PartKind = "text"
	PartThinking   PartKind = "thinking"
	PartToolCall   PartKind = "tool_call"
	PartToolResult PartKind = "tool_result"
)

type Part struct {
	Kind       PartKind `json:"kind"`
	Text       string   `json:"text,omitempty"`
	ToolID     string   `json:"tool_id,omitempty"`
	ToolName   string   `json:"tool_name,omitempty"`
	ToolInput  string   `json:"tool_input,omitempty"`
	ToolOutput string   `json:"tool_output,omitempty"`
	IsError    bool     `json:"is_error,omitempty"`
}

type Message struct {
	Role  string `json:"role"`
	Parts []Part `json:"parts"`
}

type Usage struct {
	InputTokens      int `json:"input_tokens"`
	OutputTokens     int `json:"output_tokens"`
	ReasoningTokens  int `json:"reasoning_tokens,omitempty"`
	CacheReadTokens  int `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int `json:"cache_write_tokens,omitempty"`
}

type ParsedRequest struct {
	Provider           string
	EndpointKind       string // "anthropic_messages", "openai_chat", "openai_responses", "gemini"
	Model              string
	SystemPrompt       string
	Messages           []Message
	Stream             bool
	MaxTokens          int
	SessionHint        string // e.g. Claude Code _session_<uuid> or X-Agt-Session
	PreviousResponseID string // OpenAI Responses API chain link
	IsUtilityHint      bool   // e.g. 1-turn Haiku title/quota/classifier helper
}

type EventKind string

const (
	EventThinkingDelta EventKind = "thinking_delta"
	EventTextDelta     EventKind = "text_delta"
	EventToolCall      EventKind = "tool_call"
	EventUsage         EventKind = "usage"
	EventResponseID    EventKind = "response_id"
	EventModel         EventKind = "model"
	EventError         EventKind = "error"
	EventDone          EventKind = "done"
)

type StreamEvent struct {
	Kind       EventKind
	Text       string
	ToolID     string
	ToolName   string
	ToolInput  string
	ResponseID string
	Model      string
	Usage      Usage
	Err        string
}

var (
	systemReminderRe = regexp.MustCompile(`(?s)<system-reminder>.*?</system-reminder>|<ADDITIONAL_METADATA>.*?</ADDITIONAL_METADATA>|<USER_SETTINGS_CHANGE>.*?</USER_SETTINGS_CHANGE>`)
	userRequestTagRe = regexp.MustCompile(`(?i)</?USER_REQUEST>`)
)

// StripSystemReminders removes injected IDE/CLI metadata blocks (<system-reminder>,
// <ADDITIONAL_METADATA>, <USER_SETTINGS_CHANGE>) and unwraps <USER_REQUEST> tags before hashing or slugging.
func StripSystemReminders(s string) string {
	cleaned := systemReminderRe.ReplaceAllString(s, "")
	cleaned = userRequestTagRe.ReplaceAllString(cleaned, "")
	return strings.TrimSpace(cleaned)
}

// DetectEndpoint classifies an HTTP host + path as a known LLM endpoint, or "" if non-LLM/non-generation.
func DetectEndpoint(host, path string) (provider, endpointKind string) {
	h := strings.ToLower(host)
	if idx := strings.IndexByte(h, ':'); idx >= 0 {
		h = h[:idx]
	}
	// xAI: api.x.ai with an API key, cli-chat-proxy.grok.com for Grok Build's
	// subscription login. Both speak OpenAI's wire formats (and Anthropic's Messages).
	if hostIs(h, "x.ai") || hostIs(h, "grok.com") {
		switch {
		case strings.HasSuffix(path, "/responses"):
			return ProviderGrok, "openai_responses"
		case strings.HasSuffix(path, "/chat/completions"):
			return ProviderGrok, "openai_chat"
		case strings.HasSuffix(path, "/v1/messages"):
			return ProviderGrok, "anthropic_messages"
		}
		return "", ""
	}
	switch {
	case strings.Contains(h, "anthropic.com") && strings.HasSuffix(path, "/v1/messages"):
		return ProviderClaude, "anthropic_messages"
	case (strings.Contains(h, "openai.com") || strings.Contains(h, "openrouter.ai") || strings.Contains(h, "groq.com") || strings.Contains(h, "fireworks.ai")) && strings.HasSuffix(path, "/chat/completions"):
		return ProviderOpenAI, "openai_chat"
	case (strings.Contains(h, "openai.com") || strings.Contains(h, "chatgpt.com")) && strings.HasSuffix(path, "/responses"):
		return ProviderOpenAI, "openai_responses"
	case strings.Contains(h, "googleapis.com") && (strings.Contains(path, ":generateContent") || strings.Contains(path, ":streamGenerateContent")):
		return ProviderGemini, "gemini"
	case strings.Contains(h, "googleapis.com") && (strings.Contains(path, ":rawPredict") || strings.Contains(path, ":streamRawPredict")):
		return ProviderClaude, "anthropic_messages"
	}
	// Also allow custom/mock hosts routed explicitly with standard API paths:
	switch {
	case path == "/v1/messages":
		return ProviderClaude, "anthropic_messages"
	case path == "/v1/chat/completions":
		return ProviderOpenAI, "openai_chat"
	case path == "/v1/responses" || path == "/backend-api/codex/responses":
		return ProviderOpenAI, "openai_responses"
	case strings.Contains(path, ":generateContent") || strings.Contains(path, ":streamGenerateContent"):
		return ProviderGemini, "gemini"
	}
	return "", ""
}

// hostIs reports whether h is domain or a subdomain of it.
func hostIs(h, domain string) bool {
	return h == domain || strings.HasSuffix(h, "."+domain)
}

var sensitiveQueryKeys = map[string]bool{
	"key":          true,
	"api_key":      true,
	"apikey":       true,
	"token":        true,
	"access_token": true,
	"secret":       true,
	"sig":          true,
}

// RedactURL scrubs API keys (such as Gemini ?key=AIza...) from URLs before logging to trace.
func RedactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	clone := *u
	if clone.RawQuery != "" {
		q := clone.Query()
		changed := false
		for k := range q {
			if sensitiveQueryKeys[strings.ToLower(k)] {
				q.Set(k, "REDACTED")
				changed = true
			}
		}
		if changed {
			clone.RawQuery = q.Encode()
		}
	}
	return clone.RequestURI()
}

// RequestPatch is what the user has asked agt to change on an agent's outbound
// requests, via its ctl file or `agt up --reveal-thinking`. The zero value
// changes nothing: requests are forwarded byte for byte.
type RequestPatch struct {
	Model          string // replace the model
	System         string // replace the system prompt / instructions
	RevealThinking bool   // ask the provider to send readable reasoning the client didn't request
}

// IsZero reports whether the patch leaves requests untouched.
func (p RequestPatch) IsZero() bool { return p == RequestPatch{} }

// PatchRequestBody applies p to an outbound JSON body, preserving unknown fields
// such as Anthropic cache_control, tools, and metadata. parsedModel is a hint for
// URL-scoped models (Gemini/Vertex). With a zero patch, raw is returned as is.
func PatchRequestBody(endpointKind, parsedModel string, raw []byte, p RequestPatch) []byte {
	if p.IsZero() {
		return raw
	}
	modelOverride, systemOverride := p.Model, p.System
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil || doc == nil {
		return raw
	}

	changed := false

	if modelOverride != "" && endpointKind != "gemini" {
		if b, err := json.Marshal(modelOverride); err == nil {
			doc["model"] = b
			changed = true
		}
		// If overriding to a model like haiku that may reject large thinking budgets,
		// ensure max_tokens > budget_tokens if thinking is enabled.
		if thinkRaw, ok := doc["thinking"]; ok && strings.Contains(strings.ToLower(modelOverride), "haiku") {
			var thinkObj map[string]any
			if json.Unmarshal(thinkRaw, &thinkObj) == nil && thinkObj["type"] == "enabled" {
				delete(doc, "thinking")
				changed = true
			}
		}
	}

	if systemOverride != "" {
		switch endpointKind {
		case "anthropic_messages":
			if b, err := json.Marshal(systemOverride); err == nil {
				doc["system"] = b
				changed = true
			}
		case "openai_responses":
			if b, err := json.Marshal(systemOverride); err == nil {
				doc["instructions"] = b
				changed = true
			}
		case "gemini":
			sysObj := map[string]any{
				"parts": []map[string]string{{"text": systemOverride}},
			}
			if b, err := json.Marshal(sysObj); err == nil {
				doc["systemInstruction"] = b
				changed = true
			}
		}
	}

	effectiveModel := modelOverride
	if effectiveModel == "" {
		if mRaw, ok := doc["model"]; ok {
			_ = json.Unmarshal(mRaw, &effectiveModel)
		}
	}
	if effectiveModel == "" {
		effectiveModel = parsedModel
	}
	lowerModel := strings.ToLower(effectiveModel)

	if !p.RevealThinking {
		endpointKind = "" // skip the reasoning-visibility changes below
	}
	switch endpointKind {
	case "anthropic_messages":
		// Claude 4.7+ and Claude 5 adaptive/enabled thinking default to `display: "omitted"` on the wire,
		// hiding plaintext `thinking_delta` chunks unless `display: "summarized"` is requested.
		if thinkRaw, ok := doc["thinking"]; ok {
			var thinkObj map[string]any
			if json.Unmarshal(thinkRaw, &thinkObj) == nil && thinkObj != nil {
				thinkType, _ := thinkObj["type"].(string)
				disp, _ := thinkObj["display"].(string)
				supportsSummarized := thinkType == "adaptive" ||
					(thinkType == "enabled" && !legacyBudgetThinking(lowerModel))
				if supportsSummarized && (disp == "" || disp == "omitted") {
					thinkObj["display"] = "summarized"
					if b, err := json.Marshal(thinkObj); err == nil {
						doc["thinking"] = b
						changed = true
					}
				}
			}
		} else if anthropicCanInjectAdaptiveThinking(doc, lowerModel) {
			// When the client omitted `thinking` entirely on an adaptive-capable model
			// (e.g. relying on server defaults or output_config.effort), ask for
			// adaptive thinking with summarized display.
			doc["thinking"] = json.RawMessage(`{"type":"adaptive","display":"summarized"}`)
			changed = true
		}

	case "gemini":
		// Gemini 2.5+ / 3+ / 4+ omit `thought: true` text parts on the wire unless
		// `generationConfig.thinkingConfig.includeThoughts` is true.
		allowCreate := strings.Contains(lowerModel, "gemini-2.5") ||
			strings.Contains(lowerModel, "gemini-3") ||
			strings.Contains(lowerModel, "gemini-4") ||
			strings.Contains(lowerModel, "thinking")
		if reqRaw, hasReq := doc["request"]; hasReq {
			var reqDoc map[string]json.RawMessage
			if json.Unmarshal(reqRaw, &reqDoc) == nil && reqDoc != nil {
				if ensureGeminiIncludeThoughts(reqDoc, allowCreate) {
					if b, err := encodeRawMap(reqDoc); err == nil {
						doc["request"] = b
						changed = true
					}
				}
			}
		} else if ensureGeminiIncludeThoughts(doc, allowCreate) {
			changed = true
		}

	case "openai_responses":
		if reasRaw, ok := doc["reasoning"]; ok {
			var reasObj map[string]any
			if json.Unmarshal(reasRaw, &reasObj) == nil && reasObj != nil {
				if _, hasSummary := reasObj["summary"]; !hasSummary {
					reasObj["summary"] = "auto"
					if b, err := json.Marshal(reasObj); err == nil {
						doc["reasoning"] = b
						changed = true
					}
				}
			}
		}
	}

	if !changed {
		return raw
	}
	out, err := encodeRawMap(doc)
	if err != nil {
		return raw
	}
	return out
}

func anthropicCanInjectAdaptiveThinking(doc map[string]json.RawMessage, lowerModel string) bool {
	if lowerModel == "" || legacyBudgetThinking(lowerModel) || strings.Contains(lowerModel, "haiku") {
		return false
	}
	// Skip tiny utility/title/suggestion probes.
	if mtRaw, ok := doc["max_tokens"]; ok {
		var mt int
		if json.Unmarshal(mtRaw, &mt) == nil && mt > 0 && mt <= 256 {
			return false
		}
	}
	// Anthropic rejects thinking when combined with non-default sampling parameters,
	// forced tool_choice, or assistant message prefill.
	if tempRaw, ok := doc["temperature"]; ok {
		var temp float64
		if json.Unmarshal(tempRaw, &temp) == nil && temp != 1 {
			return false
		}
	}
	if _, hasTopK := doc["top_k"]; hasTopK {
		return false
	}
	if topPRaw, ok := doc["top_p"]; ok {
		var topP float64
		if json.Unmarshal(topPRaw, &topP) == nil && topP < 0.95 {
			return false
		}
	}
	if tcRaw, ok := doc["tool_choice"]; ok {
		var tc struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(tcRaw, &tc) == nil && (tc.Type == "any" || tc.Type == "tool") {
			return false
		}
	}
	if msgsRaw, ok := doc["messages"]; ok {
		var msgs []struct {
			Role string `json:"role"`
		}
		if json.Unmarshal(msgsRaw, &msgs) == nil && len(msgs) > 0 && msgs[len(msgs)-1].Role == "assistant" {
			return false
		}
	}
	return true
}

// ReasoningConfigSummary extracts the small non-sensitive reasoning config fields
// from an outbound request body for trace logging (never prompt text or secrets).
func ReasoningConfigSummary(endpointKind string, raw []byte) string {
	var doc map[string]json.RawMessage
	if json.Unmarshal(raw, &doc) != nil || doc == nil {
		return "<unparsed>"
	}
	var parts []string
	appendKey := func(m map[string]json.RawMessage, k string) {
		if v, ok := m[k]; ok && len(v) > 0 {
			var compact bytes.Buffer
			if json.Compact(&compact, v) == nil {
				parts = append(parts, k+"="+compact.String())
			}
		}
	}
	switch endpointKind {
	case "anthropic_messages":
		appendKey(doc, "thinking")
		appendKey(doc, "output_config")
	case "openai_responses", "openai_chat":
		appendKey(doc, "reasoning")
		appendKey(doc, "reasoning_effort")
	case "gemini":
		target := doc
		if reqRaw, ok := doc["request"]; ok {
			var reqDoc map[string]json.RawMessage
			if json.Unmarshal(reqRaw, &reqDoc) == nil && reqDoc != nil {
				target = reqDoc
			}
		}
		if genRaw, ok := target["generationConfig"]; ok {
			var genDoc map[string]json.RawMessage
			if json.Unmarshal(genRaw, &genDoc) == nil && genDoc != nil {
				appendKey(genDoc, "thinkingConfig")
				appendKey(genDoc, "thinking_config")
			}
		}
	}
	if len(parts) == 0 {
		return "<none>"
	}
	return strings.Join(parts, ",")
}

func ensureGeminiIncludeThoughts(container map[string]json.RawMessage, allowCreate bool) bool {
	genKey := "generationConfig"
	genRaw, hasGen := container[genKey]
	if !hasGen {
		if alt, ok := container["generation_config"]; ok {
			genKey = "generation_config"
			genRaw = alt
			hasGen = true
		}
	}
	if !hasGen {
		if !allowCreate {
			return false
		}
		container["generationConfig"] = json.RawMessage(`{"thinkingConfig":{"includeThoughts":true}}`)
		return true
	}

	var genObj map[string]json.RawMessage
	if json.Unmarshal(genRaw, &genObj) != nil || genObj == nil {
		return false
	}

	thinkKey := "thinkingConfig"
	incKey := "includeThoughts"
	thinkRaw, hasThink := genObj[thinkKey]
	if !hasThink {
		if alt, ok := genObj["thinking_config"]; ok {
			thinkKey = "thinking_config"
			incKey = "include_thoughts"
			thinkRaw = alt
			hasThink = true
		}
	}
	if !hasThink {
		if !allowCreate {
			return false
		}
		if genKey == "generation_config" {
			genObj["thinking_config"] = json.RawMessage(`{"include_thoughts":true}`)
		} else {
			genObj["thinkingConfig"] = json.RawMessage(`{"includeThoughts":true}`)
		}
		if b, err := encodeRawMap(genObj); err == nil {
			container[genKey] = b
			return true
		}
		return false
	}

	var thinkObj map[string]any
	if json.Unmarshal(thinkRaw, &thinkObj) != nil || thinkObj == nil {
		return false
	}
	if inc, exists := thinkObj[incKey]; exists && inc == true {
		return false
	}
	if inc, exists := thinkObj["includeThoughts"]; exists && inc == true {
		return false
	}
	if inc, exists := thinkObj["include_thoughts"]; exists && inc == true {
		return false
	}
	if tb, ok := thinkObj["thinkingBudget"].(float64); ok && tb == 0 {
		return false
	}
	if tb, ok := thinkObj["thinking_budget"].(float64); ok && tb == 0 {
		return false
	}
	if tl, ok := thinkObj["thinkingLevel"].(string); ok && strings.EqualFold(tl, "NONE") {
		return false
	}
	if tl, ok := thinkObj["thinking_level"].(string); ok && strings.EqualFold(tl, "NONE") {
		return false
	}
	if _, hasSnake := thinkObj["include_thoughts"]; hasSnake {
		thinkObj["include_thoughts"] = true
	} else if _, hasSnakeCfg := thinkObj["thinking_level"]; hasSnakeCfg {
		thinkObj["include_thoughts"] = true
	} else if _, hasSnakeBud := thinkObj["thinking_budget"]; hasSnakeBud {
		thinkObj["include_thoughts"] = true
	} else {
		thinkObj[incKey] = true
	}
	tbBytes, err := json.Marshal(thinkObj)
	if err != nil {
		return false
	}
	genObj[thinkKey] = tbBytes
	gbBytes, err := encodeRawMap(genObj)
	if err != nil {
		return false
	}
	container[genKey] = gbBytes
	return true
}

func encodeRawMap(m map[string]json.RawMessage) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
