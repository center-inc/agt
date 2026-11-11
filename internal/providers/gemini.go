package providers

import (
	"bufio"
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

var geminiModelPathRe = regexp.MustCompile(`/models/([^/:]+)`)

func ParseGeminiRequest(path string, body []byte, sessionHeader string) (*ParsedRequest, error) {
	type geminiInnerReq struct {
		SystemInstruction struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"systemInstruction"`
		Contents []struct {
			Role  string `json:"role"`
			Parts []struct {
				Text         string `json:"text"`
				Thought      bool   `json:"thought"`
				FunctionCall *struct {
					Name string          `json:"name"`
					Args json.RawMessage `json:"args"`
				} `json:"functionCall"`
				FunctionResponse *struct {
					Name     string          `json:"name"`
					Response json.RawMessage `json:"response"`
				} `json:"functionResponse"`
			} `json:"parts"`
		} `json:"contents"`
	}

	var envelope struct {
		geminiInnerReq
		Model   string          `json:"model"`
		Request *geminiInnerReq `json:"request"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, err
	}
	payload := envelope.geminiInnerReq
	if len(payload.Contents) == 0 && envelope.Request != nil {
		payload = *envelope.Request
	}

	model := "gemini"
	if m := geminiModelPathRe.FindStringSubmatch(path); len(m) == 2 {
		model = m[1]
	} else if envelope.Model != "" {
		model = strings.TrimPrefix(envelope.Model, "models/")
	}

	req := &ParsedRequest{
		Provider:     ProviderGemini,
		EndpointKind: "gemini",
		Model:        model,
		Stream:       strings.Contains(path, "streamGenerateContent"),
		SessionHint:  strings.TrimSpace(sessionHeader),
	}

	var sys []string
	for _, p := range payload.SystemInstruction.Parts {
		if p.Text != "" {
			sys = append(sys, p.Text)
		}
	}
	req.SystemPrompt = strings.Join(sys, "\n")

	for _, c := range payload.Contents {
		role := c.Role
		if role == "model" {
			role = "assistant"
		}
		if role == "" {
			role = "user"
		}
		var parts []Part
		for _, p := range c.Parts {
			switch {
			case p.FunctionCall != nil:
				parts = append(parts, Part{
					Kind:      PartToolCall,
					ToolName:  p.FunctionCall.Name,
					ToolInput: string(p.FunctionCall.Args),
				})
			case p.FunctionResponse != nil:
				parts = append(parts, Part{
					Kind:       PartToolResult,
					ToolName:   p.FunctionResponse.Name,
					ToolOutput: string(p.FunctionResponse.Response),
				})
			case p.Thought && p.Text != "":
				parts = append(parts, Part{Kind: PartThinking, Text: p.Text})
			case p.Text != "":
				parts = append(parts, Part{Kind: PartText, Text: p.Text})
			}
		}
		req.Messages = append(req.Messages, Message{Role: role, Parts: parts})
	}

	// One-shot helper calls (Antigravity and Gemini CLI name conversations with a
	// flash-lite model) are utility requests, not agent turns.
	lowerSys := strings.ToLower(req.SystemPrompt)
	if len(req.Messages) <= 1 && (strings.Contains(strings.ToLower(model), "lite") ||
		strings.Contains(lowerSys, "generate a concise title") ||
		strings.Contains(lowerSys, "summarize this conversation")) {
		req.IsUtilityHint = true
	}
	return req, nil
}

type geminiResponseChunk struct {
	ModelVersion string `json:"modelVersion"`
	Candidates   []struct {
		Content struct {
			Parts []struct {
				Text         string `json:"text"`
				Thought      bool   `json:"thought"`
				FunctionCall *struct {
					Name string          `json:"name"`
					Args json.RawMessage `json:"args"`
				} `json:"functionCall"`
			} `json:"parts"`
		} `json:"content"`
	} `json:"candidates"`
	UsageMetadata struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		ThoughtsTokenCount   int `json:"thoughtsTokenCount"`
	} `json:"usageMetadata"`
	Response *geminiResponseChunk `json:"response,omitempty"`
}

func emitGeminiChunk(ch *geminiResponseChunk, usage *Usage, emit func(StreamEvent)) {
	if len(ch.Candidates) == 0 && ch.Response != nil {
		ch = ch.Response
	}
	if ch.ModelVersion != "" {
		emit(StreamEvent{Kind: EventModel, Model: ch.ModelVersion})
	}
	for _, cand := range ch.Candidates {
		for _, p := range cand.Content.Parts {
			if p.FunctionCall != nil {
				emit(StreamEvent{
					Kind:      EventToolCall,
					ToolName:  p.FunctionCall.Name,
					ToolInput: string(p.FunctionCall.Args),
				})
			} else if p.Thought && p.Text != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: p.Text})
			} else if p.Text != "" {
				emit(StreamEvent{Kind: EventTextDelta, Text: p.Text})
			}
		}
	}
	if ch.UsageMetadata.PromptTokenCount > 0 || ch.UsageMetadata.CandidatesTokenCount > 0 {
		usage.InputTokens = ch.UsageMetadata.PromptTokenCount
		usage.OutputTokens = ch.UsageMetadata.CandidatesTokenCount
		usage.ReasoningTokens = ch.UsageMetadata.ThoughtsTokenCount
	}
}

// ParseGeminiStream parses Gemini :streamGenerateContent SSE (`data: {...}`) or JSON-array streams.
func ParseGeminiStream(r io.Reader, emit func(StreamEvent)) error {
	var usage Usage
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var nonSSEBuf strings.Builder
	sawSSE := false

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if strings.HasPrefix(line, "data:") {
			sawSSE = true
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "" || payload == "[DONE]" {
				continue
			}
			var ch geminiResponseChunk
			if json.Unmarshal([]byte(payload), &ch) == nil {
				emitGeminiChunk(&ch, &usage, emit)
			}
		} else if !sawSSE {
			nonSSEBuf.WriteString(line)
			nonSSEBuf.WriteByte('\n')
		}
	}

	if !sawSSE && nonSSEBuf.Len() > 0 {
		ParseGeminiJSON([]byte(nonSSEBuf.String()), emit)
		return scanner.Err()
	}

	emit(StreamEvent{Kind: EventUsage, Usage: usage})
	emit(StreamEvent{Kind: EventDone})
	return scanner.Err()
}

func ParseGeminiJSON(body []byte, emit func(StreamEvent)) {
	var usage Usage
	var arr []geminiResponseChunk
	if json.Unmarshal(body, &arr) == nil && len(arr) > 0 {
		for i := range arr {
			emitGeminiChunk(&arr[i], &usage, emit)
		}
		emit(StreamEvent{Kind: EventUsage, Usage: usage})
		emit(StreamEvent{Kind: EventDone})
		return
	}
	var single geminiResponseChunk
	if json.Unmarshal(body, &single) == nil {
		emitGeminiChunk(&single, &usage, emit)
	}
	emit(StreamEvent{Kind: EventUsage, Usage: usage})
	emit(StreamEvent{Kind: EventDone})
}
