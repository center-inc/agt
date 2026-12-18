package providers

import (
	"bufio"
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

var (
	claudeSessionUUIDRe      = regexp.MustCompile(`session_([0-9a-fA-F-]{8,})`)
	vertexAnthropicModelPath = regexp.MustCompile(`/models/([^/:@]+)`)
	ccPrevReqRe              = regexp.MustCompile(`\bcc_prev_req=([A-Za-z0-9_-]+)`)
)

func ParseAnthropicRequest(path string, body []byte, sessionHeader string) (*ParsedRequest, error) {
	var payload struct {
		Model     string          `json:"model"`
		MaxTokens int             `json:"max_tokens"`
		Stream    bool            `json:"stream"`
		System    json.RawMessage `json:"system"`
		Messages  []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Metadata struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	model := payload.Model
	if model == "" && path != "" {
		if m := vertexAnthropicModelPath.FindStringSubmatch(path); len(m) == 2 {
			model = m[1]
		}
	}

	req := &ParsedRequest{
		Provider:     ProviderClaude,
		EndpointKind: "anthropic_messages",
		Model:        model,
		MaxTokens:    payload.MaxTokens,
		Stream:       payload.Stream || strings.Contains(path, ":streamRawPredict"),
		SessionHint:  strings.TrimSpace(sessionHeader),
	}

	if req.SessionHint == "" && payload.Metadata.UserID != "" {
		if m := claudeSessionUUIDRe.FindStringSubmatch(payload.Metadata.UserID); len(m) == 2 {
			req.SessionHint = m[1]
		}
	}

	req.SystemPrompt = parseAnthropicSystem(payload.System)
	if m := ccPrevReqRe.FindStringSubmatch(req.SystemPrompt); len(m) == 2 {
		req.PreviousResponseID = m[1]
	}
	for _, m := range payload.Messages {
		req.Messages = append(req.Messages, Message{
			Role:  m.Role,
			Parts: parseAnthropicContentParts(m.Content),
		})
	}

	lowerModel := strings.ToLower(req.Model)
	lowerSys := strings.ToLower(req.SystemPrompt)
	isVertexProbe := strings.Contains(path, ":rawPredict") && !req.Stream && len(req.Messages) <= 1
	if req.PreviousResponseID == "" && len(req.Messages) <= 1 && (isVertexProbe ||
		strings.Contains(lowerModel, "haiku") ||
		(req.MaxTokens > 0 && req.MaxTokens <= 256) ||
		strings.Contains(lowerSys, "generate a concise title") ||
		strings.Contains(lowerSys, "summarize this conversation")) {
		req.IsUtilityHint = true
	}

	return req, nil
}

func parseAnthropicSystem(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var arr []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &arr) == nil {
		var parts []string
		for _, item := range arr {
			if item.Text != "" {
				parts = append(parts, item.Text)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func parseAnthropicContentParts(raw json.RawMessage) []Part {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []Part{{Kind: PartText, Text: s}}
	}
	var blocks []struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Thinking  string          `json:"thinking"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Input     json.RawMessage `json:"input"`
		ToolUseID string          `json:"tool_use_id"`
		Content   json.RawMessage `json:"content"`
		IsError   bool            `json:"is_error"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	var out []Part
	for _, b := range blocks {
		switch b.Type {
		case "text":
			out = append(out, Part{Kind: PartText, Text: b.Text})
		case "thinking":
			out = append(out, Part{Kind: PartThinking, Text: b.Thinking})
		case "tool_use":
			out = append(out, Part{
				Kind:      PartToolCall,
				ToolID:    b.ID,
				ToolName:  b.Name,
				ToolInput: string(b.Input),
			})
		case "tool_result":
			out = append(out, Part{
				Kind:       PartToolResult,
				ToolID:     b.ToolUseID,
				ToolOutput: extractToolResultText(b.Content),
				IsError:    b.IsError,
			})
		}
	}
	return out
}

func extractToolResultText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var arr []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &arr) == nil {
		var parts []string
		for _, a := range arr {
			if a.Text != "" {
				parts = append(parts, a.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return string(raw)
}

type anthropicBlockState struct {
	blockType string
	toolID    string
	toolName  string
	jsonBuf   strings.Builder
}

// ParseAnthropicStream parses Anthropic /v1/messages SSE events in real time.
func ParseAnthropicStream(r io.Reader, emit func(StreamEvent)) error {
	blocks := make(map[int]*anthropicBlockState)
	var totalUsage Usage

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			continue
		}

		var ev struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message struct {
				ID    string `json:"id"`
				Model string `json:"model"`
				Usage struct {
					InputTokens              int `json:"input_tokens"`
					OutputTokens             int `json:"output_tokens"`
					CacheReadInputTokens     int `json:"cache_read_input_tokens"`
					CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock struct {
				Type     string          `json:"type"`
				ID       string          `json:"id"`
				Name     string          `json:"name"`
				Text     string          `json:"text"`
				Thinking string          `json:"thinking"`
				Input    json.RawMessage `json:"input"`
			} `json:"content_block"`
			Delta struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				Thinking    string `json:"thinking"`
				PartialJSON string `json:"partial_json"`
			} `json:"delta"`
			Usage struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal([]byte(data), &ev) != nil {
			continue
		}

		switch ev.Type {
		case "message_start":
			if ev.Message.Model != "" {
				emit(StreamEvent{Kind: EventModel, Model: ev.Message.Model})
			}
			if ev.Message.ID != "" {
				emit(StreamEvent{Kind: EventResponseID, ResponseID: ev.Message.ID})
			}
			totalUsage.InputTokens += ev.Message.Usage.InputTokens
			totalUsage.OutputTokens = ev.Message.Usage.OutputTokens
			totalUsage.CacheReadTokens += ev.Message.Usage.CacheReadInputTokens
			totalUsage.CacheWriteTokens += ev.Message.Usage.CacheCreationInputTokens

		case "content_block_start":
			st := &anthropicBlockState{
				blockType: ev.ContentBlock.Type,
				toolID:    ev.ContentBlock.ID,
				toolName:  ev.ContentBlock.Name,
			}
			if len(ev.ContentBlock.Input) > 0 && string(ev.ContentBlock.Input) != "{}" {
				st.jsonBuf.Write(ev.ContentBlock.Input)
			}
			blocks[ev.Index] = st
			if ev.ContentBlock.Type == "text" && ev.ContentBlock.Text != "" {
				emit(StreamEvent{Kind: EventTextDelta, Text: ev.ContentBlock.Text})
			} else if ev.ContentBlock.Type == "thinking" && ev.ContentBlock.Thinking != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: ev.ContentBlock.Thinking})
			}

		case "content_block_delta":
			switch ev.Delta.Type {
			case "thinking_delta":
				if ev.Delta.Thinking != "" {
					emit(StreamEvent{Kind: EventThinkingDelta, Text: ev.Delta.Thinking})
				}
			case "text_delta":
				if ev.Delta.Text != "" {
					emit(StreamEvent{Kind: EventTextDelta, Text: ev.Delta.Text})
				}
			case "input_json_delta":
				if st, ok := blocks[ev.Index]; ok {
					st.jsonBuf.WriteString(ev.Delta.PartialJSON)
				}
			}

		case "content_block_stop":
			if st, ok := blocks[ev.Index]; ok && st.blockType == "tool_use" {
				inp := st.jsonBuf.String()
				if inp == "" {
					inp = "{}"
				}
				emit(StreamEvent{
					Kind:      EventToolCall,
					ToolID:    st.toolID,
					ToolName:  st.toolName,
					ToolInput: inp,
				})
			}

		case "message_delta":
			if ev.Usage.InputTokens > 0 {
				totalUsage.InputTokens = ev.Usage.InputTokens
			}
			if ev.Usage.OutputTokens > 0 {
				totalUsage.OutputTokens = ev.Usage.OutputTokens
			}

		case "error":
			emit(StreamEvent{Kind: EventError, Err: ev.Error.Message})
		}
	}

	emit(StreamEvent{Kind: EventUsage, Usage: totalUsage})
	emit(StreamEvent{Kind: EventDone})
	return scanner.Err()
}

// ParseAnthropicJSON parses a non-streaming /v1/messages JSON response.
func ParseAnthropicJSON(body []byte, emit func(StreamEvent)) {
	var resp struct {
		ID      string          `json:"id"`
		Model   string          `json:"model"`
		Content json.RawMessage `json:"content"`
		Usage   struct {
			InputTokens              int `json:"input_tokens"`
			OutputTokens             int `json:"output_tokens"`
			CacheReadInputTokens     int `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
		} `json:"usage"`
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &resp) != nil {
		emit(StreamEvent{Kind: EventDone})
		return
	}
	if resp.Error.Message != "" {
		emit(StreamEvent{Kind: EventError, Err: resp.Error.Message})
		emit(StreamEvent{Kind: EventDone})
		return
	}
	if resp.Model != "" {
		emit(StreamEvent{Kind: EventModel, Model: resp.Model})
	}
	if resp.ID != "" {
		emit(StreamEvent{Kind: EventResponseID, ResponseID: resp.ID})
	}
	for _, p := range parseAnthropicContentParts(resp.Content) {
		switch p.Kind {
		case PartThinking:
			emit(StreamEvent{Kind: EventThinkingDelta, Text: p.Text})
		case PartText:
			emit(StreamEvent{Kind: EventTextDelta, Text: p.Text})
		case PartToolCall:
			emit(StreamEvent{Kind: EventToolCall, ToolID: p.ToolID, ToolName: p.ToolName, ToolInput: p.ToolInput})
		}
	}
	emit(StreamEvent{
		Kind: EventUsage,
		Usage: Usage{
			InputTokens:      resp.Usage.InputTokens,
			OutputTokens:     resp.Usage.OutputTokens,
			CacheReadTokens:  resp.Usage.CacheReadInputTokens,
			CacheWriteTokens: resp.Usage.CacheCreationInputTokens,
		},
	})
	emit(StreamEvent{Kind: EventDone})
}
