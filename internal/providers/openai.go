package providers

import (
	"bufio"
	"encoding/json"
	"io"
	"sort"
	"strings"
)

func ParseOpenAIRequest(endpointKind string, body []byte, sessionHeader string) (*ParsedRequest, error) {
	if endpointKind == "openai_responses" {
		return parseOpenAIResponsesRequest(body, sessionHeader)
	}
	var payload struct {
		Model     string `json:"model"`
		Stream    bool   `json:"stream"`
		MaxTokens int    `json:"max_tokens"`
		Messages  []struct {
			Role       string          `json:"role"`
			Content    json.RawMessage `json:"content"`
			ToolCallID string          `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	req := &ParsedRequest{
		Provider:     ProviderOpenAI,
		EndpointKind: "openai_chat",
		Model:        payload.Model,
		Stream:       payload.Stream,
		MaxTokens:    payload.MaxTokens,
		SessionHint:  strings.TrimSpace(sessionHeader),
	}

	var sysParts []string
	for _, m := range payload.Messages {
		txt := extractOpenAIContentText(m.Content)
		if m.Role == "system" || m.Role == "developer" {
			if txt != "" {
				sysParts = append(sysParts, txt)
			}
			continue
		}
		var parts []Part
		if m.Role == "tool" {
			parts = append(parts, Part{
				Kind:       PartToolResult,
				ToolID:     m.ToolCallID,
				ToolOutput: txt,
			})
		} else {
			if txt != "" {
				parts = append(parts, Part{Kind: PartText, Text: txt})
			}
			for _, tc := range m.ToolCalls {
				parts = append(parts, Part{
					Kind:      PartToolCall,
					ToolID:    tc.ID,
					ToolName:  tc.Function.Name,
					ToolInput: tc.Function.Arguments,
				})
			}
		}
		req.Messages = append(req.Messages, Message{Role: m.Role, Parts: parts})
	}
	req.SystemPrompt = strings.Join(sysParts, "\n")
	return req, nil
}

func parseOpenAIResponsesRequest(body []byte, sessionHeader string) (*ParsedRequest, error) {
	var payload struct {
		Model              string          `json:"model"`
		Stream             bool            `json:"stream"`
		Instructions       string          `json:"instructions"`
		PreviousResponseID string          `json:"previous_response_id"`
		Conversation       json.RawMessage `json:"conversation"`
		Input              json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	hint := strings.TrimSpace(sessionHeader)
	if hint == "" && len(payload.Conversation) > 0 {
		var convStr string
		if json.Unmarshal(payload.Conversation, &convStr) == nil && convStr != "" {
			hint = convStr
		} else {
			var convObj struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(payload.Conversation, &convObj) == nil && convObj.ID != "" {
				hint = convObj.ID
			}
		}
	}

	req := &ParsedRequest{
		Provider:           ProviderOpenAI,
		EndpointKind:       "openai_responses",
		Model:              payload.Model,
		Stream:             payload.Stream,
		SystemPrompt:       payload.Instructions,
		SessionHint:        hint,
		PreviousResponseID: payload.PreviousResponseID,
	}

	var inputStr string
	if json.Unmarshal(payload.Input, &inputStr) == nil && inputStr != "" {
		req.Messages = append(req.Messages, Message{
			Role:  "user",
			Parts: []Part{{Kind: PartText, Text: inputStr}},
		})
		return req, nil
	}

	var items []struct {
		Type    string          `json:"type"`
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
		CallID  string          `json:"call_id"`
		Name    string          `json:"name"`
		Args    string          `json:"arguments"`
		Output  string          `json:"output"`
	}
	if json.Unmarshal(payload.Input, &items) == nil {
		for _, it := range items {
			switch {
			case it.Type == "function_call":
				req.Messages = append(req.Messages, Message{
					Role:  "assistant",
					Parts: []Part{{Kind: PartToolCall, ToolID: it.CallID, ToolName: it.Name, ToolInput: it.Args}},
				})
			case it.Type == "function_call_output":
				req.Messages = append(req.Messages, Message{
					Role:  "tool",
					Parts: []Part{{Kind: PartToolResult, ToolID: it.CallID, ToolOutput: it.Output}},
				})
			case it.Role != "":
				txt := extractOpenAIContentText(it.Content)
				if it.Role == "system" || it.Role == "developer" {
					if req.SystemPrompt == "" {
						req.SystemPrompt = txt
					}
				} else if txt != "" {
					req.Messages = append(req.Messages, Message{
						Role:  it.Role,
						Parts: []Part{{Kind: PartText, Text: txt}},
					})
				}
			}
		}
	}
	return req, nil
}

func extractOpenAIContentText(raw json.RawMessage) string {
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
		for _, a := range arr {
			if a.Text != "" {
				parts = append(parts, a.Text)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

type openAIToolAcc struct {
	id   string
	name string
	args strings.Builder
}

// ParseOpenAIStream parses both /v1/chat/completions and /v1/responses SSE streams.
func ParseOpenAIStream(endpointKind string, r io.Reader, emit func(StreamEvent)) error {
	if endpointKind == "openai_responses" {
		return parseOpenAIResponsesStream(r, emit)
	}

	toolCalls := make(map[int]*openAIToolAcc)
	var finalUsage Usage
	var lastModel, lastID string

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

		var chunk struct {
			ID      string `json:"id"`
			Model   string `json:"model"`
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
					Reasoning        string `json:"reasoning"`
					ToolCalls        []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage struct {
				PromptTokens            int `json:"prompt_tokens"`
				CompletionTokens        int `json:"completion_tokens"`
				CompletionTokensDetails struct {
					ReasoningTokens int `json:"reasoning_tokens"`
				} `json:"completion_tokens_details"`
			} `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &chunk) != nil {
			continue
		}
		if chunk.Model != "" && chunk.Model != lastModel {
			lastModel = chunk.Model
			emit(StreamEvent{Kind: EventModel, Model: chunk.Model})
		}
		if chunk.ID != "" && chunk.ID != lastID {
			lastID = chunk.ID
			emit(StreamEvent{Kind: EventResponseID, ResponseID: chunk.ID})
		}
		for _, c := range chunk.Choices {
			if c.Delta.ReasoningContent != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: c.Delta.ReasoningContent})
			} else if c.Delta.Reasoning != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: c.Delta.Reasoning})
			}
			if c.Delta.Content != "" {
				emit(StreamEvent{Kind: EventTextDelta, Text: c.Delta.Content})
			}
			for _, tc := range c.Delta.ToolCalls {
				acc, ok := toolCalls[tc.Index]
				if !ok {
					acc = &openAIToolAcc{}
					toolCalls[tc.Index] = acc
				}
				if tc.ID != "" {
					acc.id = tc.ID
				}
				if tc.Function.Name != "" {
					acc.name = tc.Function.Name
				}
				acc.args.WriteString(tc.Function.Arguments)
			}
		}
		if chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0 {
			finalUsage.InputTokens = chunk.Usage.PromptTokens
			finalUsage.OutputTokens = chunk.Usage.CompletionTokens
			finalUsage.ReasoningTokens = chunk.Usage.CompletionTokensDetails.ReasoningTokens
		}
	}

	indices := make([]int, 0, len(toolCalls))
	for idx := range toolCalls {
		indices = append(indices, idx)
	}
	sort.Ints(indices)
	for _, idx := range indices {
		acc := toolCalls[idx]
		emit(StreamEvent{
			Kind:      EventToolCall,
			ToolID:    acc.id,
			ToolName:  acc.name,
			ToolInput: acc.args.String(),
		})
	}
	emit(StreamEvent{Kind: EventUsage, Usage: finalUsage})
	emit(StreamEvent{Kind: EventDone})
	return scanner.Err()
}

func parseOpenAIResponsesStream(r io.Reader, emit func(StreamEvent)) error {
	var finalUsage Usage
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
			Type     string `json:"type"`
			Delta    string `json:"delta"`
			Response struct {
				ID    string `json:"id"`
				Model string `json:"model"`
				Usage struct {
					InputTokens         int `json:"input_tokens"`
					OutputTokens        int `json:"output_tokens"`
					OutputTokensDetails struct {
						ReasoningTokens int `json:"reasoning_tokens"`
					} `json:"output_tokens_details"`
				} `json:"usage"`
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"response"`
			Item struct {
				Type      string `json:"type"`
				CallID    string `json:"call_id"`
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"item"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal([]byte(data), &ev) != nil {
			continue
		}

		switch ev.Type {
		case "response.created":
			if ev.Response.ID != "" {
				emit(StreamEvent{Kind: EventResponseID, ResponseID: ev.Response.ID})
			}
			if ev.Response.Model != "" {
				emit(StreamEvent{Kind: EventModel, Model: ev.Response.Model})
			}
		case "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
			if ev.Delta != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: ev.Delta})
			}
		case "response.output_text.delta":
			if ev.Delta != "" {
				emit(StreamEvent{Kind: EventTextDelta, Text: ev.Delta})
			}
		case "response.output_item.done":
			if ev.Item.Type == "function_call" {
				emit(StreamEvent{
					Kind:      EventToolCall,
					ToolID:    ev.Item.CallID,
					ToolName:  ev.Item.Name,
					ToolInput: ev.Item.Arguments,
				})
			}
		case "response.completed":
			if ev.Response.ID != "" {
				emit(StreamEvent{Kind: EventResponseID, ResponseID: ev.Response.ID})
			}
			finalUsage.InputTokens = ev.Response.Usage.InputTokens
			finalUsage.OutputTokens = ev.Response.Usage.OutputTokens
			finalUsage.ReasoningTokens = ev.Response.Usage.OutputTokensDetails.ReasoningTokens
		case "error", "response.failed":
			msg := ev.Error.Message
			if msg == "" {
				msg = ev.Response.Error.Message // response.failed nests it under response.error
			}
			if msg == "" && ev.Type == "response.failed" {
				msg = "response failed"
			}
			if msg != "" {
				emit(StreamEvent{Kind: EventError, Err: msg})
			}
		}
	}

	emit(StreamEvent{Kind: EventUsage, Usage: finalUsage})
	emit(StreamEvent{Kind: EventDone})
	return scanner.Err()
}

// ParseOpenAIJSON parses non-streaming OpenAI Chat Completions or Responses JSON bodies.
func ParseOpenAIJSON(endpointKind string, body []byte, emit func(StreamEvent)) {
	if endpointKind == "openai_responses" {
		var resp struct {
			ID     string `json:"id"`
			Model  string `json:"model"`
			Output []struct {
				Type    string `json:"type"`
				CallID  string `json:"call_id"`
				Name    string `json:"name"`
				Args    string `json:"arguments"`
				Summary []struct {
					Text string `json:"text"`
				} `json:"summary"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"output"`
			Usage struct {
				InputTokens         int `json:"input_tokens"`
				OutputTokens        int `json:"output_tokens"`
				OutputTokensDetails struct {
					ReasoningTokens int `json:"reasoning_tokens"`
				} `json:"output_tokens_details"`
			} `json:"usage"`
		}
		if json.Unmarshal(body, &resp) == nil {
			if resp.ID != "" {
				emit(StreamEvent{Kind: EventResponseID, ResponseID: resp.ID})
			}
			if resp.Model != "" {
				emit(StreamEvent{Kind: EventModel, Model: resp.Model})
			}
			for _, item := range resp.Output {
				switch item.Type {
				case "reasoning":
					for _, s := range item.Summary {
						if s.Text != "" {
							emit(StreamEvent{Kind: EventThinkingDelta, Text: s.Text})
						}
					}
				case "message":
					for _, c := range item.Content {
						if c.Text != "" {
							emit(StreamEvent{Kind: EventTextDelta, Text: c.Text})
						}
					}
				case "function_call":
					emit(StreamEvent{Kind: EventToolCall, ToolID: item.CallID, ToolName: item.Name, ToolInput: item.Args})
				}
			}
			emit(StreamEvent{Kind: EventUsage, Usage: Usage{
				InputTokens:     resp.Usage.InputTokens,
				OutputTokens:    resp.Usage.OutputTokens,
				ReasoningTokens: resp.Usage.OutputTokensDetails.ReasoningTokens,
			}})
		}
		emit(StreamEvent{Kind: EventDone})
		return
	}

	var chat struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &chat) == nil {
		if chat.ID != "" {
			emit(StreamEvent{Kind: EventResponseID, ResponseID: chat.ID})
		}
		if chat.Model != "" {
			emit(StreamEvent{Kind: EventModel, Model: chat.Model})
		}
		for _, c := range chat.Choices {
			if c.Message.ReasoningContent != "" {
				emit(StreamEvent{Kind: EventThinkingDelta, Text: c.Message.ReasoningContent})
			}
			if c.Message.Content != "" {
				emit(StreamEvent{Kind: EventTextDelta, Text: c.Message.Content})
			}
			for _, tc := range c.Message.ToolCalls {
				emit(StreamEvent{Kind: EventToolCall, ToolID: tc.ID, ToolName: tc.Function.Name, ToolInput: tc.Function.Arguments})
			}
		}
		emit(StreamEvent{Kind: EventUsage, Usage: Usage{
			InputTokens:  chat.Usage.PromptTokens,
			OutputTokens: chat.Usage.CompletionTokens,
		}})
	}
	emit(StreamEvent{Kind: EventDone})
}
