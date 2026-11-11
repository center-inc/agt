package session

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/center-inc/agt/internal/providers"
)

// RenderContextXML formats a session's system prompt and structured messages as valid XML (chat.xml).
func RenderContextXML(
	id, provider, model, slug, state, systemPrompt string,
	turns int,
	messages []providers.Message,
) []byte {
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	fmt.Fprintf(
		&buf,
		`<conversation id="%s" provider="%s" model="%s" slug="%s" state="%s" turns="%d">`+"\n",
		sanitizeXMLAttr(id),
		sanitizeXMLAttr(provider),
		sanitizeXMLAttr(model),
		sanitizeXMLAttr(slug),
		sanitizeXMLAttr(state),
		turns,
	)

	if strings.TrimSpace(systemPrompt) != "" {
		buf.WriteString("  <system>")
		writeEscapedXML(&buf, systemPrompt)
		buf.WriteString("</system>\n")
	}

	for idx, msg := range messages {
		fmt.Fprintf(&buf, "  <message index=\"%d\" role=\"%s\">\n", idx, sanitizeXMLAttr(msg.Role))
		for _, part := range msg.Parts {
			switch part.Kind {
			case providers.PartThinking:
				buf.WriteString("    <thinking>")
				writeEscapedXML(&buf, part.Text)
				buf.WriteString("</thinking>\n")
			case providers.PartToolCall:
				fmt.Fprintf(
					&buf,
					"    <tool-call id=\"%s\" name=\"%s\">",
					sanitizeXMLAttr(part.ToolID),
					sanitizeXMLAttr(part.ToolName),
				)
				writeEscapedXML(&buf, part.ToolInput)
				buf.WriteString("</tool-call>\n")
			case providers.PartToolResult:
				fmt.Fprintf(
					&buf,
					"    <tool-result tool-id=\"%s\" is-error=\"%t\">",
					sanitizeXMLAttr(part.ToolID),
					part.IsError,
				)
				writeEscapedXML(&buf, part.ToolOutput)
				buf.WriteString("</tool-result>\n")
			default:
				buf.WriteString("    <text>")
				writeEscapedXML(&buf, part.Text)
				buf.WriteString("</text>\n")
			}
		}
		buf.WriteString("  </message>\n")
	}

	buf.WriteString("</conversation>\n")
	return buf.Bytes()
}

// RenderContextJSONL formats a session's system prompt and messages as newline-delimited JSON.
func RenderContextJSONL(systemPrompt string, messages []providers.Message) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)

	if strings.TrimSpace(systemPrompt) != "" {
		_ = enc.Encode(map[string]any{
			"role": "system",
			"text": systemPrompt,
		})
	}
	for idx, m := range messages {
		_ = enc.Encode(map[string]any{
			"index": idx,
			"role":  m.Role,
			"parts": m.Parts,
		})
	}
	return buf.Bytes()
}

func writeEscapedXML(buf *bytes.Buffer, s string) {
	_ = xml.EscapeText(buf, []byte(stripIllegalXMLRunes(s)))
}

// sanitizeXMLAttr escapes s for a double-quoted XML attribute value
// (xml.EscapeText already escapes '"' as &#34;).
func sanitizeXMLAttr(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(stripIllegalXMLRunes(s)))
	return b.String()
}

// stripIllegalXMLRunes strips control characters disallowed by XML 1.0 (e.g. ANSI ESC 0x1B)
// so xml.Unmarshal always succeeds even when tool outputs include terminal color codes.
func stripIllegalXMLRunes(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, width := utf8.DecodeRuneInString(s[i:])
		i += width
		if r == utf8.RuneError && width == 1 {
			continue
		}
		if r == 0x09 || r == 0x0A || r == 0x0D ||
			(r >= 0x20 && r <= 0xD7FF) ||
			(r >= 0xE000 && r <= 0xFFFD) ||
			(r >= 0x10000 && r <= 0x10FFFF) {
			b.WriteRune(r)
		}
	}
	return b.String()
}
