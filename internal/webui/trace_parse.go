//go:build darwin

package webui

import (
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/center-inc/agt/internal/providers"
	"github.com/center-inc/agt/internal/proxy"
)

// TraceEntry is one parsed line from a session's `trace` file.
type TraceEntry struct {
	Time   string            `json:"time"`
	Kind   string            `json:"kind"`
	Fields map[string]string `json:"fields,omitempty"`
	Detail string            `json:"detail,omitempty"`
	Raw    string            `json:"raw"`
}

// ParseTraceLines parses lines of the form `<RFC3339Nano> <KIND> <rest>`.
func ParseTraceLines(raw string) []TraceEntry {
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return nil
	}
	out := make([]TraceEntry, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		ts, rest, ok := strings.Cut(line, " ")
		if !ok {
			out = append(out, TraceEntry{Kind: "RAW", Detail: line, Raw: line})
			continue
		}
		kind, tail, _ := strings.Cut(strings.TrimSpace(rest), " ")
		fields := parseKVFields(tail)
		out = append(out, TraceEntry{
			Time:   ts,
			Kind:   kind,
			Fields: fields,
			Detail: tail,
			Raw:    line,
		})
	}
	return out
}

// parseKVFields extracts key=value tokens (including quoted values) from trace lines.
func parseKVFields(s string) map[string]string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	out := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && s[i] == ' ' {
			i++
		}
		if i >= n {
			break
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq <= 0 {
			break
		}
		key := s[i : i+eq]
		if strings.ContainsAny(key, " \t") {
			break
		}
		i += eq + 1
		if i >= n {
			out[key] = ""
			break
		}
		// Special-case `input=` or `err=` which consume the rest of the line when unquoted.
		if (key == "input" || key == "err") && s[i] != '"' {
			out[key] = s[i:]
			break
		}
		if s[i] == '"' {
			end := i + 1
			for end < n {
				if s[end] == '\\' && end+1 < n {
					end += 2
					continue
				}
				if s[end] == '"' {
					end++
					break
				}
				end++
			}
			rawQ := s[i:end]
			if uq, err := strconv.Unquote(rawQ); err == nil {
				out[key] = uq
			} else {
				out[key] = strings.Trim(rawQ, `"`)
			}
			i = end
			continue
		}
		sp := strings.IndexByte(s[i:], ' ')
		if sp < 0 {
			out[key] = s[i:]
			break
		}
		out[key] = s[i : i+sp]
		i += sp + 1
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ContextSnapshot is the parsed view of a session's `context` JSONL file.
type ContextSnapshot struct {
	System   string           `json:"system,omitempty"`
	Messages []ContextMessage `json:"messages"`
}

type ContextMessage struct {
	Index int              `json:"index"`
	Role  string           `json:"role"`
	Parts []providers.Part `json:"parts"`
}

// ParseContextJSONL parses a session's `context` JSONL snapshot.
func ParseContextJSONL(raw []byte) ContextSnapshot {
	var snap ContextSnapshot
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var doc struct {
			Index int              `json:"index"`
			Role  string           `json:"role"`
			Text  string           `json:"text"`
			Parts []providers.Part `json:"parts"`
		}
		if json.Unmarshal([]byte(line), &doc) != nil {
			continue
		}
		if doc.Role == "system" && len(doc.Parts) == 0 && doc.Text != "" {
			snap.System = doc.Text
			continue
		}
		snap.Messages = append(snap.Messages, ContextMessage{
			Index: doc.Index,
			Role:  doc.Role,
			Parts: doc.Parts,
		})
	}
	return snap
}

// SynthesizeWireEvents builds WireEvents from parsed trace files when connected to a
// daemon that predates `/v1/wire` (or against a remote NFS mount without a control socket).
func SynthesizeWireEvents(sessions []AgentDTO, traces map[string]string) ([]proxy.WireEvent, proxy.WireStats) {
	var events []proxy.WireEvent
	var stats proxy.WireStats

	for _, a := range sessions {
		raw := traces[a.ID]
		if raw == "" {
			continue
		}
		entries := ParseTraceLines(raw)
		var cur *proxy.WireEvent
		flush := func() {
			if cur != nil {
				events = append(events, *cur)
				cur = nil
			}
		}
		for _, e := range entries {
			ts, _ := time.Parse(time.RFC3339Nano, e.Time)
			switch e.Kind {
			case "REQ":
				flush()
				pid, _ := strconv.Atoi(e.Fields["pid"])
				stream := e.Fields["stream"] == "true"
				ev := proxy.WireEvent{
					Time:         ts,
					Kind:         "mitm",
					State:        "done",
					SessionID:    a.ID,
					SessionLabel: a.Label,
					Provider:     a.Provider,
					Model:        e.Fields["model"],
					PID:          pid,
					Process:      e.Fields["proc"],
					Method:       e.Fields["method"],
					Host:         e.Fields["host"],
					Path:         e.Fields["uri"],
					Stream:       stream,
				}
				cur = &ev
				stats.TotalMITM++
			case "PATCH":
				if cur != nil {
					changed := e.Fields["changed_body"] == "true"
					cur.Patched = changed
					cur.PatchModel = e.Fields["model"]
					cur.PatchSystemLen, _ = strconv.Atoi(e.Fields["system_len"])
					cur.PatchRevealThinking = e.Fields["reveal_thinking"] == "true"
					cur.ConfigIn = e.Fields["cfg_in"]
					cur.ConfigOut = e.Fields["cfg_out"]
					if changed {
						stats.TotalPatched++
					}
				}
			case "HOLD":
				if cur != nil {
					cur.State = "paused"
				}
			case "RESP":
				if cur != nil {
					cur.Status, _ = strconv.Atoi(e.Fields["status"])
					cur.DurationMs, _ = strconv.ParseInt(e.Fields["dur_ms"], 10, 64)
					cur.RespBytes, _ = strconv.Atoi(e.Fields["bytes"])
					errStr := e.Fields["err"]
					if errStr != "" && errStr != "<nil>" {
						cur.State = "error"
						cur.Error = errStr
					} else if cur.Status >= 400 {
						cur.State = "error"
					} else {
						cur.State = "done"
					}
					flush()
				}
			case "UPSTREAM_ERR", "ERROR":
				if cur != nil {
					cur.State = "error"
					cur.Error = e.Detail
					if strings.HasPrefix(e.Detail, "HTTP ") {
						codeStr, _, _ := strings.Cut(strings.TrimPrefix(e.Detail, "HTTP "), ":")
						if code, err := strconv.Atoi(strings.TrimSpace(codeStr)); err == nil && code >= 100 {
							cur.Status = code
						}
					}
					flush()
				}
			}
		}
		flush()
	}

	sort.Slice(events, func(i, j int) bool {
		return events[i].Time.Before(events[j].Time)
	})
	for i := range events {
		events[i].ID = uint64(i + 1)
	}
	return events, stats
}
