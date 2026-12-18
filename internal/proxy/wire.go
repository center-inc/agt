package proxy

import (
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxWireEvents      = 250
	maxWireReqBodyLen  = 128 * 1024
	maxWireRespBodyLen = 32 * 1024
)

// WireEvent records a single connection or HTTP exchange observed by the MITM proxy.
type WireEvent struct {
	ID                  uint64            `json:"id"`
	Time                time.Time         `json:"time"`
	DurationMs          int64             `json:"duration_ms,omitempty"`
	Kind                string            `json:"kind"`  // "mitm", "passthrough", "http"
	State               string            `json:"state"` // "in_flight", "paused", "done", "error"
	SessionID           string            `json:"session_id,omitempty"`
	SessionLabel        string            `json:"session_label,omitempty"`
	Provider            string            `json:"provider,omitempty"`
	EndpointKind        string            `json:"endpoint_kind,omitempty"`
	Model               string            `json:"model,omitempty"`
	PID                 int               `json:"pid,omitempty"`
	Process             string            `json:"process,omitempty"`
	Method              string            `json:"method,omitempty"`
	Host                string            `json:"host"`
	Path                string            `json:"path,omitempty"`
	Stream              bool              `json:"stream,omitempty"`
	Status              int               `json:"status,omitempty"`
	ReqBytes            int               `json:"req_bytes,omitempty"`
	RespBytes           int               `json:"resp_bytes,omitempty"`
	Patched             bool              `json:"patched,omitempty"`
	PatchModel          string            `json:"patch_model,omitempty"`
	PatchSystemLen      int               `json:"patch_system_len,omitempty"`
	PatchRevealThinking bool              `json:"patch_reveal_thinking,omitempty"`
	ConfigIn            string            `json:"config_in,omitempty"`
	ConfigOut           string            `json:"config_out,omitempty"`
	ReqHeaders          map[string]string `json:"req_headers,omitempty"`
	RespHeaders         map[string]string `json:"resp_headers,omitempty"`
	ReqBody             string            `json:"req_body,omitempty"`
	PatchedBody         string            `json:"patched_body,omitempty"`
	RespPreview         string            `json:"resp_preview,omitempty"`
	Error               string            `json:"error,omitempty"`
}

// WireStats summarizes cumulative proxy interception vs passthrough counts.
type WireStats struct {
	TotalMITM        uint64   `json:"total_mitm"`
	TotalPassthrough uint64   `json:"total_passthrough"`
	TotalHTTP        uint64   `json:"total_http"`
	TotalPatched     uint64   `json:"total_patched"`
	InFlight         int      `json:"in_flight"`
	MITMHosts        []string `json:"mitm_hosts,omitempty"`
}

// WireLog keeps a bounded ring buffer of recent proxy traffic and notifies live subscribers.
type WireLog struct {
	seq atomic.Uint64

	mu               sync.RWMutex
	events           []WireEvent
	mitmHosts        []string
	totalMITM        uint64
	totalPassthrough uint64
	totalHTTP        uint64
	totalPatched     uint64

	subMu sync.Mutex
	subs  map[uint64]chan WireEvent
	subID uint64
}

func NewWireLog(mitmHosts []string) *WireLog {
	hosts := append([]string(nil), mitmHosts...)
	sort.Strings(hosts)
	return &WireLog{
		mitmHosts: hosts,
		subs:      make(map[uint64]chan WireEvent),
	}
}

func (w *WireLog) Record(ev WireEvent) uint64 {
	if w == nil {
		return 0
	}
	ev.ID = w.seq.Add(1)
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}
	ev.ReqBody = truncateWireBody(ev.ReqBody, maxWireReqBodyLen)
	ev.PatchedBody = truncateWireBody(ev.PatchedBody, maxWireReqBodyLen)
	ev.RespPreview = truncateWireBody(ev.RespPreview, maxWireRespBodyLen)

	w.mu.Lock()
	switch ev.Kind {
	case "mitm":
		w.totalMITM++
	case "passthrough":
		w.totalPassthrough++
	case "http":
		w.totalHTTP++
	}
	if ev.Patched {
		w.totalPatched++
	}
	if len(w.events) >= maxWireEvents {
		copy(w.events, w.events[1:])
		w.events[len(w.events)-1] = ev
	} else {
		w.events = append(w.events, ev)
	}
	w.mu.Unlock()

	w.broadcast(ev)
	return ev.ID
}

func (w *WireLog) Update(id uint64, fn func(*WireEvent)) {
	if w == nil || id == 0 {
		return
	}
	var updated WireEvent
	found := false

	w.mu.Lock()
	for i := len(w.events) - 1; i >= 0; i-- {
		if w.events[i].ID == id {
			wasPatched := w.events[i].Patched
			fn(&w.events[i])
			w.events[i].ReqBody = truncateWireBody(w.events[i].ReqBody, maxWireReqBodyLen)
			w.events[i].PatchedBody = truncateWireBody(w.events[i].PatchedBody, maxWireReqBodyLen)
			w.events[i].RespPreview = truncateWireBody(w.events[i].RespPreview, maxWireRespBodyLen)
			if !wasPatched && w.events[i].Patched {
				w.totalPatched++
			}
			updated = w.events[i]
			found = true
			break
		}
	}
	w.mu.Unlock()

	if found {
		w.broadcast(updated)
	}
}

func (w *WireLog) Snapshot(limit int) ([]WireEvent, WireStats) {
	if w == nil {
		return nil, WireStats{}
	}
	w.mu.RLock()
	defer w.mu.RUnlock()

	inFlight := 0
	for i := range w.events {
		if w.events[i].State == "in_flight" || w.events[i].State == "paused" {
			inFlight++
		}
	}

	start := 0
	if limit > 0 && len(w.events) > limit {
		start = len(w.events) - limit
	}
	out := make([]WireEvent, len(w.events)-start)
	copy(out, w.events[start:])

	stats := WireStats{
		TotalMITM:        w.totalMITM,
		TotalPassthrough: w.totalPassthrough,
		TotalHTTP:        w.totalHTTP,
		TotalPatched:     w.totalPatched,
		InFlight:         inFlight,
		MITMHosts:        append([]string(nil), w.mitmHosts...),
	}
	return out, stats
}

func (w *WireLog) Subscribe(backlog int) ([]WireEvent, <-chan WireEvent, func()) {
	if w == nil {
		ch := make(chan WireEvent)
		close(ch)
		return nil, ch, func() {}
	}
	var initial []WireEvent
	if backlog > 0 {
		initial, _ = w.Snapshot(backlog)
	}

	ch := make(chan WireEvent, 128)
	w.subMu.Lock()
	w.subID++
	id := w.subID
	w.subs[id] = ch
	w.subMu.Unlock()

	unsub := func() {
		w.subMu.Lock()
		if existing, ok := w.subs[id]; ok {
			delete(w.subs, id)
			close(existing)
		}
		w.subMu.Unlock()
	}
	return initial, ch, unsub
}

func (w *WireLog) Close() {
	if w == nil {
		return
	}
	w.subMu.Lock()
	for id, ch := range w.subs {
		delete(w.subs, id)
		close(ch)
	}
	w.subMu.Unlock()
}

func (w *WireLog) broadcast(ev WireEvent) {
	w.subMu.Lock()
	for _, ch := range w.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	w.subMu.Unlock()
}

func truncateWireBody(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "\n... [truncated]"
}

// RedactHeaders returns a flat header map with credentials, API keys, and cookies scrubbed.
func RedactHeaders(h http.Header) map[string]string {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string]string, len(h))
	for k, vals := range h {
		if isSensitiveHeader(k) {
			out[k] = "[REDACTED]"
			continue
		}
		out[k] = strings.Join(vals, ", ")
	}
	return out
}

func isSensitiveHeader(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "authorization", "proxy-authorization", "cookie", "set-cookie",
		"x-api-key", "api-key", "x-goog-api-key", "x-auth-token", "x-access-token":
		return true
	}
	for _, needle := range []string{"auth", "secret", "token", "key", "cookie", "credential", "password"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}
