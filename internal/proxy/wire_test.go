package proxy

import (
	"net/http"
	"testing"
	"time"
)

func TestRedactHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("Authorization", "Bearer sk-secret-123")
	h.Set("X-Api-Key", "sk-ant-secret")
	h.Set("X-Goog-Api-Key", "AIza-secret")
	h.Set("Cookie", "sid=abc")
	h.Set("Content-Type", "application/json")
	h.Set("Anthropic-Version", "2023-06-01")
	h.Set("User-Agent", "claude-code/2.1")

	got := RedactHeaders(h)
	for _, secret := range []string{"Authorization", "X-Api-Key", "X-Goog-Api-Key", "Cookie"} {
		if got[secret] != "[REDACTED]" {
			t.Errorf("header %s = %q, want [REDACTED]", secret, got[secret])
		}
	}
	if got["Content-Type"] != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got["Content-Type"])
	}
	if got["User-Agent"] != "claude-code/2.1" {
		t.Errorf("User-Agent = %q, want claude-code/2.1", got["User-Agent"])
	}
}

func TestWireLogRecordUpdateSubscribe(t *testing.T) {
	wl := NewWireLog([]string{"api.openai.com", "api.anthropic.com"})
	defer wl.Close()

	backlog, ch, unsub := wl.Subscribe(10)
	defer unsub()
	if len(backlog) != 0 {
		t.Fatalf("initial backlog = %d, want 0", len(backlog))
	}

	id := wl.Record(WireEvent{
		Kind:   "mitm",
		State:  "in_flight",
		Host:   "api.anthropic.com",
		Method: "POST",
		Path:   "/v1/messages",
	})
	select {
	case ev := <-ch:
		if ev.ID != id || ev.State != "in_flight" {
			t.Fatalf("got %+v, want id=%d state=in_flight", ev, id)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for recorded wire event")
	}

	wl.Update(id, func(ev *WireEvent) {
		ev.State = "done"
		ev.Status = 200
		ev.Patched = true
		ev.DurationMs = 420
	})
	select {
	case ev := <-ch:
		if ev.ID != id || ev.State != "done" || ev.Status != 200 || !ev.Patched {
			t.Fatalf("got updated %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for updated wire event")
	}

	wl.Record(WireEvent{
		Kind:   "passthrough",
		State:  "done",
		Method: "CONNECT",
		Host:   "github.com:443",
	})

	events, stats := wl.Snapshot(10)
	if len(events) != 2 {
		t.Fatalf("len(events) = %d, want 2", len(events))
	}
	if stats.TotalMITM != 1 || stats.TotalPassthrough != 1 || stats.TotalPatched != 1 || stats.InFlight != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
