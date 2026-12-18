//go:build darwin

package webui

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseTraceLinesAndSynthesizeWire(t *testing.T) {
	raw := strings.Join([]string{
		`2026-12-17T16:00:00.100Z REQ method=POST host=api.anthropic.com uri=/v1/messages model=claude-sonnet-5-5 pid=1234 proc=claude stream=true`,
		`2026-12-17T16:00:00.105Z PATCH model="" system_len=0 reveal_thinking=true changed_body=true cfg_in=<none> cfg_out=thinking={"display":"summarized"}`,
		`2026-12-17T16:00:01.200Z RESP status=200 dur_ms=1095 err=<nil>`,
	}, "\n")

	entries := ParseTraceLines(raw)
	if len(entries) != 3 {
		t.Fatalf("len(entries) = %d, want 3", len(entries))
	}
	if entries[0].Kind != "REQ" || entries[0].Fields["host"] != "api.anthropic.com" || entries[0].Fields["pid"] != "1234" {
		t.Fatalf("unexpected REQ entry: %+v", entries[0])
	}
	if entries[1].Kind != "PATCH" || entries[1].Fields["changed_body"] != "true" {
		t.Fatalf("unexpected PATCH entry: %+v", entries[1])
	}

	events, stats := SynthesizeWireEvents(
		[]AgentDTO{{ID: "abc123", Label: "claude1", Provider: "claude"}},
		map[string]string{"abc123": raw},
	)
	if len(events) != 1 {
		t.Fatalf("len(events) = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Host != "api.anthropic.com" || ev.Status != 200 || ev.DurationMs != 1095 || !ev.Patched || !ev.PatchRevealThinking {
		t.Fatalf("unexpected synthesized wire event: %+v", ev)
	}
	if stats.TotalMITM != 1 || stats.TotalPatched != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestParseContextJSONL(t *testing.T) {
	raw := `{"role":"system","text":"You are helpful."}
{"index":0,"role":"user","parts":[{"kind":"text","text":"hi"}]}
{"index":1,"role":"assistant","parts":[{"kind":"thinking","text":"hmm"},{"kind":"text","text":"hello"}]}
`
	ctx := ParseContextJSONL([]byte(raw))
	if ctx.System != "You are helpful." {
		t.Fatalf("System = %q", ctx.System)
	}
	if len(ctx.Messages) != 2 || len(ctx.Messages[1].Parts) != 2 {
		t.Fatalf("unexpected messages: %+v", ctx.Messages)
	}
}

func TestServerHTTPAndCtl(t *testing.T) {
	mount := t.TempDir()
	sessDir := filepath.Join(mount, "by-id", "aabbcc112233")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	status := "id: aabbcc112233\nprovider: claude\nslug: demo-aabbcc\naliases: claude1\nsource: mitm\nstate: idle\npaused: false\nmodel: claude-sonnet-5-5\npid: 4242\nprocess: claude\nturns: 2\ninput_tokens: 1200\noutput_tokens: 300\n"
	_ = os.WriteFile(filepath.Join(sessDir, "status"), []byte(status), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "ctl"), []byte("state idle\npaused false\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "thinking"), []byte("step 1\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "io"), []byte("done\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "trace"), []byte("2026-12-17T16:00:00Z REQ method=POST host=api.anthropic.com uri=/v1/messages model=claude-sonnet-5-5 pid=4242 proc=claude stream=true\n2026-12-17T16:00:01Z RESP status=200 dur_ms=500 err=<nil>\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "context"), []byte(`{"role":"system","text":"sys"}`+"\n"+`{"index":0,"role":"user","parts":[{"kind":"text","text":"hello"}]}`+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sessDir, "context.xml"), []byte("<conversation/>"), 0o644)

	srv := NewServer(Config{
		ListenAddr: "127.0.0.1:0",
		MountPoint: mount,
		StateDir:   t.TempDir(),
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// 1. Index HTML
	resp, err := http.Get(srv.URL() + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d", resp.StatusCode)
	}

	// 2. Snapshot
	resp, err = http.Get(srv.URL() + "/api/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	var snap SnapshotResponse
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(snap.Agents) != 1 || snap.Agents[0].Label != "claude1" {
		t.Fatalf("unexpected snapshot agents: %+v", snap.Agents)
	}

	// 3. Session detail
	resp, err = http.Get(srv.URL() + "/api/sessions/aabbcc112233")
	if err != nil {
		t.Fatal(err)
	}
	var detail SessionDetailResponse
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if detail.Context.System != "sys" || len(detail.TraceEntries) != 2 {
		t.Fatalf("unexpected detail: %+v", detail)
	}

	// 4. Reject non-local Origin on POST ctl
	req, _ := http.NewRequest(http.MethodPost, srv.URL()+"/api/sessions/aabbcc112233/ctl", bytes.NewBufferString(`{"command":"pause"}`))
	req.Header.Set("Origin", "https://evil.example")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin POST, got %d", resp.StatusCode)
	}

	// 5. Local POST ctl succeeds
	req, _ = http.NewRequest(http.MethodPost, srv.URL()+"/api/sessions/aabbcc112233/ctl", bytes.NewBufferString(`{"command":"pause"}`))
	req.Header.Set("Origin", srv.URL())
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for local POST ctl, got %d", resp.StatusCode)
	}
	gotCtl, _ := os.ReadFile(filepath.Join(sessDir, "ctl"))
	if strings.TrimSpace(string(gotCtl)) != "pause" {
		t.Fatalf("ctl content = %q, want pause", string(gotCtl))
	}
}
