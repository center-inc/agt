//go:build darwin

package test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/center-inc/agt/internal/daemon"
	"github.com/center-inc/agt/internal/vfs"
)

func TestEndToEndLiveMountedMITMFIFOPipelinesCtlAndPermissions(t *testing.T) {
	baseDir := t.TempDir()
	stateDir := filepath.Join(baseDir, "state")
	mountDir := filepath.Join(baseDir, "agents")

	// Track upstream Anthropic & OpenAI requests
	var (
		anthMu        sync.Mutex
		lastAnthModel string
		lastAnthRaw   []byte

		openAICalls   atomic.Int64
		openAIMu      sync.Mutex
		lastOpenAIMsg string
	)

	mockAnthropic := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var doc map[string]any
		_ = json.Unmarshal(raw, &doc)
		anthMu.Lock()
		lastAnthRaw = raw
		lastAnthModel, _ = doc["model"].(string)
		anthMu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)

		chunks := []string{
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_e2e\",\"model\":\"claude-sonnet-4-20250514\",\"usage\":{\"input_tokens\":100}}}\n\n",
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Step A: inspect auth token validation. \"}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Step B: check race condition in refresh.\"}}\n\n",
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_e2e\",\"name\":\"ReadFile\"}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"auth.go\\\"}\"}}\n\n",
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"Checked auth.go successfully.\"}}\n\n",
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":45}}\n\n",
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
		}
		for i, c := range chunks {
			_, _ = io.WriteString(w, c)
			if fl != nil {
				fl.Flush()
			}
			// Simulate realistic inter-token streaming cadence so multi-chunk tee coalescing is tested!
			if i == 2 || i == 3 {
				time.Sleep(80 * time.Millisecond)
			}
		}
	}))
	mockAnthropic.EnableHTTP2 = true
	mockAnthropic.StartTLS()
	defer mockAnthropic.Close()

	mockOpenAI := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		openAICalls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(raw, &req)
		openAIMu.Lock()
		if len(req.Messages) > 0 {
			lastOpenAIMsg = req.Messages[len(req.Messages)-1].Content
		}
		openAIMu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"chatcmpl-1\",\"model\":\"gpt-4.1\",\"choices\":[{\"delta\":{\"content\":\"Reviewer verdict: CoT looks solid!\"}}]}\n\n")
		if fl != nil {
			fl.Flush()
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if fl != nil {
			fl.Flush()
		}
	}))
	defer mockOpenAI.Close()

	// Build combined cert pool trusting both mock servers + auth.json for headless spawned OpenAI calls.
	pool := mockAnthropic.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs.Clone()
	for _, c := range mockOpenAI.TLS.Certificates {
		if c.Leaf != nil {
			pool.AddCert(c.Leaf)
		}
	}
	pool.AddCert(mockOpenAI.Certificate())

	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		filepath.Join(stateDir, "auth.json"),
		[]byte(`{"openai":"test-openai-key","claude":"test-claude-key"}`),
		0o600,
	); err != nil {
		t.Fatal(err)
	}

	anthAddr := strings.TrimPrefix(mockAnthropic.URL, "https://")
	d, err := daemon.New(daemon.Config{
		StateDir:      stateDir,
		MountPoint:    mountDir,
		ListenAddr:    "127.0.0.1:0",
		RejectSelfPID: true, // real production loop guard; external curl child PID != os.Getpid()!
		OpenAIBaseURL: mockOpenAI.URL,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    pool,
			ServerName: "127.0.0.1",
		},
		HostTargetOverrides: map[string]string{
			"api.anthropic.com:443": anthAddr,
		},
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("daemon.Close: %v", err)
		}
	}()

	proxyURL := "http://" + d.ProxyAddr()
	caPath := d.Authority().CertPath()

	runCurl := func(urlStr, jsonPayload string) error {
		cmd := exec.Command(
			"/usr/bin/curl",
			"-sS", "--fail",
			"--proxy", proxyURL,
			"--cacert", caPath,
			"-H", "Content-Type: application/json",
			"-H", "x-api-key: sk-ant-secret-do-not-log",
			"-d", jsonPayload,
			urlStr,
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("curl failed: %w (%s)", err, string(out))
		}
		return nil
	}

	// --- 1. Turn 1 via real `/usr/bin/curl` through HTTPS MITM proxy ---
	turn1Payload := `{"model":"claude-sonnet-4-20250514","stream":true,"system":[{"type":"text","text":"You are helpful.","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"Audit auth token refresh"}]}`
	if err := runCurl("https://api.anthropic.com/v1/messages?key=SUPER_SECRET_QUERY_KEY", turn1Payload); err != nil {
		t.Fatalf("Turn 1 curl: %v", err)
	}

	// Verify VFS hierarchy: claude1, latest, by-provider/anthropic, trace redaction & curl PID attribution!
	traceBytes, err := os.ReadFile(filepath.Join(mountDir, "claude1", "trace"))
	if err != nil {
		t.Fatalf("read claude1/trace: %v", err)
	}
	traceStr := string(traceBytes)
	if strings.Contains(traceStr, "SUPER_SECRET_QUERY_KEY") || strings.Contains(traceStr, "sk-ant-secret") {
		t.Fatalf("SECRET LEAKED into trace:\n%s", traceStr)
	}
	if !strings.Contains(traceStr, "key=REDACTED") || !strings.Contains(traceStr, "proc=curl") {
		t.Fatalf("expected key=REDACTED and proc=curl in trace, got:\n%s", traceStr)
	}

	// --- 2. Spawn native reviewer via `mkdir by-provider/codex/reviewer` & cross-pipe CoT via `tee`! ---
	if out, err := exec.Command("/bin/mkdir", filepath.Join(mountDir, "by-provider", "codex", "reviewer")).CombinedOutput(); err != nil {
		t.Fatalf("mkdir reviewer failed: %v (%s)", err, string(out))
	}

	cotCaptureFile := filepath.Join(baseDir, "live-cot.log")
	// Start real shell pipeline BEFORE Turn 2 starts:
	// Streams claude1's live CoT simultaneously to `cotCaptureFile` AND `reviewer/io`!
	pipeDone := make(chan error, 1)
	go func() {
		sh := exec.Command(
			"/bin/sh", "-c",
			`/usr/bin/tee "$1" "$2/reviewer/io" < "$2/claude1/thinking.pipe" >/dev/null`,
			"--", cotCaptureFile, mountDir,
		)
		out, err := sh.CombinedOutput()
		if err != nil {
			pipeDone <- fmt.Errorf("%w: %s", err, string(out))
			return
		}
		pipeDone <- nil
	}()

	time.Sleep(80 * time.Millisecond)

	// Fire Turn 2 on claude1 (stitches onto Turn 1!)
	turn2Payload := `{"model":"claude-sonnet-4-20250514","stream":true,"system":[{"type":"text","text":"You are helpful.","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"Audit auth token refresh"},{"role":"assistant","content":"Checked auth.go successfully."},{"role":"user","content":"Double-check race conditions"}]}`
	if err := runCurl("https://api.anthropic.com/v1/messages", turn2Payload); err != nil {
		t.Fatalf("Turn 2 curl: %v", err)
	}

	// Assert `tee` received live CoT and exited 0 cleanly on turn EOF!
	select {
	case err := <-pipeDone:
		if err != nil {
			t.Fatalf("cross-agent tee pipeline failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for thinking.pipe tee pipeline to exit on turn EOF")
	}

	capturedCoT, _ := os.ReadFile(cotCaptureFile)
	if !strings.Contains(string(capturedCoT), "Step A: inspect auth token validation.") ||
		!strings.Contains(string(capturedCoT), "Step B: check race condition in refresh.") {
		t.Fatalf("unexpected captured CoT from thinking.pipe: %q", string(capturedCoT))
	}

	// Wait for `reviewer` to finish its coalesced OpenAI turn and assert OpenAI was called ONCE!
	deadline := time.Now().Add(5 * time.Second)
	var reviewerReply string
	for time.Now().Before(deadline) {
		b, _ := os.ReadFile(filepath.Join(mountDir, "reviewer", "io"))
		reviewerReply = strings.TrimSpace(string(b))
		if strings.Contains(reviewerReply, "Reviewer verdict: CoT looks solid!") {
			break
		}
		time.Sleep(60 * time.Millisecond)
	}
	if !strings.Contains(reviewerReply, "Reviewer verdict: CoT looks solid!") {
		t.Fatalf("expected reviewer reply in reviewer/io, got %q", reviewerReply)
	}
	if calls := openAICalls.Load(); calls != 1 {
		t.Fatalf("expected multi-chunk tee into reviewer/io to coalesce into 1 OpenAI call, got %d", calls)
	}
	openAIMu.Lock()
	gotOpenAIPrompt := lastOpenAIMsg
	openAIMu.Unlock()
	if !strings.Contains(gotOpenAIPrompt, "Step A:") || !strings.Contains(gotOpenAIPrompt, "Step B:") {
		t.Fatalf("expected full CoT delivered to reviewer, got %q", gotOpenAIPrompt)
	}

	// Verify `claude1/context.xml` is valid XML with turns="2"
	xmlBytes, err := os.ReadFile(filepath.Join(mountDir, "claude1", "context.xml"))
	if err != nil {
		t.Fatalf("read claude1/context.xml: %v", err)
	}
	var anyXML any
	if err := xml.Unmarshal(xmlBytes, &anyXML); err != nil {
		t.Fatalf("claude1/context.xml invalid XML: %v\n%s", err, string(xmlBytes))
	}
	if !strings.Contains(string(xmlBytes), `turns="2"`) || !strings.Contains(string(xmlBytes), `<tool-call id="toolu_e2e" name="ReadFile">`) {
		t.Fatalf("expected turns=2 and tool-call in context.xml:\n%s", string(xmlBytes))
	}

	// --- 3. Test `ctl` pause / resume + lossless model override! ---
	if out, err := exec.Command("/bin/sh", "-c", `printf "pause\nmodel claude-opus-4-1\n" > "$1/claude1/ctl"`, "--", mountDir).CombinedOutput(); err != nil {
		t.Fatalf("write ctl failed: %v (%s)", err, string(out))
	}

	turn3Done := make(chan error, 1)
	go func() {
		turn3Payload := `{"model":"claude-sonnet-4-20250514","stream":true,"system":[{"type":"text","text":"You are helpful.","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"Audit auth token refresh"},{"role":"assistant","content":"Checked auth.go successfully."},{"role":"user","content":"Double-check race conditions"},{"role":"assistant","content":"Checked auth.go successfully."},{"role":"user","content":"Final check"}]}`
		turn3Done <- runCurl("https://api.anthropic.com/v1/messages", turn3Payload)
	}()

	select {
	case err := <-turn3Done:
		t.Fatalf("Turn 3 should be parked while paused, finished early: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	if out, err := exec.Command("/bin/sh", "-c", `echo "resume" > "$1/claude1/ctl"`, "--", mountDir).CombinedOutput(); err != nil {
		t.Fatalf("ctl resume failed: %v (%s)", err, string(out))
	}
	select {
	case err := <-turn3Done:
		if err != nil {
			t.Fatalf("Turn 3 failed after resume: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Turn 3 timed out after resume")
	}

	anthMu.Lock()
	gotModel := lastAnthModel
	gotRaw := append([]byte(nil), lastAnthRaw...)
	anthMu.Unlock()
	if gotModel != "claude-opus-4-1" || !strings.Contains(string(gotRaw), "cache_control") {
		t.Fatalf("expected claude-opus-4-1 with preserved cache_control, got model=%q raw=%s", gotModel, string(gotRaw))
	}

	// --- 4. Test `chmod 0000` blocks `/bin/cat` on both `thinking` and `thinking.pipe` ---
	if out, err := exec.Command("/bin/chmod", "0000", filepath.Join(mountDir, "claude1", "thinking")).CombinedOutput(); err != nil {
		t.Fatalf("chmod 0000 failed: %v (%s)", err, string(out))
	}
	if err := exec.Command("/bin/cat", filepath.Join(mountDir, "claude1", "thinking")).Run(); err == nil {
		t.Fatalf("expected /bin/cat claude1/thinking to fail with EACCES after chmod 0000")
	}
	if err := exec.Command("/bin/cat", filepath.Join(mountDir, "claude1", "thinking.pipe")).Run(); err == nil {
		t.Fatalf("expected /bin/cat claude1/thinking.pipe to fail with EACCES after chmod 0000")
	}
	if out, err := exec.Command("/bin/chmod", "0440", filepath.Join(mountDir, "claude1", "thinking")).CombinedOutput(); err != nil {
		t.Fatalf("chmod 0440 failed: %v (%s)", err, string(out))
	}
	if out, err := exec.Command("/bin/cat", filepath.Join(mountDir, "claude1", "thinking")).CombinedOutput(); err != nil || !strings.Contains(string(out), "Step A:") {
		t.Fatalf("expected /bin/cat claude1/thinking restored after chmod 0440, err=%v", err)
	}

	// --- 5. Verify root `~/.agt/fs/log` and `by-provider/claude/log` captured the full subtree story ---
	rootLog, err := os.ReadFile(filepath.Join(mountDir, "log"))
	if err != nil {
		t.Fatalf("read root log: %v", err)
	}
	for _, want := range []string{"[claude1]", "[claude1:user]", "[claude1:thinking]", "[claude1:tool]", "[claude1:io]", "[reviewer:user]", "[reviewer:io]"} {
		if !strings.Contains(string(rootLog), want) {
			t.Fatalf("expected root ~/.agt/fs/log to contain %q, got:\n%s", want, string(rootLog))
		}
	}
	provLog, err := os.ReadFile(filepath.Join(mountDir, "by-provider", "claude", "log"))
	if err != nil || !strings.Contains(string(provLog), "[claude1:thinking]") {
		t.Fatalf("expected by-provider/claude/log to contain claude1 thinking, err=%v log=%s", err, string(provLog))
	}
}

func TestCLIBackgroundUpStatusSpawnLSAndDown(t *testing.T) {
	baseDir := t.TempDir()
	stateDir := filepath.Join(baseDir, "state")
	mountDir := filepath.Join(baseDir, "mnt")
	binPath := filepath.Join(baseDir, "agt")

	// `agt up` launches the agtd binary that sits next to it.
	for _, name := range []string{"agt", "agtd"} {
		buildCmd := exec.Command("go", "build", "-o", filepath.Join(baseDir, name), "../cmd/"+name)
		if out, err := buildCmd.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v (%s)", name, err, string(out))
		}
	}

	defer func() {
		_ = exec.Command(binPath, "down", "--state-dir", stateDir, "--mount", mountDir).Run()
	}()

	// 1. `agt up` (background daemon)
	upOut, err := exec.Command(binPath, "up", "--state-dir", stateDir, "--mount", mountDir, "--listen", "127.0.0.1:0").CombinedOutput()
	if err != nil {
		t.Fatalf("agt up failed: %v (%s)", err, string(upOut))
	}
	if !vfs.IsMountedDarwin(mountDir) {
		t.Fatalf("expected %s mounted after `agt up`", mountDir)
	}

	// 2. `agt env` must point SSL_CERT_FILE to combined ca-bundle.pem (so Go/agy passthrough TLS works)
	envOut, err := exec.Command(binPath, "env", "--state-dir", stateDir).CombinedOutput()
	if err != nil {
		t.Fatalf("agt env failed: %v (%s)", err, string(envOut))
	}
	envStr := string(envOut)
	expectedBundle := filepath.Join(stateDir, "ca", "ca-bundle.pem")
	if !strings.Contains(envStr, `SSL_CERT_FILE="`+expectedBundle+`"`) {
		t.Fatalf("expected SSL_CERT_FILE=%q in agt env output, got:\n%s", expectedBundle, envStr)
	}
	if _, err := os.Stat(expectedBundle); err != nil {
		t.Fatalf("expected ca-bundle.pem on disk: %v", err)
	}

	// 3. Start `/usr/bin/tail -f <mountDir>/log`, `/bin/cat <mountDir>/log.pipe`, and `agt tail <mountDir>`
	//    BEFORE any sessions exist (first-time user experience!)
	tailCtx, cancelTail := context.WithCancel(context.Background())
	defer cancelTail()

	var bsdTailBuf, fifoCatBuf, cliTailBuf syncBuffer
	bsdTailCmd := exec.CommandContext(tailCtx, "/usr/bin/tail", "-f", filepath.Join(mountDir, "log"))
	bsdTailCmd.Stdout = &bsdTailBuf
	if err := bsdTailCmd.Start(); err != nil {
		t.Fatalf("start /usr/bin/tail -f: %v", err)
	}

	fifoCatCmd := exec.CommandContext(tailCtx, "/bin/cat", filepath.Join(mountDir, "log.pipe"))
	fifoCatCmd.Stdout = &fifoCatBuf
	if err := fifoCatCmd.Start(); err != nil {
		t.Fatalf("start /bin/cat log.pipe: %v", err)
	}

	cliTailCmd := exec.CommandContext(tailCtx, binPath, "tail", mountDir, "--state-dir", stateDir, "--no-color")
	cliTailCmd.Stdout = &cliTailBuf
	if err := cliTailCmd.Start(); err != nil {
		t.Fatalf("start agt tail: %v", err)
	}

	// Give the 3 watchers 150ms to attach while 0 sessions exist.
	time.Sleep(150 * time.Millisecond)

	// 4. `agt spawn claude helper1` + `echo "pause" > helper1/ctl`
	if out, err := exec.Command(binPath, "spawn", "claude", "helper1", "--state-dir", stateDir).CombinedOutput(); err != nil {
		t.Fatalf("agt spawn failed: %v (%s)", err, string(out))
	}
	if err := os.WriteFile(filepath.Join(mountDir, "helper1", "ctl"), []byte("pause\n"), 0o600); err != nil {
		t.Fatalf("write helper1/ctl: %v", err)
	}

	// Wait up to 2.5s (BSD tail -f polls NFS stat every ~1s) for all 3 live watchers to see helper1 + pause!
	deadline := time.Now().Add(2800 * time.Millisecond)
	for time.Now().Before(deadline) {
		if strings.Contains(bsdTailBuf.String(), "[helper1:ctl] pause") &&
			strings.Contains(fifoCatBuf.String(), "[helper1:ctl] pause") &&
			strings.Contains(cliTailBuf.String(), "[helper1:ctl] pause") {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	cancelTail()
	_ = bsdTailCmd.Wait()
	_ = fifoCatCmd.Wait()
	_ = cliTailCmd.Wait()

	if !strings.Contains(bsdTailBuf.String(), "[helper1:ctl] pause") {
		t.Fatalf("expected `/usr/bin/tail -f ~/.agt/fs/log` to stream live events, got: %q", bsdTailBuf.String())
	}
	if !strings.Contains(fifoCatBuf.String(), "[helper1:ctl] pause") {
		t.Fatalf("expected `/bin/cat ~/.agt/fs/log.pipe` to stream live events at 0ms, got: %q", fifoCatBuf.String())
	}
	if !strings.Contains(cliTailBuf.String(), "[helper1:ctl] pause") {
		t.Fatalf("expected `agt tail ~/.agt/fs` to stream live events, got: %q", cliTailBuf.String())
	}

	// 3. `agt ls`
	lsOut, err := exec.Command(binPath, "ls", "--state-dir", stateDir).CombinedOutput()
	if err != nil || !strings.Contains(string(lsOut), "helper1") {
		t.Fatalf("unexpected `agt ls` output: %v (%s)", err, string(lsOut))
	}

	// `agt kill` removes the agent from the daemon and the mounted tree.
	if out, err := exec.Command(binPath, "kill", "helper1", "--state-dir", stateDir).CombinedOutput(); err != nil ||
		!strings.Contains(string(out), "killed") {
		t.Fatalf("agt kill helper1: %v (%s)", err, string(out))
	}
	if lsOut, _ := exec.Command(binPath, "ls", "--state-dir", stateDir).CombinedOutput(); strings.Contains(string(lsOut), "helper1") {
		t.Fatalf("helper1 still listed after kill: %s", string(lsOut))
	}
	if _, err := os.Stat(filepath.Join(mountDir, "helper1")); !os.IsNotExist(err) {
		t.Fatalf("expected %s/helper1 gone after kill, stat err = %v", mountDir, err)
	}
	if out, err := exec.Command(binPath, "kill", "helper1", "--state-dir", stateDir).CombinedOutput(); err == nil {
		t.Fatalf("second kill should fail, got: %s", string(out))
	}

	// 4. `agt down`
	downOut, err := exec.Command(binPath, "down", "--state-dir", stateDir, "--mount", mountDir).CombinedOutput()
	if err != nil {
		t.Fatalf("agt down failed: %v (%s)", err, string(downOut))
	}
	if vfs.IsMountedDarwin(mountDir) {
		t.Fatalf("expected %s cleanly unmounted after `agt down`", mountDir)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
