# `agt` (v0 — macOS)

> **Everything is a file—now your AI agents are too.**  
> `agt` captures live `localhost ↔ LLM API` traffic via an embedded selective TLS MITM proxy and mounts every running agent conversation's chain-of-thought, I/O, wire trace, context window, and control plane as standard Unix files and pipes at `~/.agt/fs`—with **zero kernel extensions** and **zero `sudo` required to mount**.

Read the companion essay: **[omarish.com/p/dev-agents](https://omarish.com/p/dev-agents)**

---

## Quickstart (macOS)

```bash
# 1. Build and install agt, agtd (the daemon) and agtop into ~/.local/bin
#    (override with PREFIX= or BINDIR=; `make` alone just builds into ./bin)
make install

# 2. (One-time) Trust the local Root CA in your macOS login keychain
agt ca trust

# 3. Start the background daemon & mount ~/.agt/fs
agt up

# 4. Watch everything happening across all agents in real time (even before the first agent starts!):
tail -f ~/.agt/fs/log
# (or colorized in the terminal via `agt tail`, or 0ms XNU pipe via `cat ~/.agt/fs/log.pipe`)

# 5. Route any terminal's agents (Claude Code, Codex, Gemini CLI, Grok Build, Python, Node, curl) through agt:
eval "$(agt env)"
# Or toggle macOS system-wide HTTP/HTTPS proxy (protected by a crash-safe watchdog):
agt proxy on
```

Stop and cleanly unmount at any time:

```bash
agt down
```

Requires macOS and Go 1.26+ to build. `agt version` shows the CLI and running daemon versions; after `make install`, restart with `agt down && agt up` to pick up a new `agtd`.

### Security notes

- **The local Root CA is powerful.** `agt ca trust` adds a CA generated on your machine (`~/.agt/ca/rootCA.pem`) to your login keychain. The proxy only intercepts the LLM API hosts it knows about (plus any `--mitm-host`), but the CA itself could sign a certificate for *any* domain, so anyone who obtains `~/.agt/ca/rootCA-key.pem` could impersonate any site to this machine. The key never leaves `~/.agt` (mode `0600`). To remove it: delete the "agt Local Root CA" certificate in Keychain Access, then `rm -rf ~/.agt/ca`.
- **Everything is local.** The proxy and the NFS server listen on `127.0.0.1` only, and the mount sits inside `~/.agt` (mode `0700`). Other local accounts on the same Mac could still connect to those loopback ports, so don't run `agtd` on a shared multi-user machine. Captured conversations live in the daemon's memory, and the `log` files are kept on disk under `~/.agt/run/pipes/_firehose/` (mode `0600`) for the length of the daemon run; both are deleted by `agt down`.
- **Secrets are not written out.** Authorization headers and API-key query parameters are redacted before anything reaches `trace` or the logs.

### What agt changes on the wire

By default, nothing. agt reads traffic as it passes and forwards each request exactly as the client sent it. The body bytes are untouched. Two header details:

- `X-Agt-*` headers, which a client can set as hints for agt, are removed before the request leaves your machine.
- Brotli and zstd are dropped from `Accept-Encoding`, so the provider replies with gzip or no compression, which agt can read.

Requests change only when you ask, per agent through its `ctl` file:

| You write to `ctl` | What changes on that agent's next requests |
| --- | --- |
| `pause` / `resume` | Requests are held on your machine until you resume. Nothing in them changes |
| `model <id>` | The model is swapped. Everything else in the body is preserved (tools, `cache_control`, metadata) |
| `system <prompt>` | The system prompt / instructions are replaced |
| `reveal-thinking on` | The provider is asked for readable reasoning the client didn't request: Anthropic `thinking.display: "summarized"`, Gemini `includeThoughts`, OpenAI/Codex/Grok `reasoning.summary: "auto"`. The client receives that reasoning too |

`agt up --reveal-thinking` turns `reveal-thinking` on for every new agent. Without it, `thinking` shows whatever reasoning the client already asks for. Many current models hide their reasoning unless asked, so `thinking` may stay empty while `io`, `trace` and token counts still fill in. Every changed request is recorded in the agent's `trace` as a `PATCH` line, and the agent's `status` file shows `reveal_thinking: on` while it applies.

---

## Filesystem Layout

```text
~/.agt/fs/
├── log                                # -r--r-----  Live multiplexed firehose across ALL agents (`tail -f ~/.agt/fs/log`)
├── log.pipe                           # lrwxr-xr-x -> real XNU FIFO (0440, 0ms continuous firehose stream)
├── by-id/
│   └── 8f3a1c9e4b20/                  # Canonical agent session directory
│       ├── ctl                        # -rw-------  Plan 9 control plane (pause, resume, cancel, model, system, reveal-thinking, clear)
│       ├── io                         # -rw-r-----  Read assistant replies; write prompt to run a turn
│       ├── io.pipe                    # lrwxr-xr-x -> real XNU FIFO (0440, blocks per turn, emits clean EOF)
│       ├── in.pipe                    # lrwxr-xr-x -> real XNU FIFO (0600, reads piped input until EOF -> 1 turn)
│       ├── thinking                   # -r--r-----  Accumulated + live reasoning / CoT transcript
│       ├── thinking.pipe              # lrwxr-xr-x -> real XNU FIFO (0440, live per-turn CoT stream)
│       ├── trace                      # -r--r-----  Redacted wire, tool-call & macOS (PID, process) audit log
│       ├── context                    # -r--r-----  Live conversation messages snapshot (JSONL)
│       ├── context.xml                # -r--r-----  Live conversation synthesized as chat.xml
│       └── status                     # -r--r-----  Key-value status (state, model, pid, process, tokens)
├── by-provider/
│   ├── claude/                        # Also aliased via `by-provider/anthropic` (includes per-provider `log` & `log.pipe`)
│   │   └── refactor-auth-8f3a1c/
│   ├── openai/                        # Also aliased via `by-provider/codex`
│   │   └── fix-flaky-test-2d91b0/
│   ├── gemini/                        # Also aliased via `by-provider/google` and `by-provider/agy`
│   └── grok/                          # Also aliased via `by-provider/xai`
├── by-pid/
│   └── 48210/8f3a1c9e4b20 -> ../../by-id/8f3a1c9e4b20
├── claude1 -> by-id/8f3a1c9e4b20
├── codex1  -> by-id/2d91b04a91c1
├── agy1    -> by-id/6ea2142212a0
├── grok1   -> by-id/c41d7e0b9f35
└── latest  -> by-id/8f3a1c9e4b20
```

---

## What You Can Do With Unix Pipes & Tools

### 1. Tee a live agent's Chain-of-Thought
```bash
# If the client doesn't ask for readable reasoning, opt in first (see "What agt changes on the wire"):
echo "reveal-thinking on" > ~/.agt/fs/claude1/ctl

# Stream the current/next turn's reasoning tokens to stdout + file and exit cleanly at turn EOF:
tee -a thinking.log < ~/.agt/fs/claude1/thinking.pipe

# Or follow all turns continuously with unlimited concurrent readers:
tail -f ~/.agt/fs/claude1/thinking
```

### 2. Pipe one agent's reasoning straight into a second agent
```bash
# Spawn a headless reviewer agent purely with mkdir!
# (Uses ANTHROPIC_API_KEY / OPENAI_API_KEY / GEMINI_API_KEY / XAI_API_KEY or ~/.agt/auth.json)
mkdir ~/.agt/fs/by-provider/codex/reviewer

# Pipe Claude's live CoT stream straight into the Codex reviewer:
tee ~/.agt/fs/reviewer/io < ~/.agt/fs/claude1/thinking.pipe
cat ~/.agt/fs/reviewer/io
```

### 3. Inspect the exact prompt & context window as `chat.xml`
```bash
cat ~/.agt/fs/claude1/context.xml
tail -f ~/.agt/fs/claude1/trace
```

### 4. Pause, hot-swap models, or cancel an external CLI agent mid-session
```bash
# Park Claude Code's next outbound HTTPS turn before it leaves localhost:
echo "pause" > ~/.agt/fs/claude1/ctl

# Losslessly swap the model (preserving Anthropic cache_control & tools) and release:
echo "model claude-sonnet-5-5" > ~/.agt/fs/claude1/ctl
echo "resume" > ~/.agt/fs/claude1/ctl

# Remove an agent: cancels its in-flight turn, rejects parked requests, and drops it from the tree.
# (It does not signal the client process; if Claude Code keeps going, it reappears as a new agent.)
agt kill claude1          # also takes an ID, an ID prefix, a name, or a ~/.agt/fs/<agent> path
```

### 5. Enforce standard POSIX permissions (`chmod`)
```bash
# Lock down an agent's reasoning trace (enforced on both NFSv3 ACCESS/READ and the backing XNU FIFO):
chmod 0000 ~/.agt/fs/claude1/thinking
```

---

## `agtop`: top(1) for agents

`agtop` is a live monitor for every agent on the machine, whichever vendor it came from. It reads nothing but the mounted filesystem (no daemon API), so it also works against a `~/.agt/fs` tree exported from another host.

```bash
make install               # puts agtop in ~/.local/bin (plus an `atop` symlink)
agtop                      # or: agt top
agtop --once               # print a single frame (also what you get when piped)
```

```text
agtop  4 agents  1 streaming  0 paused  0 error   in 1.50M  out 44.7k  ~61 tok/s                      21:45:08
  AGENT     STATE      MODEL             PROC          TURNS     IN    OUT TOK/S TREND        IDLE ACTIVITY
> claude1   streaming  claude-fable-5-2  claude:31265     23    552  39.7k    61   ▂▅▇█▆▇▅      0s thinking Checking the mtime…
  agy3      idle       gemini-3.6-flash  agy:26958         8   161k   2.6k     -               11m io Done.
── claude1  ~/.agt/fs/by-id/af082a32bfb7 ─────────────────────────────────────────────────────────────────
claude-fable-5-2  turns 23  in 552  out 39.7k  cache-read 1.66M
21:45:01 tool        Bash({"command": "go test ./..."})
21:45:07 tool_result (1 tool result(s) returned)
```

| Key | Action |
| --- | --- |
| `↑` `↓` / `j` `k` | Select an agent; the lower pane tails its activity |
| `p` | Pause or resume the selected agent (`echo pause > ctl`) |
| `x` | Cancel its in-flight turn, after a `y` confirmation |
| `s` | Cycle sort order: activity, tokens, name |
| `t` | Toggle the subagent tree (off lists every agent flat) |
| `u` | Show or hide utility helper sessions (title and quota probes) |
| `q` | Quit |

Where each column comes from:

- **STATE, MODEL, PROC, TURNS, IN, OUT, IDLE** are read from each session's `status` file.
- **TOK/S and TREND** are an estimate: the growth of the `thinking` and `io` files between samples, at 4 bytes per token. Providers report exact token usage only once per turn, so the `status` counters cannot show a live rate. Tool-call arguments are not counted, because the daemon publishes a tool call only once it is complete; an agent writing a large file shows `streaming` with no rate.
- **ACTIVITY** and the lower pane are the agent's lines from the firehose `log`.

Flags: `-d 500ms` sets the refresh interval, `--all` starts with utility sessions shown, `--flat` starts with the tree off, `--mount <dir>` points at a different tree.

### Subagent hierarchies

Subagents are drawn beneath the agent that delegated to them, to any depth:

```text
  AGENT            STATE      MODEL              TURNS     IN    OUT TOK/S  IDLE ACTIVITY
> claude1          streaming  claude-sonnet-5-5      3      4    325   1.8    0s io Both Explore agents are…
  ├─ claude2       idle       claude-sonnet-5-5      2      4    123     -    1s io `go.mod` has 16 lines
  └─ claude3       idle       claude-sonnet-5-5      2      4    128     -    1s io - `agt`
```

A parent sorts by its whole subtree, so a lead agent whose subagent is streaming stays at the top, and its detail pane shows subtree token totals. Pausing or cancelling acts on the selected row only.

The daemon decides parentage when a session first appears and publishes it as a `parent: <id>` line in the child's `status` file (and `parent_id` in `agt ls --json`), so any tool can rebuild the tree. It uses, in order:

1. **Delegated prompt.** A session whose first user message contains a prompt another session just passed to a tool (`prompt`, `task`, `instructions`, `message`, `request` or `query` field) is that session's subagent. This is how Claude Code's `Agent`/`Task` tool is recognized.
2. **Shared harness session.** A utility helper (title or quota probe) nests under the primary session with the same harness session id.
3. **Process ancestry.** A session whose process descends from the process of an agent that is mid-task (generating, or waiting on a tool call from the last 10 minutes) is its child. This covers an agent running `claude -p` or `codex exec` from a shell tool.

Known gaps: agents created with `mkdir` or `agt spawn` are always top-level, since the daemon cannot tell who created them, and when several agents in one process are mid-task, process ancestry picks the most recently active one.

---

## Running the Test Suite

Runs unit tests across CA generation, SSE multi-provider parsers, conversation stitching, HTTP/2 MITM proxy, loopback NFSv3 mounting, and full live-mounted macOS E2E shell pipelines (`curl`, `tee`, `mkdir`, `chmod`, `ctl`):

```bash
go test -v ./...
```

---

## License

MIT. See [LICENSE](LICENSE).
