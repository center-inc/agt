package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/center-inc/agt/internal/providers"
)

// FileSlot enumerates the files inside each canonical session directory.
type FileSlot uint8

const (
	SlotDir FileSlot = iota
	SlotCtl
	SlotIO
	SlotIOPipe
	SlotInPipe
	SlotThinking
	SlotThinkingPipe
	SlotTrace
	SlotContext
	SlotContextXML
	SlotStatus
)

// TurnRunner executes native headless turns (implemented by providers.DirectClient).
type TurnRunner interface {
	StreamTurn(
		ctx context.Context,
		provider string,
		model string,
		systemPrompt string,
		history []providers.Message,
		emit func(providers.StreamEvent),
	) error
}

// SessionInfo is a serializable snapshot of a session for CLI status/ls and VFS views.
type SessionInfo struct {
	Seq            uint64    `json:"seq"`
	ID             string    `json:"id"`
	Provider       string    `json:"provider"`
	Slug           string    `json:"slug"`
	TopAliases     []string  `json:"top_aliases,omitempty"`
	Source         string    `json:"source"` // "mitm" or "spawned"
	ParentID       string    `json:"parent_id,omitempty"`
	State          string    `json:"state"` // "idle", "streaming", "paused", "cancelled", "error"
	Model          string    `json:"model"`
	ModelOverride  string    `json:"model_override,omitempty"`
	RevealThinking bool      `json:"reveal_thinking,omitempty"`
	PID            int       `json:"pid,omitempty"`
	Process        string    `json:"process,omitempty"`
	Turns          int       `json:"turns"`
	InputTokens    int       `json:"input_tokens"`
	OutputTokens   int       `json:"output_tokens"`
	IsUtility      bool      `json:"is_utility,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
	LastError      string    `json:"last_error,omitempty"`
}

// Session represents a single live AI agent conversation exposed under agt.
type Session struct {
	mgr *Manager

	Seq       uint64
	ID        string
	Provider  string
	Source    string // "mitm" or "spawned"
	IsUtility bool
	CreatedAt time.Time
	// ParentID is the session that delegated to this one ("" for a top-level agent).
	// It is fixed at creation.
	ParentID string

	thinkingPipe *OutPipe
	ioPipe       *OutPipe
	inPipe       *InPipe

	mu             sync.RWMutex
	slug           string
	topAliases     []string
	state          string
	paused         bool
	killed         bool // set by Manager.Kill; parked and future requests are rejected
	pauseCh        chan struct{}
	activeCancel   context.CancelFunc
	model          string
	modelOverride  string
	systemPrompt   string
	systemOverride string
	revealThinking bool // opt-in: ask providers for reasoning the client didn't request
	pid            int
	procName       string
	sessionHint    string
	resolvedAt     time.Time  // when a request was last stitched to this session
	forks          []*Session // sessions split off by a parallel duplicate request; guarded by Manager.mu
	turns          int
	usage          providers.Usage
	lastError      string
	updatedAt      time.Time

	messages    []providers.Message
	thinkingLog bytes.Buffer
	ioLog       bytes.Buffer
	traceLog    bytes.Buffer

	// Live current-turn assistant accumulators
	curThinking  strings.Builder
	curText      strings.Builder
	curToolCalls []providers.Part
	fhThinkLine  strings.Builder
	fhTextLine   strings.Builder
	inTurn       bool

	// Per-slot POSIX permission modes (mutable via chmod)
	modes map[FileSlot]os.FileMode

	// Coalescer state for NFS writes to `io`
	ioCoalesceMu    sync.Mutex
	ioPendingBuf    bytes.Buffer
	ioPendingChunks int
	ioFlushTimer    *time.Timer

	// Serializes native spawned turns so concurrent writers queue cleanly in order
	turnRunMu sync.Mutex
}

// Manager coordinates all intercepted and spawned agent sessions, Stitching indices, and XNU FIFOs.
type Manager struct {
	revealThinkingDefault atomic.Bool
	reapStop              chan struct{}
	reapOnce              sync.Once
	pipesRoot             string
	runner                TurnRunner
	firehose              *Firehose

	seqGen          atomic.Uint64
	activeStreaming atomic.Int64
	treeChanged     atomic.Int64 // unix nanos of the last change to the set of sessions, aliases, or PIDs

	mu             sync.RWMutex
	byID           map[string]*Session
	bySeq          map[uint64]*Session
	byProviderSlug map[string]map[string]*Session // provider -> slug -> *Session
	byTopAlias     map[string]*Session            // e.g. "claude1", "codex1", "worker1"
	byHint         map[string]*Session            // SessionHint -> primary *Session
	byPrefixHash   map[string]*Session            // provider + ":" + sha256(prefix) -> *Session
	byResponseID   map[string]*Session            // OpenAI response_id -> *Session
	providerCounts map[string]int
	latestID       string

	delegations []delegation        // recent subagent hand-offs awaiting their child session
	ancestors   func(pid int) []int // optional: parent PIDs of pid, nearest first
}

// delegation records a tool call that hands a prompt to a subagent.
type delegation struct {
	parentID string
	prompt   string // whitespace-normalized
}

const (
	maxPendingDelegations  = 128
	ancestryBusyWindow     = 10 * time.Minute
	minDelegationPromptLen = 16
)

// delegationPromptKeys are the tool-input fields agent harnesses use to pass a
// subagent its instructions (Claude Code's Agent/Task tool uses "prompt").
var delegationPromptKeys = []string{"prompt", "task", "instructions", "instruction", "message", "request", "query"}

// duplicateWindow covers the gap between a request being stitched and its turn starting.
const duplicateWindow = 2 * time.Second

func (s *Session) markResolved() {
	s.mu.Lock()
	s.resolvedAt = time.Now()
	s.mu.Unlock()
}

// duplicateInFlight reports whether a request of n messages, all of which this session
// already holds, arrived while the session is still answering them.
func (s *Session) duplicateInFlight(n int) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return n <= len(s.messages) && (s.inTurn || time.Since(s.resolvedAt) < duplicateWindow)
}

func (s *Session) messageCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.messages)
}

// assistantTextAt returns the whitespace-normalized text of message i if it is an
// assistant message, else "".
func assistantTextAt(msgs []providers.Message, i int) string {
	if i >= len(msgs) || msgs[i].Role != "assistant" {
		return ""
	}
	var b strings.Builder
	for _, p := range msgs[i].Parts {
		if p.Kind == providers.PartText {
			b.WriteString(p.Text)
			b.WriteByte(' ')
		}
	}
	return normalizeSpace(b.String())
}

// pickForkLocked resolves a follow-up request that matched cand on its first k
// messages. If parallel requests forked cand, the follow-up belongs to whichever
// session actually produced the reply the client is now sending back as message k.
func (m *Manager) pickForkLocked(cand *Session, msgs []providers.Message, k int) *Session {
	want := assistantTextAt(msgs, k)
	if len(cand.forks) == 0 || want == "" {
		return cand
	}
	replied := func(s *Session) bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return assistantTextAt(s.messages, k) == want
	}
	if replied(cand) {
		return cand
	}
	for _, f := range cand.forks {
		if replied(f) {
			// The fork is the real conversation: hand it the shared prefix.
			for i := 1; i <= k; i++ {
				m.byPrefixHash[computeMessagesHash(f.Provider, msgs[:i])] = f
			}
			return f
		}
	}
	return cand
}

// midTaskLocked reports whether the agent is generating or waiting on a tool it called.
func (s *Session) midTaskLocked() bool {
	if s.inTurn {
		return true
	}
	if n := len(s.messages); n > 0 && s.messages[n-1].Role == "assistant" {
		for _, p := range s.messages[n-1].Parts {
			if p.Kind == providers.PartToolCall {
				return true
			}
		}
	}
	return false
}

func normalizeSpace(s string) string { return strings.Join(strings.Fields(s), " ") }

// SetProcessAncestry installs a lookup of a PID's ancestor PIDs (nearest first), used
// to attribute a session to the agent whose process tree launched it.
func (m *Manager) SetProcessAncestry(fn func(pid int) []int) {
	m.mu.Lock()
	m.ancestors = fn
	m.mu.Unlock()
}

// noteDelegation remembers a tool call that looks like a subagent hand-off, so the
// session that later opens with that prompt can be linked to its parent.
func (m *Manager) noteDelegation(parentID, toolInput string) {
	var args map[string]any
	if json.Unmarshal([]byte(toolInput), &args) != nil {
		return
	}
	for _, k := range delegationPromptKeys {
		v, _ := args[k].(string)
		prompt := normalizeSpace(v)
		if len(prompt) < minDelegationPromptLen {
			continue
		}
		m.mu.Lock()
		m.delegations = append(m.delegations, delegation{parentID: parentID, prompt: prompt})
		if len(m.delegations) > maxPendingDelegations {
			m.delegations = m.delegations[len(m.delegations)-maxPendingDelegations:]
		}
		m.mu.Unlock()
		return
	}
}

// findParentLocked attributes a brand-new intercepted session to the session that
// caused it. Signals, strongest first:
//  1. its first user message carries a prompt another session just delegated;
//  2. it is a utility helper sharing a harness session id with a primary session;
//  3. its process descends from the process of a session that is mid-task. When
//     several sessions in that process qualify, the most recently active one wins.
func (m *Manager) findParentLocked(firstPrompt, sessionHint string, isUtility bool, ancestorPIDs []int) string {
	if prompt := normalizeSpace(firstPrompt); prompt != "" {
		for i := len(m.delegations) - 1; i >= 0; i-- {
			d := m.delegations[i]
			if strings.Contains(prompt, d.prompt) && m.byID[d.parentID] != nil {
				// Consume it: identical prompts fanned out to N subagents map one-to-one.
				m.delegations = append(m.delegations[:i], m.delegations[i+1:]...)
				return d.parentID
			}
		}
	}
	if isUtility && sessionHint != "" {
		if primary := m.byHint[sessionHint]; primary != nil {
			return primary.ID
		}
	}
	for _, pid := range ancestorPIDs {
		var best *Session
		var bestAt time.Time
		for _, cand := range m.byID {
			if cand.IsUtility {
				continue
			}
			cand.mu.RLock()
			candPID, at, busy := cand.pid, cand.updatedAt, cand.midTaskLocked()
			cand.mu.RUnlock()
			// Only an agent that is mid-task can have launched this process. An idle one
			// merely shares an ancestor, e.g. an IDE agent whose terminal the user typed in.
			// A tool call left unanswered long ago (an interrupted agent) does not count.
			if candPID == pid && busy && time.Since(at) < ancestryBusyWindow && (best == nil || at.After(bestAt)) {
				best, bestAt = cand, at
			}
		}
		if best != nil {
			return best.ID
		}
	}
	return ""
}

func NewManager(pipesRoot string, runner TurnRunner) (*Manager, error) {
	if err := os.MkdirAll(pipesRoot, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(pipesRoot, 0o700)
	fh, err := NewFirehose(pipesRoot)
	if err != nil {
		return nil, err
	}
	m := &Manager{
		reapStop:       make(chan struct{}),
		pipesRoot:      pipesRoot,
		runner:         runner,
		firehose:       fh,
		byID:           make(map[string]*Session),
		bySeq:          make(map[uint64]*Session),
		byProviderSlug: make(map[string]map[string]*Session, len(providers.All)),
		byTopAlias:     make(map[string]*Session),
		byHint:         make(map[string]*Session),
		byPrefixHash:   make(map[string]*Session),
		byResponseID:   make(map[string]*Session),
		providerCounts: make(map[string]int),
	}
	for _, p := range providers.All {
		m.byProviderSlug[p] = make(map[string]*Session)
	}
	go m.reapLoop()
	return m, nil
}

// TreeChangedAt reports when the set of sessions, aliases, or PIDs last changed.
// The VFS uses it as the mtime of listing directories (root, by-id, by-pid) so the
// macOS NFS client drops its cached READDIR results when a session appears.
func (m *Manager) TreeChangedAt() time.Time {
	if ns := m.treeChanged.Load(); ns > 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

func (m *Manager) touchTree() {
	m.treeChanged.Store(time.Now().UnixNano())
}

func (m *Manager) Firehose() *Firehose {
	return m.firehose
}

func (m *Manager) ActiveStreamingCount() int64 {
	return m.activeStreaming.Load()
}

func (m *Manager) Close() {
	m.reapOnce.Do(func() { close(m.reapStop) })
	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.byID))
	for _, s := range m.byID {
		sessions = append(sessions, s)
	}
	m.mu.Unlock()

	for _, s := range sessions {
		s.closePipes()
	}
	if m.firehose != nil {
		m.firehose.Close()
	}
}

// Spawn creates (or returns if already present) a native headless agent session.
func (m *Manager) Spawn(provider, name, model, systemPrompt string) (*Session, error) {
	p := providers.NormalizeProvider(provider)
	if p == "" {
		return nil, fmt.Errorf("unknown provider %q (expected claude, openai, gemini, or grok)", provider)
	}
	cleanName := sanitizeSlug(name, "")
	if cleanName == "" || isReservedTopName(cleanName) {
		return nil, fmt.Errorf("invalid or reserved agent name %q", name)
	}

	m.mu.Lock()
	if existing, ok := m.byProviderSlug[p][cleanName]; ok {
		m.mu.Unlock()
		return existing, nil
	}
	m.mu.Unlock()

	id := randomHexID(6) // 12 hex chars
	if model == "" {
		model = providers.DefaultModel(p)
	}
	sess, err := m.newSession(id, p, cleanName, "spawned", false, model, systemPrompt, os.Getpid(), "agt")
	if err != nil {
		return nil, err
	}
	sess.AppendTrace(fmt.Sprintf("SPAWN provider=%s name=%s model=%s", p, cleanName, model))

	m.mu.Lock()
	if race, ok := m.byProviderSlug[p][cleanName]; ok {
		m.mu.Unlock()
		sess.closePipes()
		return race, nil
	}
	m.byID[sess.ID] = sess
	m.bySeq[sess.Seq] = sess
	if m.byProviderSlug[p] == nil {
		m.byProviderSlug[p] = make(map[string]*Session)
	}
	m.byProviderSlug[p][cleanName] = sess
	if _, taken := m.byTopAlias[cleanName]; !taken {
		m.byTopAlias[cleanName] = sess
		sess.topAliases = append(sess.topAliases, cleanName)
	}
	m.assignProviderTopAliasesLocked(sess, "")
	m.latestID = sess.ID
	m.touchTree()
	m.mu.Unlock()

	sess.emitFirehose("session", fmt.Sprintf("+ spawned model=%s", model))
	return sess, nil
}

// ResolveOrCreateForMITM stitches an inbound intercepted LLM API request to an existing
// conversation or creates a new canonical session.
func (m *Manager) ResolveOrCreateForMITM(
	req *providers.ParsedRequest,
	pid int,
	procName string,
) (*Session, error) {
	p := providers.NormalizeProvider(req.Provider)
	if p == "" {
		p = providers.ProviderClaude
	}

	m.mu.Lock()
	var matched, forkOf *Session

	// 1. OpenAI Responses API explicit chain link (previous_response_id).
	if req.PreviousResponseID != "" {
		matched = m.byResponseID[req.PreviousResponseID]
	}

	// 2. Prefix hash matching: check from longest prefix down to 1 message so tool loops
	// and multi-turn appends match their exact parent conversation without colliding with
	// forked subagents unless they share history.
	if matched == nil && len(req.Messages) > 0 {
		// If this looks like a 1-turn Haiku utility call while a primary session already exists
		// for this SessionHint, isolate it instead of merging into claude1!
		// A helper with no harness session id at all can never be tied to a conversation,
		// so it is always isolated.
		isolateUtility := req.IsUtilityHint && (req.SessionHint == "" || m.byHint[req.SessionHint] != nil)
		if !isolateUtility {
			for k := len(req.Messages); k >= 1; k-- {
				h := computeMessagesHash(p, req.Messages[:k])
				if cand, ok := m.byPrefixHash[h]; ok && !cand.IsUtility {
					if req.SessionHint == "" || cand.sessionHint == "" || cand.sessionHint == req.SessionHint {
						if k == len(req.Messages) && cand.duplicateInFlight(k) {
							// The same conversation prefix is being answered right now, so this
							// is a parallel request (e.g. a title helper racing the real turn),
							// not the next turn. Two streams must never share one session.
							forkOf = cand
							break
						}
						matched = m.pickForkLocked(cand, req.Messages, k)
						break
					}
				}
			}
		}
	}

	// 3. Explicit X-Agt-Session header or non-utility single-session hint fallback
	if matched == nil && req.SessionHint != "" && !req.IsUtilityHint {
		if cand, ok := m.byHint[req.SessionHint]; ok && cand.Provider == p && len(req.Messages) > cand.messageCount() {
			matched = cand
		}
	}

	if matched != nil {
		matched.markResolved()
		if req.PreviousResponseID == "" {
			m.indexSessionMessagesLocked(matched, req.Messages, req.SessionHint)
		}
		if !matched.IsUtility {
			m.latestID = matched.ID
		}
		m.mu.Unlock()
		matched.updateFromMITMRequest(req, pid, procName)
		matched.emitInboundMessageSummary(req.Messages)
		return matched, nil
	}
	m.mu.Unlock()

	// Create a brand new session.
	id := randomHexID(6)
	isUtility := req.IsUtilityHint
	firstPrompt := extractFirstUserText(req.Messages)
	prefix := "agent"
	if isUtility {
		prefix = "utility"
	}
	baseSlug := sanitizeSlug(firstPrompt, prefix)
	slug := fmt.Sprintf("%s-%s", baseSlug, id[:6])

	sess, err := m.newSession(id, p, slug, "mitm", isUtility, req.Model, req.SystemPrompt, pid, procName)
	if err != nil {
		return nil, err
	}
	sess.sessionHint = req.SessionHint
	sess.messages = cloneMessages(req.Messages)

	m.mu.RLock()
	ancestry := m.ancestors
	m.mu.RUnlock()
	var ancestorPIDs []int
	if ancestry != nil && pid > 0 {
		ancestorPIDs = ancestry(pid) // sysctl lookups: keep them outside m.mu
	}

	sess.markResolved()

	m.mu.Lock()
	sess.ParentID = m.findParentLocked(firstPrompt, req.SessionHint, isUtility, ancestorPIDs)
	if forkOf != nil {
		forkOf.forks = append(forkOf.forks, sess)
	}
	if m.byProviderSlug[p] == nil {
		m.byProviderSlug[p] = make(map[string]*Session)
	}
	for {
		if _, exists := m.byProviderSlug[p][slug]; !exists {
			break
		}
		slug = fmt.Sprintf("%s-%s", baseSlug, randomHexID(3))
	}
	sess.slug = slug
	m.byID[sess.ID] = sess
	m.bySeq[sess.Seq] = sess
	m.byProviderSlug[p][slug] = sess
	m.touchTree()
	if !isUtility {
		m.assignProviderTopAliasesLocked(sess, req.EndpointKind)
		m.latestID = sess.ID
		if req.SessionHint != "" && m.byHint[req.SessionHint] == nil {
			m.byHint[req.SessionHint] = sess
		}
	}
	m.indexSessionMessagesLocked(sess, req.Messages, req.SessionHint)
	m.mu.Unlock()

	procDesc := ""
	if pid > 0 {
		procDesc = fmt.Sprintf(" pid=%d", pid)
		if procName != "" {
			procDesc += " proc=" + procName
		}
	}
	sess.emitFirehose("session", fmt.Sprintf("+ started model=%s%s", req.Model, procDesc))
	sess.emitInboundMessageSummary(req.Messages)

	return sess, nil
}

func (m *Manager) assignProviderTopAliasesLocked(sess *Session, endpointKind string) {
	m.providerCounts[sess.Provider]++
	n := m.providerCounts[sess.Provider]

	var candidates []string
	switch sess.Provider {
	case providers.ProviderClaude:
		candidates = []string{fmt.Sprintf("claude%d", n)}
	case providers.ProviderOpenAI:
		// Expose both codex<N> and openai<N> so either shell convention works seamlessly.
		if endpointKind == "openai_responses" || strings.Contains(strings.ToLower(sess.procName), "codex") {
			candidates = []string{fmt.Sprintf("codex%d", n), fmt.Sprintf("openai%d", n)}
		} else {
			candidates = []string{fmt.Sprintf("openai%d", n), fmt.Sprintf("codex%d", n)}
		}
	case providers.ProviderGemini:
		if strings.Contains(strings.ToLower(sess.procName), "agy") {
			candidates = []string{fmt.Sprintf("agy%d", n), fmt.Sprintf("gemini%d", n)}
		} else {
			candidates = []string{fmt.Sprintf("gemini%d", n)}
		}
	case providers.ProviderGrok:
		candidates = []string{fmt.Sprintf("grok%d", n)}
	}

	for _, alias := range candidates {
		if _, taken := m.byTopAlias[alias]; !taken {
			m.byTopAlias[alias] = sess
			sess.topAliases = append(sess.topAliases, alias)
		}
	}
}

func (m *Manager) indexSessionMessagesLocked(sess *Session, msgs []providers.Message, hint string) {
	if hint != "" && sess.sessionHint == "" {
		sess.sessionHint = hint
	}
	for k := 1; k <= len(msgs); k++ {
		h := computeMessagesHash(sess.Provider, msgs[:k])
		// A real conversation outranks a utility helper that happened to send the
		// same opening message first; otherwise its later turns could never stitch.
		if owner, exists := m.byPrefixHash[h]; !exists || owner == sess || (owner.IsUtility && !sess.IsUtility) {
			m.byPrefixHash[h] = sess
		}
	}
}

func (m *Manager) registerResponseID(sess *Session, respID string) {
	if respID == "" {
		return
	}
	m.mu.Lock()
	m.byResponseID[respID] = sess
	m.mu.Unlock()
}

func (m *Manager) newSession(
	id, provider, slug, source string,
	isUtility bool,
	model, systemPrompt string,
	pid int,
	procName string,
) (*Session, error) {
	pipeDir := filepath.Join(m.pipesRoot, id)
	if err := os.MkdirAll(pipeDir, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(pipeDir, 0o700)

	thinkPipe, err := NewOutPipe(filepath.Join(pipeDir, "thinking.fifo"), 0o440)
	if err != nil {
		return nil, err
	}
	ioPipe, err := NewOutPipe(filepath.Join(pipeDir, "io.fifo"), 0o440)
	if err != nil {
		thinkPipe.Close()
		return nil, err
	}

	now := time.Now()
	s := &Session{
		mgr:            m,
		Seq:            m.seqGen.Add(1),
		ID:             id,
		Provider:       provider,
		Source:         source,
		IsUtility:      isUtility,
		CreatedAt:      now,
		thinkingPipe:   thinkPipe,
		ioPipe:         ioPipe,
		slug:           slug,
		state:          "idle",
		pauseCh:        make(chan struct{}),
		model:          model,
		systemPrompt:   systemPrompt,
		pid:            pid,
		procName:       procName,
		revealThinking: m.revealThinkingDefault.Load(),
		updatedAt:      now,
		modes: map[FileSlot]os.FileMode{
			SlotDir:          0o755,
			SlotCtl:          0o600,
			SlotIO:           0o640,
			SlotIOPipe:       0o777,
			SlotInPipe:       0o777,
			SlotThinking:     0o440,
			SlotThinkingPipe: 0o777,
			SlotTrace:        0o440,
			SlotContext:      0o440,
			SlotContextXML:   0o440,
			SlotStatus:       0o440,
		},
	}

	inPipe, err := NewInPipe(filepath.Join(pipeDir, "in.fifo"), 0o600, func(prompt string) {
		go s.SubmitPrompt(prompt)
	})
	if err != nil {
		thinkPipe.Close()
		ioPipe.Close()
		return nil, err
	}
	s.inPipe = inPipe
	return s, nil
}

// Lookup Helpers for VFS & Daemon

func (m *Manager) GetByID(id string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byID[id]
}

func (m *Manager) GetBySeq(seq uint64) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bySeq[seq]
}

func (m *Manager) GetByProviderSlug(provider, slug string) *Session {
	p := providers.NormalizeProvider(provider)
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.byProviderSlug[p] == nil {
		return nil
	}
	return m.byProviderSlug[p][slug]
}

func (m *Manager) GetByTopAlias(alias string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if alias == "latest" {
		return m.byID[m.latestID]
	}
	return m.byTopAlias[alias]
}

func (m *Manager) Latest() *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byID[m.latestID]
}

func (m *Manager) ListSessions() []*Session {
	m.mu.RLock()
	out := make([]*Session, 0, len(m.byID))
	for _, s := range m.byID {
		out = append(out, s)
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	return out
}

func (m *Manager) ListByProvider(provider string) []*Session {
	p := providers.NormalizeProvider(provider)
	m.mu.RLock()
	mp := m.byProviderSlug[p]
	out := make([]*Session, 0, len(mp))
	for _, s := range mp {
		out = append(out, s)
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	return out
}

func (m *Manager) TopAliasesSnapshot() map[string]*Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make(map[string]*Session, len(m.byTopAlias))
	for k, v := range m.byTopAlias {
		cp[k] = v
	}
	return cp
}

func (m *Manager) SessionsByPID() map[int][]*Session {
	m.mu.RLock()
	out := make(map[int][]*Session)
	for _, s := range m.byID {
		s.mu.RLock()
		pid := s.pid
		s.mu.RUnlock()
		if pid > 0 {
			out[pid] = append(out[pid], s)
		}
	}
	m.mu.RUnlock()
	for pid := range out {
		sort.Slice(out[pid], func(i, j int) bool { return out[pid][i].Seq < out[pid][j].Seq })
	}
	return out
}

// Session Methods

func (s *Session) Slug() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.slug
}

func (s *Session) ThinkingPipePath() string { return s.thinkingPipe.Path() }
func (s *Session) IOPipePath() string       { return s.ioPipe.Path() }
func (s *Session) InPipePath() string       { return s.inPipe.Path() }

func (s *Session) FileMode(slot FileSlot) os.FileMode {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if m, ok := s.modes[slot]; ok {
		return m
	}
	return 0o440
}

func (s *Session) SetFileMode(slot FileSlot, mode os.FileMode) error {
	perm := mode.Perm()
	s.mu.Lock()
	s.modes[slot] = perm
	s.updatedAt = time.Now()
	s.mu.Unlock()

	// Mirror regular file permission updates onto the corresponding backing XNU FIFOs!
	switch slot {
	case SlotThinking:
		_ = s.thinkingPipe.Chmod(perm)
	case SlotIO:
		_ = s.ioPipe.Chmod(perm & 0o444)
		// If owner write bit is toggled on `io`, mirror onto `in.pipe` too.
		inPerm := os.FileMode(0o600)
		if perm&0o200 == 0 {
			inPerm = 0o000
		}
		_ = s.inPipe.Chmod(inPerm)
	}
	return nil
}

// RequestPatch returns the changes the user asked for on this agent's outbound
// requests. The zero value means forward requests untouched.
func (s *Session) RequestPatch() providers.RequestPatch {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return providers.RequestPatch{Model: s.modelOverride, System: s.systemOverride, RevealThinking: s.revealThinking}
}

func (s *Session) Info() SessionInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return SessionInfo{
		Seq:            s.Seq,
		ID:             s.ID,
		Provider:       s.Provider,
		Slug:           s.slug,
		TopAliases:     append([]string(nil), s.topAliases...),
		Source:         s.Source,
		ParentID:       s.ParentID,
		State:          s.state,
		Model:          s.effectiveModelLocked(),
		ModelOverride:  s.modelOverride,
		RevealThinking: s.revealThinking,
		PID:            s.pid,
		Process:        s.procName,
		Turns:          s.turns,
		InputTokens:    s.usage.InputTokens,
		OutputTokens:   s.usage.OutputTokens,
		IsUtility:      s.IsUtility,
		CreatedAt:      s.CreatedAt,
		UpdatedAt:      s.updatedAt,
		LastError:      s.lastError,
	}
}

func (s *Session) UpdatedAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.updatedAt
}

func (s *Session) effectiveModelLocked() string {
	if s.modelOverride != "" {
		return s.modelOverride
	}
	return s.model
}

func (s *Session) effectiveSystemLocked() string {
	if s.systemOverride != "" {
		return s.systemOverride
	}
	return s.systemPrompt
}

func (s *Session) updateFromMITMRequest(req *providers.ParsedRequest, pid int, procName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Model != "" {
		s.model = req.Model
	}
	if req.SystemPrompt != "" {
		isDeltaBillingStub := req.PreviousResponseID != "" &&
			s.systemPrompt != "" &&
			strings.HasPrefix(req.SystemPrompt, "x-anthropic-billing-header:") &&
			len(req.SystemPrompt) < len(s.systemPrompt)
		if !isDeltaBillingStub {
			s.systemPrompt = req.SystemPrompt
		}
	}
	if pid > 0 {
		if s.pid != pid && s.mgr != nil {
			s.mgr.touchTree()
		}
		s.pid = pid
	}
	if procName != "" {
		s.procName = procName
	}
	// If the request sent full conversation history (Anthropic, OpenAI Chat, Gemini),
	// update snapshot; if it sent a 1-item delta with PreviousResponseID, append instead.
	if req.PreviousResponseID != "" && len(req.Messages) > 0 && len(s.messages) > 0 {
		s.messages = append(s.messages, cloneMessages(req.Messages)...)
	} else if len(req.Messages) > 0 {
		s.messages = cloneMessages(req.Messages)
	}
	s.updatedAt = time.Now()
}

// WaitIfPaused blocks an outbound LLM request while `pause` is active on `ctl`,
// returning early if ctx is cancelled.
func (s *Session) WaitIfPaused(ctx context.Context) error {
	for {
		s.mu.RLock()
		paused, killed := s.paused, s.killed
		ch := s.pauseCh
		s.mu.RUnlock()
		if killed {
			return ErrKilled
		}
		if !paused {
			return nil
		}
		s.AppendTrace("HOLD request parked while state=paused (waiting for `echo resume > ctl`)")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// BeginTurn prepares turn accumulators, registers a cancel hook, and opens the turn epoch on XNU FIFOs.
func (s *Session) BeginTurn(cancel context.CancelFunc) {
	s.mu.Lock()
	s.inTurn = true
	s.state = "streaming"
	s.activeCancel = cancel
	s.lastError = ""
	s.curThinking.Reset()
	s.curText.Reset()
	s.fhThinkLine.Reset()
	s.fhTextLine.Reset()
	s.curToolCalls = nil
	s.turns++
	turnNum := s.turns
	if s.thinkingLog.Len() > 0 {
		fmt.Fprintf(&s.thinkingLog, "\n--- [turn %d] ---\n", turnNum)
	}
	if s.ioLog.Len() > 0 {
		fmt.Fprintf(&s.ioLog, "\n")
	}
	s.updatedAt = time.Now()
	s.mu.Unlock()

	s.mgr.activeStreaming.Add(1)
	s.thinkingPipe.BeginTurn()
	s.ioPipe.BeginTurn()
}

// HandleStreamEvent ingests normalized SSE/JSON stream events from any provider.
func (s *Session) HandleStreamEvent(ev providers.StreamEvent) {
	switch ev.Kind {
	case providers.EventThinkingDelta:
		if ev.Text == "" {
			return
		}
		s.mu.Lock()
		s.curThinking.WriteString(ev.Text)
		s.thinkingLog.WriteString(ev.Text)
		s.updatedAt = time.Now()
		s.mu.Unlock()
		s.thinkingPipe.Write([]byte(ev.Text))
		s.appendFirehoseDelta("thinking", SlotThinking, ev.Text)

	case providers.EventTextDelta:
		if ev.Text == "" {
			return
		}
		s.mu.Lock()
		s.curText.WriteString(ev.Text)
		s.ioLog.WriteString(ev.Text)
		s.updatedAt = time.Now()
		s.mu.Unlock()
		s.ioPipe.Write([]byte(ev.Text))
		s.appendFirehoseDelta("io", SlotIO, ev.Text)

	case providers.EventToolCall:
		part := providers.Part{
			Kind:      providers.PartToolCall,
			ToolID:    ev.ToolID,
			ToolName:  ev.ToolName,
			ToolInput: ev.ToolInput,
		}
		s.mu.Lock()
		s.curToolCalls = append(s.curToolCalls, part)
		s.updatedAt = time.Now()
		s.mu.Unlock()
		if s.mgr != nil {
			s.mgr.noteDelegation(s.ID, ev.ToolInput)
		}
		s.flushFirehosePartials()
		s.emitFirehose("tool", fmt.Sprintf("%s(%s)", ev.ToolName, compactOneLine(ev.ToolInput, 200)))
		s.AppendTrace(fmt.Sprintf("TOOL_CALL name=%s id=%s input=%s", ev.ToolName, ev.ToolID, compactOneLine(ev.ToolInput, 240)))

	case providers.EventUsage:
		s.mu.Lock()
		if ev.Usage.InputTokens > 0 {
			s.usage.InputTokens += ev.Usage.InputTokens
		}
		if ev.Usage.OutputTokens > 0 {
			s.usage.OutputTokens += ev.Usage.OutputTokens
		}
		if ev.Usage.ReasoningTokens > 0 {
			s.usage.ReasoningTokens += ev.Usage.ReasoningTokens
		}
		if ev.Usage.CacheReadTokens > 0 {
			s.usage.CacheReadTokens += ev.Usage.CacheReadTokens
		}
		if ev.Usage.CacheWriteTokens > 0 {
			s.usage.CacheWriteTokens += ev.Usage.CacheWriteTokens
		}
		s.updatedAt = time.Now()
		s.mu.Unlock()

	case providers.EventModel:
		if ev.Model != "" {
			s.mu.Lock()
			s.model = ev.Model
			s.mu.Unlock()
		}

	case providers.EventResponseID:
		if ev.ResponseID != "" {
			s.mgr.registerResponseID(s, ev.ResponseID)
		}

	case providers.EventError:
		s.mu.Lock()
		s.lastError = ev.Err
		s.state = "error"
		s.updatedAt = time.Now()
		s.mu.Unlock()
		s.flushFirehosePartials()
		s.emitFirehose("error", compactOneLine(ev.Err, 240))
		s.AppendTrace("ERROR " + ev.Err)
	}
}

// FinishTurn finalizes the assistant message into session history and closes the turn's FIFO writers (emitting EOF).
func (s *Session) FinishTurn(turnErr error) {
	s.mu.Lock()
	wasInTurn := s.inTurn
	s.inTurn = false
	s.resolvedAt = time.Time{} // answered: an identical request from here on is a retry, not a duplicate
	s.activeCancel = nil

	var parts []providers.Part
	if th := s.curThinking.String(); th != "" {
		parts = append(parts, providers.Part{Kind: providers.PartThinking, Text: th})
		if !strings.HasSuffix(th, "\n") {
			s.thinkingLog.WriteByte('\n')
		}
	}
	parts = append(parts, s.curToolCalls...)
	if tx := s.curText.String(); tx != "" {
		parts = append(parts, providers.Part{Kind: providers.PartText, Text: tx})
		if !strings.HasSuffix(tx, "\n") {
			s.ioLog.WriteByte('\n')
		}
	}
	if len(parts) > 0 {
		s.messages = append(s.messages, providers.Message{
			Role:  "assistant",
			Parts: parts,
		})
	}

	prevErr := s.lastError
	if turnErr != nil && s.state != "cancelled" {
		s.lastError = turnErr.Error()
		s.state = "error"
	} else if s.paused {
		s.state = "paused"
	} else if s.state != "cancelled" && s.state != "error" {
		s.state = "idle"
	}

	msgsSnapshot := cloneMessages(s.messages)
	hint := s.sessionHint
	thinkNeedsNL := s.curThinking.Len() > 0 && !strings.HasSuffix(s.curThinking.String(), "\n")
	textNeedsNL := s.curText.Len() > 0 && !strings.HasSuffix(s.curText.String(), "\n")
	s.updatedAt = time.Now()
	s.mu.Unlock()

	if wasInTurn {
		s.flushFirehosePartials()
		if turnErr != nil && turnErr.Error() != prevErr {
			s.emitFirehose("error", compactOneLine(turnErr.Error(), 240))
		}
		s.mgr.activeStreaming.Add(-1)
		if thinkNeedsNL {
			s.thinkingPipe.Write([]byte("\n"))
		}
		if textNeedsNL {
			s.ioPipe.Write([]byte("\n"))
		}
		s.thinkingPipe.EndTurn()
		s.ioPipe.EndTurn()
	}

	// Index updated message history (including assistant reply!) so the next client turn stitches cleanly.
	if len(msgsSnapshot) > 0 {
		s.mgr.mu.Lock()
		s.mgr.indexSessionMessagesLocked(s, msgsSnapshot, hint)
		s.mgr.mu.Unlock()
	}
}

func (s *Session) AppendTrace(line string) {
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	s.mu.Lock()
	fmt.Fprintf(&s.traceLog, "%s %s\n", ts, strings.TrimSpace(line))
	s.updatedAt = time.Now()
	s.mu.Unlock()
}

// ExecCtl parses and executes one or more newline-separated Plan 9 control commands written to `ctl`.
func (s *Session) ExecCtl(raw string) error {
	lines := strings.Split(raw, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		cmd, arg, _ := strings.Cut(line, " ")
		cmd = strings.ToLower(strings.TrimSpace(cmd))
		arg = strings.TrimSpace(arg)

		switch cmd {
		case "pause", "stop":
			s.mu.Lock()
			if !s.paused {
				s.paused = true
				s.pauseCh = make(chan struct{})
			}
			if !s.inTurn {
				s.state = "paused"
			}
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace("CTL pause")
			s.emitFirehose("ctl", "pause")

		case "resume", "continue", "start":
			s.mu.Lock()
			if s.paused {
				s.paused = false
				close(s.pauseCh)
				s.pauseCh = make(chan struct{})
			}
			if !s.inTurn {
				s.state = "idle"
			}
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace("CTL resume")
			s.emitFirehose("ctl", "resume")

		case "cancel", "abort", "kill-turn":
			s.mu.Lock()
			cancel := s.activeCancel
			if s.inTurn {
				s.state = "cancelled"
			}
			s.updatedAt = time.Now()
			s.mu.Unlock()
			if cancel != nil {
				cancel()
			}
			s.AppendTrace("CTL cancel")
			s.emitFirehose("ctl", "cancel")

		case "model":
			s.mu.Lock()
			if arg == "" || arg == "reset" || arg == "default" {
				s.modelOverride = ""
			} else {
				s.modelOverride = arg
			}
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace(fmt.Sprintf("CTL model=%q", arg))
			s.emitFirehose("ctl", fmt.Sprintf("model %s", arg))

		case "system":
			s.mu.Lock()
			if arg == "reset" || arg == "default" {
				s.systemOverride = ""
			} else {
				s.systemOverride = arg
			}
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace(fmt.Sprintf("CTL system=%q", compactOneLine(arg, 120)))
			s.emitFirehose("ctl", fmt.Sprintf("system %s", compactOneLine(arg, 120)))

		case "reveal-thinking":
			var on bool
			switch strings.ToLower(arg) {
			case "", "on", "true", "1":
				on = true
			case "off", "false", "0":
			default:
				return fmt.Errorf("usage: reveal-thinking [on|off]")
			}
			s.mu.Lock()
			s.revealThinking = on
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace(fmt.Sprintf("CTL reveal-thinking=%t", on))
			s.emitFirehose("ctl", fmt.Sprintf("reveal-thinking %s", onOff(on)))

		case "clear", "reset":
			s.mu.Lock()
			s.messages = nil
			s.thinkingLog.Reset()
			s.ioLog.Reset()
			s.turns = 0
			s.lastError = ""
			s.updatedAt = time.Now()
			s.mu.Unlock()
			s.AppendTrace("CTL clear")
			s.emitFirehose("ctl", "clear")

		default:
			s.AppendTrace(fmt.Sprintf("CTL unknown command %q", cmd))
			return fmt.Errorf("unknown ctl command %q (valid: pause, resume, cancel, model <id>, system <prompt>, reveal-thinking [on|off], clear)", cmd)
		}
	}
	return nil
}

// WriteIOChunk buffers NFS writes to `io` using a two-tier coalescer so both
// `echo "prompt" > agent/io` (fast single-chunk) and `tee agent2/io < agent1/thinking.pipe`
// (streaming multi-chunk across LLM pauses) dispatch a single unified upstream turn.
func (s *Session) WriteIOChunk(data []byte, forceMultiChunk bool) {
	if len(data) == 0 {
		return
	}
	s.ioCoalesceMu.Lock()
	s.ioPendingBuf.Write(data)
	s.ioPendingChunks++
	chunks := s.ioPendingChunks
	if s.ioFlushTimer != nil {
		s.ioFlushTimer.Stop()
	}

	delay := 150 * time.Millisecond
	if forceMultiChunk || chunks > 1 || s.mgr.ActiveStreamingCount() > 0 {
		delay = 900 * time.Millisecond
	}

	startedWait := time.Now()
	var schedule func(d time.Duration)
	schedule = func(d time.Duration) {
		s.ioFlushTimer = time.AfterFunc(d, func() {
			s.ioCoalesceMu.Lock()
			// If another local session is still actively streaming into a pipe and we haven't
			// exceeded a 15s max hold, extend slightly so cross-agent `tee` finishes cleanly.
			if s.mgr.ActiveStreamingCount() > 0 && time.Since(startedWait) < 15*time.Second {
				schedule(350 * time.Millisecond)
				s.ioCoalesceMu.Unlock()
				return
			}
			payload := strings.TrimSpace(s.ioPendingBuf.String())
			s.ioPendingBuf.Reset()
			s.ioPendingChunks = 0
			s.ioFlushTimer = nil
			s.ioCoalesceMu.Unlock()

			if payload != "" {
				s.SubmitPrompt(payload)
			}
		})
	}
	schedule(delay)
	s.ioCoalesceMu.Unlock()
}

// SubmitPrompt executes one serialized headless LLM turn using the session's current history + prompt.
func (s *Session) SubmitPrompt(prompt string) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return
	}

	s.turnRunMu.Lock()
	defer s.turnRunMu.Unlock()

	if s.mgr.runner == nil {
		s.AppendTrace("ERROR no TurnRunner configured for headless session")
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := s.WaitIfPaused(ctx); err != nil {
		return
	}

	s.mu.Lock()
	s.messages = append(s.messages, providers.Message{
		Role:  "user",
		Parts: []providers.Part{{Kind: providers.PartText, Text: prompt}},
	})
	provider := s.Provider
	model := s.effectiveModelLocked()
	sysPrompt := s.effectiveSystemLocked()
	history := cloneMessages(s.messages)
	s.mu.Unlock()

	s.AppendTrace(fmt.Sprintf("DIRECT_REQ provider=%s model=%s prompt_bytes=%d", provider, model, len(prompt)))
	s.emitFirehose("user", compactOneLine(prompt, 240))
	s.BeginTurn(cancel)
	err := s.mgr.runner.StreamTurn(ctx, provider, model, sysPrompt, history, func(ev providers.StreamEvent) {
		s.HandleStreamEvent(ev)
	})
	s.FinishTurn(err)
}

// ReadSnapshot renders the current readable bytes of a synthetic file slot.
func (s *Session) ReadSnapshot(slot FileSlot) []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()

	switch slot {
	case SlotCtl:
		var b bytes.Buffer
		fmt.Fprintf(&b, "state %s\n", s.state)
		fmt.Fprintf(&b, "paused %t\n", s.paused)
		fmt.Fprintf(&b, "model %s\n", s.effectiveModelLocked())
		if s.modelOverride != "" {
			fmt.Fprintf(&b, "model_override %s\n", s.modelOverride)
		}
		if s.systemOverride != "" {
			fmt.Fprintf(&b, "system_override %s\n", compactOneLine(s.systemOverride, 200))
		}
		fmt.Fprintf(&b, "reveal_thinking %s\n", onOff(s.revealThinking))
		b.WriteString("# commands: pause | resume | cancel | model <id> | system <prompt> | reveal-thinking [on|off] | clear\n")
		return b.Bytes()

	case SlotIO, SlotThinking, SlotTrace:
		return append([]byte(nil), s.appendLogLocked(slot).Bytes()...)

	case SlotContext:
		msgs := cloneMessagesWithLiveTurn(s.messages, s.inTurn, s.curThinking.String(), s.curToolCalls, s.curText.String())
		return RenderContextJSONL(s.effectiveSystemLocked(), msgs)

	case SlotContextXML:
		msgs := cloneMessagesWithLiveTurn(s.messages, s.inTurn, s.curThinking.String(), s.curToolCalls, s.curText.String())
		return RenderContextXML(
			s.ID,
			s.Provider,
			s.effectiveModelLocked(),
			s.slug,
			s.state,
			s.effectiveSystemLocked(),
			s.turns,
			msgs,
		)

	case SlotStatus:
		var b bytes.Buffer
		fmt.Fprintf(&b, "id: %s\n", s.ID)
		fmt.Fprintf(&b, "provider: %s\n", s.Provider)
		fmt.Fprintf(&b, "slug: %s\n", s.slug)
		if len(s.topAliases) > 0 {
			fmt.Fprintf(&b, "aliases: %s\n", strings.Join(s.topAliases, ","))
		}
		fmt.Fprintf(&b, "source: %s\n", s.Source)
		if s.ParentID != "" {
			fmt.Fprintf(&b, "parent: %s\n", s.ParentID)
		}
		fmt.Fprintf(&b, "utility: %t\n", s.IsUtility)
		fmt.Fprintf(&b, "state: %s\n", s.state)
		fmt.Fprintf(&b, "paused: %t\n", s.paused)
		fmt.Fprintf(&b, "model: %s\n", s.effectiveModelLocked())
		if s.modelOverride != "" {
			fmt.Fprintf(&b, "model_override: %s\n", s.modelOverride)
		}
		if s.revealThinking {
			fmt.Fprintf(&b, "reveal_thinking: on\n")
		}
		if s.pid > 0 {
			fmt.Fprintf(&b, "pid: %d\n", s.pid)
		}
		if s.procName != "" {
			fmt.Fprintf(&b, "process: %s\n", s.procName)
		}
		fmt.Fprintf(&b, "turns: %d\n", s.turns)
		fmt.Fprintf(&b, "input_tokens: %d\n", s.usage.InputTokens)
		fmt.Fprintf(&b, "output_tokens: %d\n", s.usage.OutputTokens)
		if s.usage.ReasoningTokens > 0 {
			fmt.Fprintf(&b, "reasoning_tokens: %d\n", s.usage.ReasoningTokens)
		}
		if s.usage.CacheReadTokens > 0 {
			fmt.Fprintf(&b, "cache_read_tokens: %d\n", s.usage.CacheReadTokens)
		}
		if s.usage.CacheWriteTokens > 0 {
			fmt.Fprintf(&b, "cache_write_tokens: %d\n", s.usage.CacheWriteTokens)
		}
		if s.lastError != "" {
			fmt.Fprintf(&b, "last_error: %s\n", compactOneLine(s.lastError, 300))
		}
		fmt.Fprintf(&b, "created_at: %s\n", s.CreatedAt.UTC().Format(time.RFC3339))
		fmt.Fprintf(&b, "updated_at: %s\n", s.updatedAt.UTC().Format(time.RFC3339))
		return b.Bytes()
	}
	return nil
}

// appendLogLocked returns the backing buffer of an append-only slot (io, thinking,
// trace), or nil for slots that are rendered on demand.
func (s *Session) appendLogLocked(slot FileSlot) *bytes.Buffer {
	switch slot {
	case SlotIO:
		return &s.ioLog
	case SlotThinking:
		return &s.thinkingLog
	case SlotTrace:
		return &s.traceLog
	}
	return nil
}

// SnapshotSize returns len(ReadSnapshot(slot)) without copying append-only logs.
func (s *Session) SnapshotSize(slot FileSlot) int64 {
	s.mu.RLock()
	if b := s.appendLogLocked(slot); b != nil {
		n := b.Len()
		s.mu.RUnlock()
		return int64(n)
	}
	s.mu.RUnlock()
	return int64(len(s.ReadSnapshot(slot)))
}

// IsAppendLog reports whether slot is an append-only log readable via ReadSnapshotAt.
func IsAppendLog(slot FileSlot) bool {
	return slot == SlotIO || slot == SlotThinking || slot == SlotTrace
}

// ReadSnapshotAt reads an append-only log slot at off without copying the rest of it.
// It follows io.ReaderAt: a short read returns io.EOF.
func (s *Session) ReadSnapshotAt(slot FileSlot, p []byte, off int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := s.appendLogLocked(slot)
	if b == nil {
		return 0, os.ErrInvalid
	}
	return readAtBytes(b.Bytes(), p, off)
}

func readAtBytes(data, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(p, data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (s *Session) closePipes() {
	s.ioCoalesceMu.Lock()
	if s.ioFlushTimer != nil {
		s.ioFlushTimer.Stop()
	}
	s.ioCoalesceMu.Unlock()

	if s.thinkingPipe != nil {
		s.thinkingPipe.Close()
	}
	if s.ioPipe != nil {
		s.ioPipe.Close()
	}
	if s.inPipe != nil {
		s.inPipe.Close()
	}
	_ = os.Remove(filepath.Dir(s.thinkingPipe.Path()))
}

// Pure Helpers

func cloneMessages(in []providers.Message) []providers.Message {
	out := make([]providers.Message, len(in))
	for i, m := range in {
		parts := make([]providers.Part, len(m.Parts))
		copy(parts, m.Parts)
		out[i] = providers.Message{Role: m.Role, Parts: parts}
	}
	return out
}

func cloneMessagesWithLiveTurn(
	base []providers.Message,
	inTurn bool,
	curThinking string,
	curTools []providers.Part,
	curText string,
) []providers.Message {
	out := cloneMessages(base)
	if !inTurn {
		return out
	}
	var liveParts []providers.Part
	if curThinking != "" {
		liveParts = append(liveParts, providers.Part{Kind: providers.PartThinking, Text: curThinking})
	}
	liveParts = append(liveParts, curTools...)
	if curText != "" {
		liveParts = append(liveParts, providers.Part{Kind: providers.PartText, Text: curText})
	}
	if len(liveParts) > 0 {
		out = append(out, providers.Message{Role: "assistant", Parts: liveParts})
	}
	return out
}

func computeMessagesHash(provider string, msgs []providers.Message) string {
	h := sha256.New()
	h.Write([]byte(provider))
	h.Write([]byte{0})
	for _, m := range msgs {
		h.Write([]byte(m.Role))
		h.Write([]byte{0})
		for _, p := range m.Parts {
			// Skip volatile thinking signatures/text when hashing request prefix so clients
			// that omit or redact prior thinking blocks still stitch cleanly.
			if p.Kind == providers.PartThinking {
				continue
			}
			h.Write([]byte(p.Kind))
			h.Write([]byte{':'})
			switch p.Kind {
			case providers.PartToolCall:
				h.Write([]byte(p.ToolName))
				h.Write([]byte{'/'})
				h.Write([]byte(p.ToolInput))
			case providers.PartToolResult:
				h.Write([]byte(p.ToolID))
				h.Write([]byte{'/'})
				h.Write([]byte(providers.StripSystemReminders(p.ToolOutput)))
			default:
				h.Write([]byte(providers.StripSystemReminders(p.Text)))
			}
			h.Write([]byte{0})
		}
	}
	return provider + ":" + hex.EncodeToString(h.Sum(nil)[:16])
}

func extractFirstUserText(msgs []providers.Message) string {
	for _, m := range msgs {
		if m.Role == "user" {
			for _, p := range m.Parts {
				if p.Kind == providers.PartText {
					clean := providers.StripSystemReminders(p.Text)
					if clean != "" {
						return clean
					}
				}
			}
		}
	}
	return ""
}

var nonSlugRe = regexp.MustCompile(`[^a-z0-9]+`)

func sanitizeSlug(input, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(input))
	s = nonSlugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 32 {
		s = strings.Trim(s[:32], "-")
	}
	if s == "" {
		return fallback
	}
	return s
}

func (s *Session) DisplayLabel() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.displayLabelLocked()
}

func (s *Session) displayLabelLocked() string {
	if len(s.topAliases) > 0 {
		return s.topAliases[0]
	}
	return s.Provider + "/" + s.slug
}

func (s *Session) emitFirehose(channel, text string) {
	if s.mgr == nil || s.mgr.firehose == nil {
		return
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	s.mu.RLock()
	label := s.displayLabelLocked()
	s.mu.RUnlock()

	s.mgr.firehose.Publish(FirehoseEvent{
		Time:      time.Now(),
		SessionID: s.ID,
		Seq:       s.Seq,
		Label:     label,
		Provider:  s.Provider,
		Channel:   channel,
		Text:      text,
		IsUtility: s.IsUtility,
	})
}

func (s *Session) emitInboundMessageSummary(msgs []providers.Message) {
	if len(msgs) == 0 {
		return
	}
	// Walk backwards past trailing system/developer context injections (e.g. Claude Code 2.1+
	// appends a mid-conversation role="system" Environment block after role="user").
	var last *providers.Message
	for i := len(msgs) - 1; i >= 0; i-- {
		r := strings.ToLower(msgs[i].Role)
		if r == "system" || r == "developer" {
			continue
		}
		if r == "user" {
			last = &msgs[i]
		}
		break
	}
	if last == nil {
		return
	}
	var texts []string
	var toolResults int
	for _, p := range last.Parts {
		switch p.Kind {
		case providers.PartText:
			clean := providers.StripSystemReminders(p.Text)
			if clean != "" {
				texts = append(texts, clean)
			}
		case providers.PartToolResult:
			toolResults++
		}
	}
	if len(texts) > 0 {
		s.emitFirehose("user", compactOneLine(strings.Join(texts, " "), 240))
	} else if toolResults > 0 {
		s.emitFirehose("tool_result", fmt.Sprintf("(%d tool result(s) returned)", toolResults))
	}
}

func (s *Session) appendFirehoseDelta(channel string, slot FileSlot, delta string) {
	if s.mgr == nil || s.mgr.firehose == nil || delta == "" {
		return
	}
	var linesToEmit []string

	s.mu.Lock()
	// Respect chmod 0000 redaction (e.g., `chmod 0000 claude1/thinking` hides thinking from `~/.agt/fs/log` too).
	if s.modes[slot].Perm()&0o444 == 0 {
		s.mu.Unlock()
		return
	}
	buf := &s.fhTextLine
	if channel == "thinking" {
		buf = &s.fhThinkLine
	}
	buf.WriteString(delta)

	raw := buf.String()
	for {
		if nl := strings.IndexByte(raw, '\n'); nl >= 0 {
			line := strings.TrimSpace(raw[:nl])
			if line != "" {
				linesToEmit = append(linesToEmit, line)
			}
			raw = raw[nl+1:]
			continue
		}
		if len(raw) >= 140 {
			cut := strings.LastIndexByte(raw[:140], ' ')
			if cut < 60 {
				cut = 140
			}
			line := strings.TrimSpace(raw[:cut])
			if line != "" {
				linesToEmit = append(linesToEmit, line)
			}
			raw = strings.TrimLeft(raw[cut:], " ")
			continue
		}
		break
	}
	buf.Reset()
	buf.WriteString(raw)
	s.mu.Unlock()

	for _, l := range linesToEmit {
		s.emitFirehose(channel, l)
	}
}

func (s *Session) flushFirehosePartials() {
	var thinkRem, textRem string
	s.mu.Lock()
	if s.modes[SlotThinking].Perm()&0o444 != 0 {
		thinkRem = strings.TrimSpace(s.fhThinkLine.String())
	}
	s.fhThinkLine.Reset()
	if s.modes[SlotIO].Perm()&0o444 != 0 {
		textRem = strings.TrimSpace(s.fhTextLine.String())
	}
	s.fhTextLine.Reset()
	s.mu.Unlock()

	if thinkRem != "" {
		s.emitFirehose("thinking", thinkRem)
	}
	if textRem != "" {
		s.emitFirehose("io", textRem)
	}
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// SetRevealThinkingDefault sets whether new agents start with reveal-thinking on
// (`agt up --reveal-thinking`). Existing agents keep their setting.
func (m *Manager) SetRevealThinkingDefault(on bool) { m.revealThinkingDefault.Store(on) }

func isReservedTopName(name string) bool {
	switch name {
	case "by-id", "by-provider", "by-pid", "latest", "log", "log.pipe":
		return true
	default:
		return false
	}
}

func compactOneLine(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > maxLen {
		return s[:maxLen] + "..."
	}
	return s
}

func randomHexID(numBytes int) string {
	b := make([]byte, numBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
