package session

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// ErrKilled is returned to requests parked on a session that was killed.
var ErrKilled = errors.New("agent was killed")

// Find resolves a user-supplied agent reference: an exact ID, a top-level alias
// (claude1, worker1, latest), a slug, or a unique ID prefix (at least 4 chars).
func (m *Manager) Find(target string) (*Session, error) {
	target = strings.ToLower(strings.TrimSpace(target))
	if target == "" {
		return nil, fmt.Errorf("no agent given")
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if s := m.byID[target]; s != nil {
		return s, nil
	}
	if target == "latest" {
		if s := m.byID[m.latestID]; s != nil {
			return s, nil
		}
	}
	if s := m.byTopAlias[target]; s != nil {
		return s, nil
	}

	var matches []*Session
	for _, bySlug := range m.byProviderSlug {
		if s := bySlug[target]; s != nil {
			matches = append(matches, s)
		}
	}
	if len(matches) == 0 && len(target) >= 4 {
		for id, s := range m.byID {
			if strings.HasPrefix(id, target) {
				matches = append(matches, s)
			}
		}
	}
	switch len(matches) {
	case 0:
		return nil, fmt.Errorf("no agent named %q (see `agt ls`)", target)
	case 1:
		return matches[0], nil
	default:
		ids := make([]string, len(matches))
		for i, s := range matches {
			ids[i] = s.Provider + "/" + s.ID
		}
		sort.Strings(ids)
		return nil, fmt.Errorf("%q is ambiguous (%s); use the ID", target, strings.Join(ids, ", "))
	}
}

// Kill cancels any in-flight turn, rejects requests parked by `pause`, closes the
// session's pipes, and removes it from the tree. It does not signal the client
// process: an intercepted client that keeps talking reappears as a new agent.
func (m *Manager) Kill(id string) (*Session, error) {
	m.mu.Lock()
	s := m.byID[id]
	if s == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("no agent with ID %q", id)
	}
	delete(m.byID, id)
	delete(m.bySeq, s.Seq)
	if bySlug := m.byProviderSlug[s.Provider]; bySlug != nil {
		for k, v := range bySlug {
			if v == s {
				delete(bySlug, k)
			}
		}
	}
	for _, idx := range []map[string]*Session{m.byTopAlias, m.byHint, m.byPrefixHash, m.byResponseID} {
		for k, v := range idx {
			if v == s {
				delete(idx, k)
			}
		}
	}
	for _, other := range m.byID {
		if len(other.forks) == 0 {
			continue
		}
		kept := other.forks[:0]
		for _, f := range other.forks {
			if f != s {
				kept = append(kept, f)
			}
		}
		other.forks = kept
	}
	if m.latestID == id {
		m.latestID = ""
		var best uint64
		for oid, o := range m.byID {
			if o.Seq > best {
				best, m.latestID = o.Seq, oid
			}
		}
	}
	m.touchTree()
	m.mu.Unlock()

	s.mu.Lock()
	s.killed = true
	cancel := s.activeCancel
	if s.paused {
		s.paused = false
		close(s.pauseCh) // wake parked requests; WaitIfPaused sees killed
		s.pauseCh = make(chan struct{})
	}
	s.state = "killed"
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	s.AppendTrace("KILL")
	s.emitFirehose("session", "- killed")
	s.closePipes()
	return s, nil
}

// utilityIdleTTL is how long a utility helper session (Claude Code's one-turn
// quota, title, and summary probes) stays around after its last activity. They
// are hidden from `log` and agtop by default, so without reaping they
// would accumulate for the life of the daemon.
const utilityIdleTTL = 5 * time.Minute

func (m *Manager) reapLoop() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-m.reapStop:
			return
		case now := <-t.C:
			m.ReapIdleUtility(now, utilityIdleTTL)
		}
	}
}

// ReapIdleUtility kills utility helper sessions idle for longer than maxIdle and
// returns how many it removed. Conversations are never reaped.
func (m *Manager) ReapIdleUtility(now time.Time, maxIdle time.Duration) int {
	m.mu.RLock()
	var stale []string
	for id, s := range m.byID {
		if !s.IsUtility {
			continue
		}
		s.mu.RLock()
		idle := !s.inTurn && now.Sub(s.updatedAt) > maxIdle
		s.mu.RUnlock()
		if idle {
			stale = append(stale, id)
		}
	}
	m.mu.RUnlock()

	n := 0
	for _, id := range stale {
		if _, err := m.Kill(id); err == nil {
			n++
		}
	}
	return n
}
