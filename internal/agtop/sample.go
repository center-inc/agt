// Package agtop implements `agtop`, a top(1)-style live monitor for agt.
//
// agtop deliberately talks to nothing but the mounted filesystem: it lists
// by-id/ and by-provider/, reads each session's `status`, stats `thinking` and
// `io` to derive a live output rate, tails `log` for per-agent activity, and
// writes `ctl` to pause, resume, or cancel. It therefore works against any
// agt tree, including one exported from another machine.
package agtop

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Agent is one session as read from its `status` file, plus derived live metrics.
type Agent struct {
	ID         string
	Provider   string
	Slug       string
	Aliases    []string
	Source     string
	Parent     string // id of the session that delegated to this one, "" if top-level
	State      string
	Paused     bool
	Utility    bool
	Model      string
	PID        int
	Process    string
	Turns      int
	In         int64
	Out        int64
	Reasoning  int64
	CacheRead  int64
	CacheWrite int64
	LastError  string
	Created    time.Time
	Updated    time.Time

	// Rate is the approximate live output rate in tokens/second, derived from the
	// growth of the `thinking` and `io` files (4 bytes per token). Token counters in
	// `status` only move when a provider reports usage, typically once per turn.
	// Tool-call arguments are not included: the daemon surfaces a tool call only
	// once it is complete, so nothing on the mount grows while one streams.
	Rate float64
	// Hist holds recent Rate samples, oldest first.
	Hist []float64

	// Set by Visible when laying out the hierarchy.
	Depth    int    // 0 for a top-level agent
	Branch   string // tree-drawing prefix for the AGENT column, e.g. "│ └─ "
	Children int    // direct subagents currently shown
}

// Name is the label drawn in the AGENT column, including its tree branch.
func (a Agent) Name() string {
	return a.Branch + a.Label()
}

// Label is the name the firehose log uses for this agent.
func (a Agent) Label() string {
	if len(a.Aliases) > 0 {
		return a.Aliases[0]
	}
	return a.Provider + "/" + a.Slug
}

// LogLine is one parsed line of the firehose `log`.
type LogLine struct {
	Clock   string // HH:MM:SS
	Channel string // "" for session lifecycle lines
	Text    string
}

// Snapshot is one consistent sample of the mount.
type Snapshot struct {
	At     time.Time
	Mount  string
	Agents []Agent
	Lines  map[string][]LogLine // keyed by Agent.Label()
	Err    error
}

const (
	histLen        = 12
	maxLinesPerKey = 200
	bytesPerToken  = 4.0
	logBacklog     = 256 << 10
)

var providerDirs = []string{"claude", "openai", "gemini", "grok"}

// ParseStatus parses the key-value `status` file of a session.
func ParseStatus(data []byte) Agent {
	var a Agent
	sawUtility := false
	for _, line := range strings.Split(string(data), "\n") {
		k, v, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		switch k {
		case "id":
			a.ID = v
		case "provider":
			a.Provider = v
		case "slug":
			a.Slug = v
		case "aliases":
			a.Aliases = strings.Split(v, ",")
		case "source":
			a.Source = v
		case "parent":
			a.Parent = v
		case "utility":
			sawUtility = true
			a.Utility = v == "true"
		case "state":
			a.State = v
		case "paused":
			a.Paused = v == "true"
		case "model":
			a.Model = v
		case "pid":
			a.PID, _ = strconv.Atoi(v)
		case "process":
			a.Process = v
		case "turns":
			a.Turns, _ = strconv.Atoi(v)
		case "input_tokens":
			a.In, _ = strconv.ParseInt(v, 10, 64)
		case "output_tokens":
			a.Out, _ = strconv.ParseInt(v, 10, 64)
		case "reasoning_tokens":
			a.Reasoning, _ = strconv.ParseInt(v, 10, 64)
		case "cache_read_tokens":
			a.CacheRead, _ = strconv.ParseInt(v, 10, 64)
		case "cache_write_tokens":
			a.CacheWrite, _ = strconv.ParseInt(v, 10, 64)
		case "last_error":
			a.LastError = v
		case "created_at":
			a.Created, _ = time.Parse(time.RFC3339, v)
		case "updated_at":
			a.Updated, _ = time.Parse(time.RFC3339, v)
		}
	}
	// Daemons that predate the `utility` field: intercepted helper requests (title,
	// quota probes) are the only intercepted sessions that never get a top-level alias.
	if !sawUtility && a.Source == "mitm" && len(a.Aliases) == 0 {
		a.Utility = true
	}
	return a
}

var logLineRE = regexp.MustCompile(`^(\d\d:\d\d:\d\d)\.\d+ \[([^\]:]+)(?::([a-z_]+))?\] (.*)$`)

// ParseLogLine parses one firehose line: `15:04:05.000 [label:channel] text`.
func ParseLogLine(line string) (label string, ll LogLine, ok bool) {
	m := logLineRE.FindStringSubmatch(line)
	if m == nil {
		return "", LogLine{}, false
	}
	return m[2], LogLine{Clock: m[1], Channel: m[3], Text: m[4]}, true
}

type prevSample struct {
	bytes int64
	at    time.Time
}

// Sampler reads successive Snapshots from a mounted agt tree.
// It is not safe for concurrent use.
type Sampler struct {
	mount  string
	slugID map[string]string // "provider/slug" -> session id
	known  map[string]bool
	prev   map[string]prevSample
	hist   map[string][]float64
	lines  map[string][]LogLine

	logOff    int64
	logPrimed bool
	logTail   string // trailing partial line carried between reads

	now func() time.Time
}

func NewSampler(mount string) *Sampler {
	return &Sampler{
		mount:  mount,
		slugID: make(map[string]string),
		known:  make(map[string]bool),
		prev:   make(map[string]prevSample),
		hist:   make(map[string][]float64),
		lines:  make(map[string][]LogLine),
		now:    time.Now,
	}
}

// Sample takes one snapshot. A missing or unmounted tree yields Snapshot.Err.
func (s *Sampler) Sample() Snapshot {
	now := s.now()
	snap := Snapshot{At: now, Mount: s.mount}

	idEntries, err := os.ReadDir(filepath.Join(s.mount, "by-id"))
	if err != nil {
		snap.Err = fmt.Errorf("not mounted: %s (start it with `agt up`)", s.mount)
		return snap
	}
	for _, e := range idEntries {
		s.known[e.Name()] = true
	}

	// Also walk by-provider/: it is a second, independent listing of the same
	// sessions, so a session missing from one cached directory listing still shows.
	for _, p := range providerDirs {
		entries, err := os.ReadDir(filepath.Join(s.mount, "by-provider", p))
		if err != nil {
			continue
		}
		for _, e := range entries {
			name := e.Name()
			if name == "log" || name == "log.pipe" {
				continue
			}
			key := p + "/" + name
			if _, seen := s.slugID[key]; seen {
				continue
			}
			data, err := os.ReadFile(filepath.Join(s.mount, "by-provider", p, name, "status"))
			if err != nil {
				continue
			}
			if id := ParseStatus(data).ID; id != "" {
				s.slugID[key] = id
				s.known[id] = true
			}
		}
	}

	for id := range s.known {
		dir := filepath.Join(s.mount, "by-id", id)
		data, err := os.ReadFile(filepath.Join(dir, "status"))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				s.forget(id)
			}
			continue
		}
		a := ParseStatus(data)
		if a.ID == "" {
			a.ID = id
		}

		var total int64
		for _, f := range []string{"thinking", "io"} {
			if fi, err := os.Stat(filepath.Join(dir, f)); err == nil {
				total += fi.Size()
			}
		}
		if p, ok := s.prev[id]; ok {
			if dt := now.Sub(p.at).Seconds(); dt > 0 && total > p.bytes {
				a.Rate = float64(total-p.bytes) / bytesPerToken / dt
			}
		}
		s.prev[id] = prevSample{bytes: total, at: now}

		h := append(s.hist[id], a.Rate)
		if len(h) > histLen {
			h = h[len(h)-histLen:]
		}
		s.hist[id] = h
		a.Hist = append([]float64(nil), h...)

		snap.Agents = append(snap.Agents, a)
	}
	sort.Slice(snap.Agents, func(i, j int) bool { return snap.Agents[i].ID < snap.Agents[j].ID })

	s.readLog()
	snap.Lines = make(map[string][]LogLine, len(s.lines))
	for k, v := range s.lines {
		snap.Lines[k] = append([]LogLine(nil), v...)
	}
	return snap
}

func (s *Sampler) forget(id string) {
	delete(s.known, id)
	delete(s.prev, id)
	delete(s.hist, id)
	for k, v := range s.slugID {
		if v == id {
			delete(s.slugID, k)
		}
	}
}

// readLog consumes whatever was appended to the firehose `log` since the last call.
func (s *Sampler) readLog() {
	f, err := os.Open(filepath.Join(s.mount, "log"))
	if err != nil {
		return
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return
	}
	size := fi.Size()

	skipPartial := false
	switch {
	case !s.logPrimed:
		s.logPrimed = true
		if size > logBacklog {
			s.logOff = size - logBacklog
			skipPartial = true
		}
	case size < s.logOff:
		// The log shrank: the daemon restarted. Start over.
		s.logOff, s.logTail = 0, ""
		s.lines = make(map[string][]LogLine)
	}
	if size <= s.logOff {
		return
	}

	buf := make([]byte, size-s.logOff)
	n, err := f.ReadAt(buf, s.logOff)
	if n == 0 || (err != nil && err != io.EOF) {
		return
	}
	s.logOff += int64(n)

	text := s.logTail + string(buf[:n])
	if skipPartial {
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			text = text[i+1:]
		}
	}
	last := strings.LastIndexByte(text, '\n')
	if last < 0 {
		s.logTail = text
		return
	}
	s.logTail = text[last+1:]
	for _, line := range strings.Split(text[:last], "\n") {
		label, ll, ok := ParseLogLine(line)
		if !ok {
			continue
		}
		ls := append(s.lines[label], ll)
		if len(ls) > maxLinesPerKey {
			ls = ls[len(ls)-maxLinesPerKey:]
		}
		s.lines[label] = ls
	}
}

// WriteCtl sends one control command (pause, resume, cancel, ...) to a session.
func WriteCtl(mount, id, cmd string) error {
	f, err := os.OpenFile(filepath.Join(mount, "by-id", id, "ctl"), os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(cmd + "\n"); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
