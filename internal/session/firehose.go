package session

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/center-inc/agt/internal/providers"
)

// FirehoseEvent is a structured activity record emitted across the agt subtree.
type FirehoseEvent struct {
	Time      time.Time `json:"time"`
	SessionID string    `json:"session_id"`
	Seq       uint64    `json:"seq"`
	Label     string    `json:"label"`    // e.g. "claude1" or "claude/fix-auth"
	Provider  string    `json:"provider"` // "claude", "openai", "gemini"
	Channel   string    `json:"channel"`  // "session", "user", "thinking", "tool", "io", "ctl", "error"
	Text      string    `json:"text"`
	IsUtility bool      `json:"is_utility,omitempty"`
}

// FormatLine formats a FirehoseEvent as a clean single-line plaintext log entry
// suitable for `tail -f ~/.agt/fs/log` and `cat ~/.agt/fs/log.pipe`.
func (e FirehoseEvent) FormatLine() string {
	ts := e.Time.Local().Format("15:04:05.000")
	tag := e.Label
	if e.Channel != "" && e.Channel != "session" {
		tag = e.Label + ":" + e.Channel
	}
	clean := strings.ReplaceAll(strings.ReplaceAll(e.Text, "\r", ""), "\n", " ")
	return fmt.Sprintf("%s [%s] %s\n", ts, tag, clean)
}

// StreamPipe manages a continuous XNU named FIFO (e.g. `log.pipe`) that stays open
// across turns and sessions without emitting per-turn EOFs.
type StreamPipe struct {
	path string

	mu       sync.Mutex
	mode     os.FileMode
	closed   bool
	queue    bytes.Buffer
	notifyCh chan struct{}
	doneCh   chan struct{}
}

const maxStreamPipePending = 512 * 1024

func NewStreamPipe(path string, mode os.FileMode) (*StreamPipe, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(path)
	if err := syscall.Mkfifo(path, uint32(mode.Perm())); err != nil {
		return nil, err
	}
	if err := os.Chmod(path, mode.Perm()); err != nil {
		_ = os.Remove(path)
		return nil, err
	}

	sp := &StreamPipe{
		path:     path,
		mode:     mode.Perm(),
		notifyCh: make(chan struct{}, 1),
		doneCh:   make(chan struct{}),
	}
	go sp.loop()
	return sp, nil
}

func (sp *StreamPipe) Path() string { return sp.path }

func (sp *StreamPipe) Write(data []byte) {
	if len(data) == 0 {
		return
	}
	sp.mu.Lock()
	if sp.closed {
		sp.mu.Unlock()
		return
	}
	if sp.queue.Len()+len(data) > maxStreamPipePending {
		// Drop oldest unread bytes if no FIFO reader is attached or reader stalled.
		sp.queue.Reset()
	}
	_, _ = sp.queue.Write(data)
	sp.mu.Unlock()

	select {
	case sp.notifyCh <- struct{}{}:
	default:
	}
}

func (sp *StreamPipe) Close() {
	sp.mu.Lock()
	if sp.closed {
		sp.mu.Unlock()
		return
	}
	sp.closed = true
	sp.mu.Unlock()
	select {
	case sp.notifyCh <- struct{}{}:
	default:
	}
	<-sp.doneCh
	_ = os.Remove(sp.path)
}

func (sp *StreamPipe) tryOpenWriter() *os.File {
	sp.mu.Lock()
	if sp.closed || sp.mode&0o444 == 0 {
		sp.mu.Unlock()
		return nil
	}
	curMode := sp.mode
	if curMode&0o200 == 0 {
		_ = os.Chmod(sp.path, curMode|0o200)
	}
	fd, err := syscall.Open(sp.path, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if curMode&0o200 == 0 {
		_ = os.Chmod(sp.path, curMode)
	}
	sp.mu.Unlock()
	if err != nil {
		return nil
	}
	_ = syscall.SetNonblock(fd, false)
	return os.NewFile(uintptr(fd), sp.path)
}

func (sp *StreamPipe) loop() {
	defer close(sp.doneCh)

	var wf *os.File
	closeWriter := func() {
		if wf != nil {
			_ = wf.Close()
			wf = nil
		}
	}
	defer closeWriter()

	// Event-driven: the writer end is only opened when there is data to send. A
	// `cat log.pipe` that attaches while things are quiet blocks in open(2) until the
	// next event, which is when it would first see output anyway. This avoids
	// polling the FIFO (open + two chmods) every few ms while the daemon is idle.
	for {
		sp.mu.Lock()
		closed := sp.closed
		hasData := sp.queue.Len() > 0
		sp.mu.Unlock()

		if closed {
			return
		}

		if wf == nil {
			if f := sp.tryOpenWriter(); f != nil {
				wf = f
				// Fresh reader just attached; start clean from current live point unless bytes just queued.
			} else if hasData {
				// No reader is currently open on the FIFO; discard queued pipe bytes so a future
				// `cat log.pipe` sees live events rather than stale backlog (`log` holds history!).
				sp.mu.Lock()
				sp.queue.Reset()
				sp.mu.Unlock()
			}
		}

		if wf != nil {
			sp.mu.Lock()
			var chunk []byte
			if sp.queue.Len() > 0 {
				chunk = append([]byte(nil), sp.queue.Bytes()...)
				sp.queue.Reset()
			}
			sp.mu.Unlock()

			if len(chunk) > 0 {
				if _, err := wf.Write(chunk); err != nil {
					closeWriter()
				}
			}
		}

		<-sp.notifyCh
	}
}

// Firehose multiplexes activity from all sessions under ~/.agt/fs into:
//   - append-only plaintext logs (`~/.agt/fs/log` & `~/.agt/fs/by-provider/<p>/log`), backed by
//     files under the pipes dir so they keep the whole daemon run without growing memory
//   - continuous XNU FIFOs (`~/.agt/fs/log.pipe` & `~/.agt/fs/by-provider/<p>/log.pipe`)
//   - live structured subscribers (`agt tail`)
type Firehose struct {
	mu          sync.RWMutex
	bootTime    time.Time
	allLog      *logFile
	allUpdated  time.Time
	provLog     map[string]*logFile
	provUpdated map[string]time.Time
	recent      []FirehoseEvent

	allPipe   *StreamPipe
	provPipes map[string]*StreamPipe

	subMu sync.Mutex
	subs  map[uint64]chan FirehoseEvent
	subID uint64
}

const maxFirehoseRecentEvents = 1000

// logFile is an append-only on-disk log. Size is tracked in memory so stat and
// reads never need a syscall beyond pread.
type logFile struct {
	f    *os.File
	size int64
}

func openLogFile(path string) (*logFile, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &logFile{f: f}, nil
}

func (l *logFile) append(b []byte) {
	if n, err := l.f.WriteAt(b, l.size); err == nil {
		l.size += int64(n)
	}
}

func (l *logFile) readAt(p []byte, off int64) (int, error) {
	if off >= l.size {
		return 0, io.EOF
	}
	if rem := l.size - off; int64(len(p)) > rem {
		p = p[:rem]
		n, err := l.f.ReadAt(p, off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return l.f.ReadAt(p, off)
}

func (l *logFile) close() {
	_ = l.f.Close()
	_ = os.Remove(l.f.Name())
}

func NewFirehose(pipesRoot string) (*Firehose, error) {
	fhDir := filepath.Join(pipesRoot, "_firehose")
	if err := os.MkdirAll(fhDir, 0o700); err != nil {
		return nil, err
	}
	allPipe, err := NewStreamPipe(filepath.Join(fhDir, "all.fifo"), 0o440)
	if err != nil {
		return nil, err
	}

	allLog, err := openLogFile(filepath.Join(fhDir, "all.log"))
	if err != nil {
		allPipe.Close()
		return nil, err
	}

	provPipes := make(map[string]*StreamPipe)
	provLog := make(map[string]*logFile)
	provUpdated := make(map[string]time.Time)
	now := time.Now()

	for _, p := range []string{providers.ProviderClaude, providers.ProviderOpenAI, providers.ProviderGemini} {
		sp, pErr := NewStreamPipe(filepath.Join(fhDir, p+".fifo"), 0o440)
		var lf *logFile
		if pErr == nil {
			if lf, pErr = openLogFile(filepath.Join(fhDir, p+".log")); pErr != nil {
				sp.Close()
			}
		}
		if pErr != nil {
			allPipe.Close()
			allLog.close()
			for _, created := range provPipes {
				created.Close()
			}
			for _, created := range provLog {
				created.close()
			}
			return nil, pErr
		}
		provPipes[p] = sp
		provLog[p] = lf
		provUpdated[p] = now
	}

	return &Firehose{
		bootTime:    now,
		allLog:      allLog,
		allUpdated:  now,
		provLog:     provLog,
		provUpdated: provUpdated,
		allPipe:     allPipe,
		provPipes:   provPipes,
		subs:        make(map[uint64]chan FirehoseEvent),
	}, nil
}

func (f *Firehose) Close() {
	if f == nil {
		return
	}
	if f.allPipe != nil {
		f.allPipe.Close()
	}
	for _, p := range f.provPipes {
		p.Close()
	}
	f.subMu.Lock()
	for id, ch := range f.subs {
		delete(f.subs, id)
		close(ch)
	}
	f.subMu.Unlock()

	f.mu.Lock()
	if f.allLog != nil {
		f.allLog.close()
	}
	for _, l := range f.provLog {
		l.close()
	}
	f.mu.Unlock()
}

func (f *Firehose) AllPipePath() string {
	return f.allPipe.Path()
}

func (f *Firehose) ProviderPipePath(provider string) string {
	p := providers.NormalizeProvider(provider)
	if sp, ok := f.provPipes[p]; ok {
		return sp.Path()
	}
	return ""
}

func (f *Firehose) Publish(ev FirehoseEvent) {
	if f == nil {
		return
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}

	// Broadcast to structured subscribers (`agt tail`) first, including utility flag so CLI can filter.
	f.subMu.Lock()
	for _, ch := range f.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	f.subMu.Unlock()

	// Keep utility helper sessions (e.g. Claude Code 1-turn Haiku title/quota probes) out of default `log` files.
	if ev.IsUtility {
		return
	}

	lineBytes := []byte(ev.FormatLine())

	f.mu.Lock()
	if len(f.recent) >= maxFirehoseRecentEvents {
		copy(f.recent, f.recent[1:])
		f.recent[len(f.recent)-1] = ev
	} else {
		f.recent = append(f.recent, ev)
	}

	f.allLog.append(lineBytes)
	f.allUpdated = ev.Time

	if pl, ok := f.provLog[ev.Provider]; ok {
		pl.append(lineBytes)
		f.provUpdated[ev.Provider] = ev.Time
	}
	f.mu.Unlock()

	f.allPipe.Write(lineBytes)
	if sp, ok := f.provPipes[ev.Provider]; ok {
		sp.Write(lineBytes)
	}
}

// ReadLog returns the current plaintext log snapshot and mtime for root ("") or a normalized provider.
func (f *Firehose) ReadLog(provider string) ([]byte, time.Time) {
	if f == nil {
		return nil, time.Now()
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	l, mtime := f.allLog, f.allUpdated
	if provider != "" {
		p := providers.NormalizeProvider(provider)
		pl, ok := f.provLog[p]
		if !ok {
			return nil, f.bootTime
		}
		l, mtime = pl, f.provUpdated[p]
	}
	buf := make([]byte, l.size)
	n, _ := l.readAt(buf, 0)
	return buf[:n], mtime
}

// ReadLogAt reads the plaintext log for root ("") or a provider at off.
// A short read returns io.EOF.
func (f *Firehose) ReadLogAt(provider string, p []byte, off int64) (int, error) {
	if f == nil {
		return 0, io.EOF
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if provider == "" {
		return f.allLog.readAt(p, off)
	}
	if pl, ok := f.provLog[providers.NormalizeProvider(provider)]; ok {
		return pl.readAt(p, off)
	}
	return 0, io.EOF
}

// StatLog returns the current byte length and mtime without copying the buffer.
func (f *Firehose) StatLog(provider string) (int64, time.Time) {
	if f == nil {
		return 0, time.Now()
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if provider == "" {
		return f.allLog.size, f.allUpdated
	}
	p := providers.NormalizeProvider(provider)
	if pl, ok := f.provLog[p]; ok {
		return pl.size, f.provUpdated[p]
	}
	return 0, f.bootTime
}

// Subscribe returns recent events (up to backlogCount) plus a live channel and an unsubscribe func.
func (f *Firehose) Subscribe(backlogCount int) ([]FirehoseEvent, <-chan FirehoseEvent, func()) {
	f.mu.RLock()
	var backlog []FirehoseEvent
	if backlogCount > 0 && len(f.recent) > 0 {
		start := 0
		if len(f.recent) > backlogCount {
			start = len(f.recent) - backlogCount
		}
		backlog = append([]FirehoseEvent(nil), f.recent[start:]...)
	}
	f.mu.RUnlock()

	ch := make(chan FirehoseEvent, 256)
	f.subMu.Lock()
	f.subID++
	id := f.subID
	f.subs[id] = ch
	f.subMu.Unlock()

	unsub := func() {
		f.subMu.Lock()
		if existing, ok := f.subs[id]; ok {
			delete(f.subs, id)
			close(existing)
		}
		f.subMu.Unlock()
	}
	return backlog, ch, unsub
}
