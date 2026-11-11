package session

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// OutPipe manages a real macOS/XNU named FIFO (e.g. thinking.fifo, io.fifo)
// that blocks readers until a turn streams bytes and delivers a clean EOF at the
// end of every turn (including 0-byte / error / cancelled turns).
type OutPipe struct {
	path string

	mu       sync.Mutex
	mode     os.FileMode
	closed   bool
	turnSeq  uint64
	inTurn   bool
	turnBuf  []byte
	notifyCh chan struct{}
	doneCh   chan struct{}
}

func NewOutPipe(path string, mode os.FileMode) (*OutPipe, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(path)
	if err := syscall.Mkfifo(path, uint32(mode.Perm())); err != nil {
		return nil, err
	}
	// Enforce exact mode regardless of process umask.
	if err := os.Chmod(path, mode.Perm()); err != nil {
		_ = os.Remove(path)
		return nil, err
	}

	p := &OutPipe{
		path:     path,
		mode:     mode.Perm(),
		notifyCh: make(chan struct{}, 1),
		doneCh:   make(chan struct{}),
	}
	go p.loop()
	return p, nil
}

func (p *OutPipe) Path() string { return p.path }

func (p *OutPipe) Chmod(mode os.FileMode) error {
	p.mu.Lock()
	p.mode = mode.Perm()
	p.mu.Unlock()
	return os.Chmod(p.path, mode.Perm())
}

func (p *OutPipe) signal() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

// BeginTurn starts a new streaming turn epoch on this FIFO.
func (p *OutPipe) BeginTurn() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.turnSeq++
	p.inTurn = true
	p.turnBuf = p.turnBuf[:0]
	p.mu.Unlock()
	p.signal()
}

// Write appends streaming delta bytes to the active turn buffer for FIFO consumers.
func (p *OutPipe) Write(data []byte) {
	if len(data) == 0 {
		return
	}
	p.mu.Lock()
	if p.closed || !p.inTurn {
		p.mu.Unlock()
		return
	}
	p.turnBuf = append(p.turnBuf, data...)
	p.mu.Unlock()
	p.signal()
}

// EndTurn marks the current turn complete so any attached (or waiting) FIFO reader
// receives all remaining turn bytes followed immediately by kernel EOF.
func (p *OutPipe) EndTurn() {
	p.mu.Lock()
	if p.closed || !p.inTurn {
		p.mu.Unlock()
		return
	}
	p.inTurn = false
	p.mu.Unlock()
	p.signal()
}

func (p *OutPipe) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.inTurn = false
	p.mu.Unlock()
	p.signal()
	<-p.doneCh
	_ = os.Remove(p.path)
}

func (p *OutPipe) tryOpenWriter() *os.File {
	p.mu.Lock()
	if p.closed || p.mode&0o444 == 0 {
		p.mu.Unlock()
		return nil
	}
	curMode := p.mode
	// Temporarily grant owner write bit so unprivileged agtd (same UID) can open O_WRONLY,
	// then immediately restore the read-only mode (e.g. 0440) on the FIFO inode.
	if curMode&0o200 == 0 {
		_ = os.Chmod(p.path, curMode|0o200)
	}
	fd, err := syscall.Open(p.path, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if curMode&0o200 == 0 {
		_ = os.Chmod(p.path, curMode)
	}
	p.mu.Unlock()
	if err != nil {
		return nil
	}
	// Switch to blocking mode on the opened pipe descriptor so multi-KB writes
	// never drop bytes with EAGAIN while our dedicated OutPipe goroutine drains.
	_ = syscall.SetNonblock(fd, false)
	return os.NewFile(uintptr(fd), p.path)
}

func (p *OutPipe) loop() {
	defer close(p.doneCh)

	var (
		wf          *os.File
		activeTurn  uint64
		sentOffset  int
		readerBroke bool
	)

	closeWriter := func() {
		if wf != nil {
			_ = wf.Close()
			wf = nil
		}
	}
	defer closeWriter()

	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()

	for {
		p.mu.Lock()
		closed := p.closed
		seq := p.turnSeq
		inTurn := p.inTurn
		var pending []byte
		if seq != activeTurn {
			// A new turn started; close any previous turn's writer first so the prior turn gets EOF.
			p.mu.Unlock()
			closeWriter()
			activeTurn = seq
			sentOffset = 0
			readerBroke = false
			p.mu.Lock()
			closed = p.closed
			inTurn = p.inTurn
		}
		if sentOffset < len(p.turnBuf) {
			pending = append([]byte(nil), p.turnBuf[sentOffset:]...)
		}
		p.mu.Unlock()

		if closed {
			return
		}

		// Attempt to connect to a waiting FIFO reader whenever a turn is active
		// or just finished without having connected yet (zero-token / fast turn pulse).
		if activeTurn > 0 && wf == nil && !readerBroke {
			if f := p.tryOpenWriter(); f != nil {
				wf = f
			}
		}

		if wf != nil && len(pending) > 0 {
			n, err := wf.Write(pending)
			if n > 0 {
				sentOffset += n
			}
			if err != nil {
				// Reader closed early (EPIPE); close writer and wait for next turn.
				closeWriter()
				readerBroke = true
			}
		}

		// If the turn has ended and we've flushed everything (or tried pulsing), close wf to emit EOF!
		if activeTurn > 0 && !inTurn {
			p.mu.Lock()
			allFlushed := sentOffset >= len(p.turnBuf) || wf == nil
			sameTurn := p.turnSeq == activeTurn && !p.inTurn
			p.mu.Unlock()
			if sameTurn && allFlushed {
				if wf == nil && !readerBroke {
					// Final non-blocking pulse in case a reader was blocked on open(O_RDONLY)
					// during a 0-token/cancelled turn.
					if f := p.tryOpenWriter(); f != nil {
						if len(pending) > 0 {
							_, _ = f.Write(pending)
						}
						_ = f.Close()
					}
				} else {
					closeWriter()
				}
				// Mark this turn settled until BeginTurn increments turnSeq.
				readerBroke = true
			}
		}

		select {
		case <-p.notifyCh:
		case <-ticker.C:
		}
	}
}

// InPipe manages a writable XNU FIFO (in.fifo, 0600) where each writer session
// (up to writer EOF) is read in full and dispatched as a single prompt turn.
type InPipe struct {
	path      string
	onMessage func(prompt string)

	mu     sync.Mutex
	closed bool
	doneCh chan struct{}
}

func NewInPipe(path string, mode os.FileMode, onMessage func(prompt string)) (*InPipe, error) {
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

	ip := &InPipe{
		path:      path,
		onMessage: onMessage,
		doneCh:    make(chan struct{}),
	}
	go ip.loop()
	return ip, nil
}

func (ip *InPipe) Path() string { return ip.path }

func (ip *InPipe) Chmod(mode os.FileMode) error {
	return os.Chmod(ip.path, mode.Perm())
}

func (ip *InPipe) Close() {
	ip.mu.Lock()
	if ip.closed {
		ip.mu.Unlock()
		return
	}
	ip.closed = true
	ip.mu.Unlock()

	// Unblock open(O_RDONLY) in loop() by briefly opening O_WRONLY|O_NONBLOCK.
	if fd, err := syscall.Open(ip.path, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0); err == nil {
		_ = syscall.Close(fd)
	}
	<-ip.doneCh
	_ = os.Remove(ip.path)
}

func (ip *InPipe) loop() {
	defer close(ip.doneCh)
	for {
		ip.mu.Lock()
		if ip.closed {
			ip.mu.Unlock()
			return
		}
		ip.mu.Unlock()

		f, err := os.OpenFile(ip.path, os.O_RDONLY, 0)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			ip.mu.Lock()
			closed := ip.closed
			ip.mu.Unlock()
			if closed {
				return
			}
			time.Sleep(25 * time.Millisecond)
			continue
		}

		data, _ := io.ReadAll(f)
		_ = f.Close()

		ip.mu.Lock()
		closed := ip.closed
		ip.mu.Unlock()
		if closed {
			return
		}

		prompt := strings.TrimSpace(string(data))
		if prompt != "" && ip.onMessage != nil {
			ip.onMessage(prompt)
		}
	}
}
