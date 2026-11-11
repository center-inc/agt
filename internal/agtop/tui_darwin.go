//go:build darwin

package agtop

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Main runs agtop with the given command-line arguments.
func Main(args []string, defaultMount string) error {
	fs := flag.NewFlagSet("agtop", flag.ContinueOnError)
	mount := fs.String("mount", defaultMount, "mounted agt directory")
	interval := fs.Duration("d", time.Second, "refresh interval")
	all := fs.Bool("all", false, "show utility helper sessions (title and quota probes)")
	flat := fs.Bool("flat", false, "do not nest subagents under their parent")
	once := fs.Bool("once", false, "print one frame and exit")
	noColor := fs.Bool("no-color", false, "disable ANSI colors")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *interval < 100*time.Millisecond {
		*interval = 100 * time.Millisecond
	}

	stdoutTTY := isTTY(os.Stdout)
	view := View{
		ShowUtility: *all,
		Flat:        *flat,
		Color:       !*noColor && os.Getenv("NO_COLOR") == "" && stdoutTTY,
	}
	sampler := NewSampler(*mount)

	if *once || !stdoutTTY || !isTTY(os.Stdin) {
		// Two samples a beat apart so the rate columns mean something.
		sampler.Sample()
		time.Sleep(400 * time.Millisecond)
		snap := sampler.Sample()
		w, h := 140, len(Visible(snap, view))+18
		if stdoutTTY {
			w, _ = termSize()
		}
		for _, l := range Render(snap, view, w, h) {
			fmt.Println(strings.TrimRight(l, " "))
		}
		if snap.Err != nil {
			return snap.Err
		}
		return nil
	}
	return runInteractive(sampler, view, *mount, *interval)
}

// splitKeys breaks one read from the terminal into keys: a typed-ahead burst or a
// paste arrives as several bytes, and an arrow key as one ESC [ X / ESC O X sequence.
func splitKeys(b []byte) []string {
	var out []string
	for i := 0; i < len(b); {
		if b[i] == 0x1b && i+2 < len(b) && (b[i+1] == '[' || b[i+1] == 'O') {
			out = append(out, string(b[i:i+3]))
			i += 3
			continue
		}
		out = append(out, string(b[i:i+1]))
		i++
	}
	return out
}

func isTTY(f *os.File) bool {
	_, err := unix.IoctlGetTermios(int(f.Fd()), unix.TIOCGETA)
	return err == nil
}

func termSize() (w, h int) {
	ws, err := unix.IoctlGetWinsize(int(os.Stdout.Fd()), unix.TIOCGWINSZ)
	if err != nil || ws.Col == 0 || ws.Row == 0 {
		return 100, 30
	}
	return int(ws.Col), int(ws.Row)
}

func runInteractive(sampler *Sampler, view View, mount string, interval time.Duration) error {
	fd := int(os.Stdin.Fd())
	saved, err := unix.IoctlGetTermios(fd, unix.TIOCGETA)
	if err != nil {
		return err
	}
	raw := *saved
	raw.Lflag &^= unix.ECHO | unix.ICANON | unix.ISIG | unix.IEXTEN
	raw.Iflag &^= unix.IXON | unix.ICRNL
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, unix.TIOCSETA, &raw); err != nil {
		return err
	}
	// Alternate screen, hidden cursor, no autowrap (overlong lines clip instead of wrapping).
	fmt.Print("\033[?1049h\033[?25l\033[?7l")
	defer func() {
		fmt.Print("\033[?7h\033[?25h\033[?1049l")
		_ = unix.IoctlSetTermios(fd, unix.TIOCSETA, saved)
	}()

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGWINCH, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigs)

	keys := make(chan string, 16)
	go func() {
		buf := make([]byte, 32)
		for {
			n, err := os.Stdin.Read(buf)
			if err != nil {
				close(keys)
				return
			}
			for _, k := range splitKeys(buf[:n]) {
				keys <- k
			}
		}
	}()

	// Sampling runs off the UI goroutine: a dead NFS mount can block reads for seconds.
	snaps := make(chan Snapshot, 1)
	kick := make(chan struct{}, 1)
	go func() {
		for {
			snaps <- sampler.Sample()
			select {
			case <-time.After(interval):
			case <-kick:
			}
		}
	}()
	resample := func() {
		select {
		case kick <- struct{}{}:
		default:
		}
	}

	var (
		snap       = Snapshot{At: time.Now(), Mount: mount}
		confirmID  string // session awaiting cancel confirmation
		messageExp time.Time
	)
	notify := func(format string, a ...any) {
		view.Message = fmt.Sprintf(format, a...)
		messageExp = time.Now().Add(3 * time.Second)
	}
	draw := func() {
		if confirmID == "" && view.Message != "" && time.Now().After(messageExp) {
			view.Message = ""
		}
		w, h := termSize()
		var b strings.Builder
		b.WriteString("\033[H")
		for i, l := range Render(snap, view, w, h) {
			if i > 0 {
				b.WriteString("\r\n")
			}
			b.WriteString(l + "\033[K")
		}
		b.WriteString("\033[J")
		os.Stdout.WriteString(b.String())
	}
	selected := func() (Agent, bool) {
		agents := Visible(snap, view)
		if len(agents) == 0 {
			return Agent{}, false
		}
		return agents[SelectedIndex(agents, view.SelID)], true
	}
	move := func(delta int) {
		agents := Visible(snap, view)
		if len(agents) == 0 {
			return
		}
		i := SelectedIndex(agents, view.SelID) + delta
		if i < 0 {
			i = 0
		}
		if i >= len(agents) {
			i = len(agents) - 1
		}
		view.SelID = agents[i].ID
	}
	ctl := func(a Agent, cmd string) {
		if err := WriteCtl(mount, a.ID, cmd); err != nil {
			notify("%s: %s failed: %v", a.Label(), cmd, err)
			return
		}
		notify("%s: %s", a.Label(), cmd)
		resample()
	}

	draw()
	for {
		select {
		case s := <-snaps:
			snap = s
			if view.SelID == "" {
				move(0)
			}
		case sig := <-sigs:
			if sig != syscall.SIGWINCH {
				return nil
			}
		case k, ok := <-keys:
			if !ok {
				return nil
			}
			if confirmID != "" {
				id := confirmID
				confirmID, view.Message = "", ""
				if k == "y" || k == "Y" {
					for _, a := range snap.Agents {
						if a.ID == id {
							ctl(a, "cancel")
						}
					}
				}
				break
			}
			switch k {
			case "q", "Q", "\x03":
				return nil
			case "j", "\033[B", "\033OB":
				move(1)
			case "k", "\033[A", "\033OA":
				move(-1)
			case "g", "\033[H":
				move(-1 << 20)
			case "G", "\033[F":
				move(1 << 20)
			case "s":
				view.Sort = (view.Sort + 1) % sortModes
			case "t":
				view.Flat = !view.Flat
			case "u", "a":
				view.ShowUtility = !view.ShowUtility
			case "p", " ":
				if a, ok := selected(); ok {
					if a.Paused {
						ctl(a, "resume")
					} else {
						ctl(a, "pause")
					}
				}
			case "x":
				if a, ok := selected(); ok {
					confirmID = a.ID
					view.Message = fmt.Sprintf("Cancel the in-flight turn of %s? y/N", a.Label())
				}
			}
		}
		draw()
	}
}
