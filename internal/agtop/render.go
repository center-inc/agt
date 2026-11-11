package agtop

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"
)

// SortMode selects the row order.
type SortMode int

const (
	SortActivity SortMode = iota // streaming first, then most recently updated
	SortTokens                   // most total tokens first
	SortName                     // by label
	sortModes
)

func (m SortMode) String() string {
	switch m {
	case SortTokens:
		return "tokens"
	case SortName:
		return "name"
	}
	return "activity"
}

// View is the interactive state that shapes a frame.
type View struct {
	SelID       string // selected session id; "" selects the first row
	ShowUtility bool
	Flat        bool // list agents without nesting subagents under their parent
	Sort        SortMode
	Message     string // one-line notice shown in the footer
	Color       bool
}

// Visible returns the agents a View shows, in display order. Unless the View is
// flat, subagents follow their parent, depth-first, with Depth and Branch set.
func Visible(snap Snapshot, v View) []Agent {
	shown := make([]Agent, 0, len(snap.Agents))
	for _, a := range snap.Agents {
		if a.Utility && !v.ShowUtility {
			continue
		}
		shown = append(shown, a)
	}

	// Group by parent. A parent that is hidden or gone makes its children top-level.
	index := make(map[string]int, len(shown))
	for i, a := range shown {
		index[a.ID] = i
	}
	kids := make(map[int][]int)
	var roots []int
	for i, a := range shown {
		if p, ok := index[a.Parent]; ok && !v.Flat && a.Parent != a.ID {
			kids[p] = append(kids[p], i)
		} else {
			roots = append(roots, i)
		}
	}

	// A parent ranks by its whole subtree: one busy subagent floats the family up.
	type rank struct {
		streaming bool
		updated   time.Time
		tokens    int64
	}
	ranks := make([]rank, len(shown))
	done := make([]bool, len(shown))
	var measure func(i int) rank
	measure = func(i int) rank {
		a := shown[i]
		r := rank{a.State == "streaming", a.Updated, a.In + a.Out}
		if done[i] {
			return ranks[i]
		}
		done[i] = true // also guards against a parent cycle
		for _, k := range kids[i] {
			kr := measure(k)
			r.streaming = r.streaming || kr.streaming
			if kr.updated.After(r.updated) {
				r.updated = kr.updated
			}
			r.tokens += kr.tokens
		}
		ranks[i] = r
		return r
	}
	for i := range shown {
		measure(i)
	}
	order := func(ids []int) {
		sort.SliceStable(ids, func(x, y int) bool {
			a, b := shown[ids[x]], shown[ids[y]]
			ra, rb := ranks[ids[x]], ranks[ids[y]]
			switch v.Sort {
			case SortTokens:
				if ra.tokens != rb.tokens {
					return ra.tokens > rb.tokens
				}
			case SortName:
				if a.Label() != b.Label() {
					return a.Label() < b.Label()
				}
			default:
				if ra.streaming != rb.streaming {
					return ra.streaming
				}
				if !ra.updated.Equal(rb.updated) {
					return ra.updated.After(rb.updated)
				}
			}
			return a.ID < b.ID
		})
	}

	out := make([]Agent, 0, len(shown))
	placed := make([]bool, len(shown))
	var place func(i, depth int, indent string, last bool)
	place = func(i, depth int, indent string, last bool) {
		if placed[i] {
			return
		}
		placed[i] = true
		a := shown[i]
		a.Depth = depth
		a.Children = len(kids[i])
		childIndent := indent
		if depth > 0 {
			if last {
				a.Branch = indent + "└─ "
				childIndent += "   "
			} else {
				a.Branch = indent + "├─ "
				childIndent += "│  "
			}
		}
		out = append(out, a)
		order(kids[i])
		for n, k := range kids[i] {
			place(k, depth+1, childIndent, n == len(kids[i])-1)
		}
	}
	order(roots)
	for _, r := range roots {
		place(r, 0, "", true)
	}
	// Members of a parent cycle are unreachable from any root; list them flat.
	for i := range shown {
		place(i, 0, "", true)
	}
	return out
}

// SelectedIndex returns the row index of the selected agent, or 0.
func SelectedIndex(agents []Agent, selID string) int {
	for i, a := range agents {
		if a.ID == selID {
			return i
		}
	}
	return 0
}

const (
	ansiReset   = "\033[0m"
	ansiBold    = "\033[1m"
	ansiDim     = "\033[90m"
	ansiReverse = "\033[7m"
	ansiRed     = "\033[31m"
	ansiGreen   = "\033[32m"
	ansiYellow  = "\033[33m"
	ansiCyan    = "\033[36m"
)

func providerColor(p string) string {
	switch p {
	case "claude":
		return "\033[38;5;208m"
	case "openai":
		return "\033[38;5;42m"
	case "gemini":
		return "\033[38;5;75m"
	case "grok":
		return "\033[38;5;252m"
	}
	return ""
}

func stateColor(a Agent) string {
	switch {
	case a.State == "error":
		return ansiRed
	case a.Paused || a.State == "paused":
		return ansiYellow
	case a.State == "streaming":
		return ansiGreen
	case a.State == "cancelled":
		return ansiYellow
	}
	return ansiDim
}

func stateText(a Agent) string {
	if a.Paused && a.State != "paused" {
		return a.State + "⏸"
	}
	return a.State
}

// Human formats a count compactly: 999, 12.3k, 1.32M.
func Human(n int64) string {
	switch {
	case n < 1000:
		return fmt.Sprintf("%d", n)
	case n < 100_000:
		return fmt.Sprintf("%.1fk", float64(n)/1e3)
	case n < 1_000_000:
		return fmt.Sprintf("%.0fk", float64(n)/1e3)
	case n < 100_000_000:
		return fmt.Sprintf("%.2fM", float64(n)/1e6)
	}
	return fmt.Sprintf("%.0fM", float64(n)/1e6)
}

func ago(now, t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := now.Sub(t)
	switch {
	case d < 0:
		return "0s"
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func rateText(r float64) string {
	if r <= 0 {
		return "-"
	}
	if r < 10 {
		return fmt.Sprintf("%.1f", r)
	}
	return fmt.Sprintf("%.0f", r)
}

var sparkRunes = []rune("▁▂▃▄▅▆▇█")

// Sparkline draws hist scaled to its own maximum; an all-zero history is blank.
func Sparkline(hist []float64, width int) string {
	if len(hist) > width {
		hist = hist[len(hist)-width:]
	}
	var max float64
	for _, v := range hist {
		if v > max {
			max = v
		}
	}
	var b strings.Builder
	for i := len(hist); i < width; i++ {
		b.WriteByte(' ')
	}
	for _, v := range hist {
		if max == 0 || v <= 0 {
			b.WriteByte(' ')
			continue
		}
		idx := int(v / max * float64(len(sparkRunes)-1))
		b.WriteRune(sparkRunes[idx])
	}
	return b.String()
}

// clean makes arbitrary agent output safe for a single terminal cell run.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\t' || r == '\n' {
			return ' '
		}
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}

// fit pads or truncates s to exactly w cells (one cell per rune).
func fit(s string, w int, right bool) string {
	if w <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) > w {
		if w == 1 {
			return "…"
		}
		return string(r[:w-1]) + "…"
	}
	pad := strings.Repeat(" ", w-len(r))
	if right {
		return pad + s
	}
	return s + pad
}

type column struct {
	title string
	width int
	right bool
}

func activityText(lines []LogLine) string {
	if len(lines) == 0 {
		return ""
	}
	l := lines[len(lines)-1]
	if l.Channel == "" {
		return l.Text
	}
	return l.Channel + " " + l.Text
}

// minWidth is the narrowest frame Render lays out; narrower terminals clip it.
const minWidth = 44

// Render draws one frame as exactly h lines, each at most max(w, minWidth) cells wide.
func Render(snap Snapshot, v View, w, h int) []string {
	if w < minWidth {
		w = minWidth
	}
	if h < 4 {
		h = 4
	}
	paint := func(code, s string) string {
		if !v.Color || code == "" || s == "" {
			return s
		}
		return code + s + ansiReset
	}

	agents := Visible(snap, v)
	sel := SelectedIndex(agents, v.SelID)

	lines := make([]string, 0, h)

	// Summary line.
	var streaming, paused, failed, hidden int
	var in, out int64
	var rate float64
	for _, a := range snap.Agents {
		if a.Utility && !v.ShowUtility {
			hidden++
			continue
		}
		switch {
		case a.State == "streaming":
			streaming++
		case a.State == "error":
			failed++
		}
		if a.Paused {
			paused++
		}
		in += a.In
		out += a.Out
		rate += a.Rate
	}
	subagents, nameW := 0, 16
	for _, a := range agents {
		if a.Depth > 0 {
			subagents++
		}
		if n := len([]rune(a.Name())); n > nameW {
			nameW = n
		}
	}
	if nameW > 30 {
		nameW = 30
	}
	count := fmt.Sprintf("%d agents", len(agents))
	if subagents > 0 {
		count = fmt.Sprintf("%d agents (%d sub)", len(agents), subagents)
	}
	summary := fmt.Sprintf("agtop  %s  %d streaming  %d paused  %d error   in %s  out %s  ~%s tok/s",
		count, streaming, paused, failed, Human(in), Human(out), rateText(rate))
	clock := snap.At.Format("15:04:05")
	lines = append(lines, paint(ansiBold, fit(summary, w-len(clock)-1, false))+" "+paint(ansiDim, clock))

	if snap.Err != nil {
		lines = append(lines, "", paint(ansiRed, fit(snap.Err.Error(), w, false)))
		for len(lines) < h-1 {
			lines = append(lines, "")
		}
		lines = append(lines, paint(ansiDim, fit("q quit", w, false)))
		return lines
	}

	// Columns: drop the optional ones as the terminal narrows.
	cols := []column{
		{"AGENT", nameW, false}, {"STATE", 10, false}, {"MODEL", 22, false}, {"PROC", 14, false},
		{"TURNS", 5, true}, {"IN", 6, true}, {"OUT", 6, true}, {"TOK/S", 5, true},
		{"TREND", histLen, false}, {"IDLE", 4, true},
	}
	drop := func(title string) {
		for i, c := range cols {
			if c.title == title {
				cols = append(cols[:i], cols[i+1:]...)
				return
			}
		}
	}
	used := func() int {
		n := 2 // selection gutter
		for _, c := range cols {
			n += c.width + 1
		}
		return n
	}
	for _, title := range []string{"TREND", "PROC", "TURNS"} {
		if used()+12 > w {
			drop(title)
		}
	}
	for _, title := range []string{"MODEL", "IDLE", "IN"} {
		if used() > w {
			drop(title)
		}
	}
	actW := w - used()
	if actW < 8 {
		actW = 0
	}

	var hdr strings.Builder
	hdr.WriteString("  ")
	for _, c := range cols {
		hdr.WriteString(fit(c.title, c.width, c.right) + " ")
	}
	if actW > 0 {
		hdr.WriteString(fit("ACTIVITY", actW, false))
	}
	lines = append(lines, paint(ansiReverse, fit(hdr.String(), w, false)))

	// Vertical budget: table, then a detail pane for the selected agent, then footer.
	body := h - len(lines) - 1
	detailH := 0
	if body >= 12 && len(agents) > 0 {
		detailH = body / 2
		if spare := body - len(agents) - 1; spare > detailH {
			detailH = spare
		}
		if detailH > 14 {
			detailH = 14
		}
	}
	tableH := body - detailH
	if detailH > 0 {
		tableH-- // separator
	}

	top := 0
	if sel >= tableH {
		top = sel - tableH + 1
	}
	rows := 0
	for i := top; i < len(agents) && rows < tableH; i++ {
		a := agents[i]
		cell := func(c column) string {
			switch c.title {
			case "AGENT":
				// Truncate the label, never the branch, then pad the whole cell.
				branch := []rune(a.Branch)
				if len(branch) > c.width-4 {
					branch = branch[len(branch)-(c.width-4):] // very deep: keep the nearest connectors
				}
				return paint(ansiDim, string(branch)) + paint(providerColor(a.Provider), fit(a.Label(), c.width-len(branch), false))
			case "STATE":
				return paint(stateColor(a), fit(stateText(a), c.width, false))
			case "MODEL":
				return fit(a.Model, c.width, false)
			case "PROC":
				p := "-"
				if a.PID > 0 {
					p = fmt.Sprintf("%s:%d", a.Process, a.PID)
				}
				return paint(ansiDim, fit(p, c.width, false))
			case "TURNS":
				return fit(fmt.Sprintf("%d", a.Turns), c.width, true)
			case "IN":
				return fit(Human(a.In), c.width, true)
			case "OUT":
				return fit(Human(a.Out), c.width, true)
			case "TOK/S":
				return paint(ansiGreen, fit(rateText(a.Rate), c.width, true))
			case "TREND":
				return paint(ansiGreen, Sparkline(a.Hist, c.width))
			case "IDLE":
				return paint(ansiDim, fit(ago(snap.At, a.Updated), c.width, true))
			}
			return ""
		}
		var b strings.Builder
		if i == sel {
			b.WriteString(paint(ansiBold, "> "))
		} else {
			b.WriteString("  ")
		}
		for _, c := range cols {
			b.WriteString(cell(c) + " ")
		}
		if actW > 0 {
			act := activityText(snap.Lines[a.Label()])
			if a.State == "error" && a.LastError != "" {
				act = a.LastError
			}
			b.WriteString(paint(ansiDim, fit(clean(act), actW, false)))
		}
		lines = append(lines, b.String())
		rows++
	}
	if len(agents) == 0 {
		msg := "No agents yet. Route a terminal through the proxy with: eval \"$(agt env)\""
		if hidden > 0 {
			msg = fmt.Sprintf("No agents yet (%d utility sessions hidden; press u to show).", hidden)
		}
		lines = append(lines, paint(ansiDim, fit("  "+msg, w, false)))
		rows++
	}
	for ; rows < tableH; rows++ {
		lines = append(lines, "")
	}

	if detailH > 0 {
		a := agents[sel]
		title := fmt.Sprintf("── %s  %s/by-id/%s ", a.Label(), snap.Mount, a.ID)
		if pad := w - len([]rune(title)); pad > 0 {
			title += strings.Repeat("─", pad)
		}
		lines = append(lines, paint(ansiDim, fit(title, w, false)))

		meta := fmt.Sprintf("%s  turns %d  in %s  out %s", a.Model, a.Turns, Human(a.In), Human(a.Out))
		if a.Reasoning > 0 {
			meta += "  reasoning " + Human(a.Reasoning)
		}
		if a.CacheRead > 0 {
			meta += "  cache-read " + Human(a.CacheRead)
		}
		if a.CacheWrite > 0 {
			meta += "  cache-write " + Human(a.CacheWrite)
		}
		if !a.Created.IsZero() {
			meta += "  age " + ago(snap.At, a.Created)
		}
		if a.Parent != "" {
			parent := a.Parent
			for _, p := range snap.Agents {
				if p.ID == a.Parent {
					parent = p.Label()
				}
			}
			meta += "  parent " + parent
		}
		if a.Children > 0 {
			// Subtree totals: this agent plus every descendant listed beneath it.
			var n int
			subIn, subOut := a.In, a.Out
			for _, d := range agents[sel+1:] {
				if d.Depth <= a.Depth {
					break
				}
				n++
				subIn += d.In
				subOut += d.Out
			}
			meta += fmt.Sprintf("  subagents %d (tree in %s out %s)", n, Human(subIn), Human(subOut))
		}
		detail := []string{fit(meta, w, false)}
		if a.LastError != "" {
			detail = append(detail, paint(ansiRed, fit("error: "+clean(a.LastError), w, false)))
		}

		// Prose (replies, reasoning, prompts, errors) wraps so it can be read in full;
		// tool calls stay on one line. The newest rows win when the pane is too short.
		const prefixW = 21 // "15:04:05 " + 11-cell channel + " "
		textW := max(w-prefixW, 8)
		var rows []string
		for _, l := range snap.Lines[a.Label()] {
			code := ""
			wrap := true
			switch l.Channel {
			case "thinking":
				code = ansiDim
			case "tool", "tool_result":
				code, wrap = ansiCyan, false
			case "user":
				code = ansiBold
			case "error":
				code = ansiRed
			case "ctl", "":
				code = ansiYellow
			}
			ch := l.Channel
			if ch == "" {
				ch = "session"
			}
			prefix := l.Clock + " " + fit(ch, 11, false) + " "
			text := []rune(clean(l.Text))
			if !wrap || len(text) <= textW {
				rows = append(rows, paint(ansiDim, prefix)+paint(code, fit(string(text), textW, false)))
				continue
			}
			for first := true; len(text) > 0; first = false {
				n := min(len(text), textW)
				if n < len(text) {
					// Break at the last space in the row when there is one.
					for k := n; k > textW/2; k-- {
						if text[k-1] == ' ' {
							n = k
							break
						}
					}
				}
				lead := strings.Repeat(" ", prefixW)
				if first {
					lead = prefix
				}
				rows = append(rows, paint(ansiDim, lead)+paint(code, fit(strings.TrimRight(string(text[:n]), " "), textW, false)))
				text = text[n:]
			}
		}
		if room := detailH - len(detail); len(rows) > room {
			rows = rows[len(rows)-room:]
		}
		detail = append(detail, rows...)
		for len(detail) < detailH {
			detail = append(detail, "")
		}
		lines = append(lines, detail[:detailH]...)
	}

	footer := fmt.Sprintf("↑↓ select  p pause/resume  x cancel turn  s sort:%s  t tree:%s  u utility:%s  q quit",
		v.Sort, map[bool]string{true: "off", false: "on"}[v.Flat], map[bool]string{true: "shown", false: "hidden"}[v.ShowUtility])
	if v.Message != "" {
		lines = append(lines, paint(ansiYellow, fit(v.Message, w, false)))
	} else {
		lines = append(lines, paint(ansiDim, fit(footer, w, false)))
	}
	return lines
}
