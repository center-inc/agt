//go:build darwin

package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

type pidCacheEntry struct {
	pid      int
	procName string
	expires  time.Time
}

var pidCache sync.Map // clientPort (int) -> pidCacheEntry

var pidCacheStores atomic.Uint64

// sweepPIDCache drops expired entries; called every 256th store so the cache
// stays proportional to recent connections rather than every port ever seen.
func sweepPIDCache(now time.Time) {
	pidCache.Range(func(k, v any) bool {
		if now.After(v.(pidCacheEntry).expires) {
			pidCache.Delete(k)
		}
		return true
	})
}

// ResolveLoopbackClientPID resolves a local TCP client address (127.0.0.1:<port> or [::1]:<port>)
// connected to localServerPort into (pid, processName) on macOS.
// Uses Darwin sysctl("net.inet.tcp.pcblist_n") first (<1ms, zero subprocesses) and falls back
// to a bounded lsof query if needed.
func ResolveLoopbackClientPID(remoteAddr, localAddr string) (int, string) {
	_, rPortStr, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return 0, ""
	}
	clientPort, err := strconv.Atoi(rPortStr)
	if err != nil || clientPort <= 0 {
		return 0, ""
	}

	var serverPort int
	if _, lPortStr, err := net.SplitHostPort(localAddr); err == nil {
		serverPort, _ = strconv.Atoi(lPortStr)
	}

	if v, ok := pidCache.Load(clientPort); ok {
		ent := v.(pidCacheEntry)
		if time.Now().Before(ent.expires) && ent.pid > 0 {
			return ent.pid, ent.procName
		}
	}

	pid := resolveViaSysctlPCB(clientPort, serverPort)
	var procName string
	if pid > 0 {
		procName = procNameFromSysctl(pid)
	}
	if pid <= 0 {
		pid, procName = resolveViaLsof(clientPort, serverPort)
	}
	if pid > 0 && (procName == "" || isVersionLikeProcName(procName)) {
		if resolved := procNameFromPS(pid); resolved != "" {
			procName = resolved
		} else if procName == "" {
			procName = procNameFromSysctl(pid)
		}
	}

	if pid > 0 {
		now := time.Now()
		pidCache.Store(clientPort, pidCacheEntry{
			pid:      pid,
			procName: procName,
			expires:  now.Add(2 * time.Second),
		})
		if pidCacheStores.Add(1)%256 == 0 {
			sweepPIDCache(now)
		}
	}
	return pid, procName
}

// Darwin XNU pcblist_n record kinds (<sys/socketvar.h>, <netinet/in_pcb.h>).
const (
	xsoSocket = 0x00000001
	xsoInpcb  = 0x00000010
)

func resolveViaSysctlPCB(clientPort, serverPort int) int {
	buf, err := unix.SysctlRaw("net.inet.tcp.pcblist_n")
	if err != nil || len(buf) < 24 {
		return 0
	}

	// First structure is xinpgen; xig_len is the first uint32.
	headLen := int(binary.LittleEndian.Uint32(buf[0:4]))
	if headLen <= 0 || headLen >= len(buf) {
		return 0
	}

	var (
		curLastPID int
		offset     = headLen
	)

	for offset+8 <= len(buf) {
		recLen := int(binary.LittleEndian.Uint32(buf[offset : offset+4]))
		if recLen < 8 || offset+recLen > len(buf) {
			break
		}
		recKind := binary.LittleEndian.Uint32(buf[offset+4 : offset+8])
		rec := buf[offset : offset+recLen]
		offset += recLen

		switch recKind {
		case xsoSocket:
			// In 64-bit Darwin struct xsocket_n:
			// [0:4] xso_len, [4:8] xso_kind, [8:16] xso_so, [16:18] so_type, [18:20] pad,
			// [20:24] so_options, [24:26] so_linger, [26:28] so_state, [28:32] pad,
			// [32:40] so_pcb, [40:44] xso_protocol, [44:48] xso_family, [48:56] so_qlen...,
			// [68:72] so_last_pid (pid_t)
			if len(rec) >= 72 {
				curLastPID = int(int32(binary.LittleEndian.Uint32(rec[68:72])))
			}
		case xsoInpcb:
			// In 64-bit Darwin struct xinpcb_n:
			// [0:4] xi_len, [4:8] xi_kind, [8:16] xi_inpcb,
			// [16:18] inp_fport (network byte order!), [18:20] inp_lport (network byte order!)
			if len(rec) >= 20 && curLastPID > 0 {
				fport := int(binary.BigEndian.Uint16(rec[16:18]))
				lport := int(binary.BigEndian.Uint16(rec[18:20]))
				// Look for the client's outbound socket: local port == clientPort and foreign port == serverPort
				if lport == clientPort && (serverPort == 0 || fport == serverPort) {
					return curLastPID
				}
			}
		}
	}
	return 0
}

func procNameFromSysctl(pid int) string {
	// Resolve full executable path via kern.procargs2 when P_comm is a version number
	// (e.g. ~/.local/share/claude/versions/2.1.322 -> "claude").
	if rawArgs, err := unix.SysctlRaw("kern.procargs2", pid); err == nil && len(rawArgs) > 4 {
		rest := rawArgs[4:]
		if nul := bytes.IndexByte(rest, 0); nul > 0 {
			exePath := string(rest[:nul])
			base := filepath.Base(exePath)
			lowerPath := strings.ToLower(exePath)
			switch {
			case strings.Contains(lowerPath, "/claude/"):
				return "claude"
			case strings.Contains(lowerPath, "/codex/"):
				return "codex"
			case strings.Contains(lowerPath, "/antigravity") || base == "agy":
				return "agy"
			case strings.Contains(lowerPath, "/.grok/") || base == "grok":
				return "grok"
			}
			if base != "" && (base[0] < '0' || base[0] > '9') {
				return base
			}
		}
	}

	kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err == nil && kp != nil {
		raw := kp.Proc.P_comm[:]
		var b []byte
		for _, c := range raw {
			if c == 0 {
				break
			}
			b = append(b, byte(c))
		}
		if len(b) > 0 {
			return filepath.Base(string(b))
		}
	}
	return ""
}

func isVersionLikeProcName(name string) bool {
	return name != "" && name[0] >= '0' && name[0] <= '9'
}

func procNameFromPS(pid int) string {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	out, err := exec.CommandContext(ctx, "/bin/ps", "-p", strconv.Itoa(pid), "-o", "comm=").Output()
	if err != nil || len(out) == 0 {
		return ""
	}
	raw := strings.TrimSpace(string(out))
	if raw == "" {
		return ""
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.Contains(lower, "/claude/") || filepath.Base(lower) == "claude":
		return "claude"
	case strings.Contains(lower, "/codex/") || filepath.Base(lower) == "codex":
		return "codex"
	case strings.Contains(lower, "/antigravity") || filepath.Base(lower) == "agy":
		return "agy"
	case strings.Contains(lower, "/.grok/") || filepath.Base(lower) == "grok":
		return "grok"
	}
	base := filepath.Base(raw)
	if !isVersionLikeProcName(base) {
		return base
	}
	return ""
}

func resolveViaLsof(clientPort, serverPort int) (int, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	cmd := exec.CommandContext(ctx, "/usr/sbin/lsof", "-b", "-nP", "-Fpcn", fmt.Sprintf("-iTCP:%d", clientPort))
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return 0, ""
	}

	// lsof -Fpcn emits records per process:
	// p<PID>
	// c<COMMAND>
	// n127.0.0.1:<clientPort>->127.0.0.1:<serverPort>
	var (
		curPID  int
		curCmd  string
		bestPID int
		bestCmd string
	)
	localSuffix := fmt.Sprintf(":%d->", clientPort)
	targetSuffix := ""
	if serverPort > 0 {
		targetSuffix = fmt.Sprintf(":%d", serverPort)
	}

	for _, line := range bytes.Split(out, []byte{'\n'}) {
		if len(line) < 2 {
			continue
		}
		tag := line[0]
		val := string(line[1:])
		switch tag {
		case 'p':
			curPID, _ = strconv.Atoi(val)
		case 'c':
			curCmd = val
		case 'n':
			if strings.Contains(val, localSuffix) && (targetSuffix == "" || strings.HasSuffix(val, targetSuffix)) {
				return curPID, curCmd
			}
			if strings.HasSuffix(val, fmt.Sprintf(":%d", clientPort)) && bestPID == 0 {
				bestPID, bestCmd = curPID, curCmd
			}
		}
	}
	return bestPID, bestCmd
}

// ProcessAncestors returns the parent PIDs of pid, nearest first, stopping at launchd.
func ProcessAncestors(pid int) []int {
	var out []int
	for len(out) < 32 {
		kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
		if err != nil || kp == nil {
			break
		}
		ppid := int(kp.Eproc.Ppid)
		if ppid <= 1 || ppid == pid {
			break
		}
		out = append(out, ppid)
		pid = ppid
	}
	return out
}
