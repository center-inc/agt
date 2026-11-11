//go:build darwin

package daemon

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"syscall"
)

// ListActiveNetworkServicesDarwin returns user-facing macOS network services (e.g. "Wi-Fi", "Ethernet").
func ListActiveNetworkServicesDarwin() ([]string, error) {
	out, err := exec.Command("/usr/sbin/networksetup", "-listallnetworkservices").Output()
	if err != nil {
		return nil, fmt.Errorf("networksetup -listallnetworkservices: %w", err)
	}
	var services []string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "An asterisk") || strings.HasPrefix(line, "*") {
			continue
		}
		// Only touch Wi-Fi / Ethernet / Thunderbolt / USB LAN services, skipping VPN/Bluetooth/Bridge virtuals
		lower := strings.ToLower(line)
		if strings.Contains(lower, "wi-fi") ||
			strings.Contains(lower, "ethernet") ||
			lanWord.MatchString(lower) || // "USB 10/100/1000 LAN", but not "VLAN"
			strings.Contains(lower, "thunderbolt") {
			services = append(services, line)
		}
	}
	return services, nil
}

var lanWord = regexp.MustCompile(`\blan\b`)

// SystemProxyManager manages macOS networksetup HTTP/HTTPS proxy state with a detached crash-recovery watchdog.
type SystemProxyManager struct {
	mu           sync.Mutex
	enabled      bool
	services     []string
	watchdogPipe *os.File
	watchdogCmd  *exec.Cmd
}

func (m *SystemProxyManager) Enabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.enabled
}

func (m *SystemProxyManager) Enable(proxyAddr string) ([]string, error) {
	host, port, err := net.SplitHostPort(proxyAddr)
	if err != nil {
		return nil, err
	}

	services, err := ListActiveNetworkServicesDarwin()
	if err != nil {
		return nil, err
	}
	if len(services) == 0 {
		return nil, fmt.Errorf("no active Wi-Fi/Ethernet network services found via networksetup")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Start detached crash-recovery watchdog BEFORE flipping networksetup so even SIGKILL restores connectivity!
	if m.watchdogPipe == nil {
		exe, exeErr := os.Executable()
		if exeErr == nil {
			pr, pw, pipeErr := os.Pipe()
			if pipeErr == nil {
				args := append([]string{"__proxy-watchdog"}, services...)
				cmd := exec.Command(exe, args...)
				cmd.Stdin = pr
				cmd.Stdout = io.Discard
				cmd.Stderr = io.Discard
				cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				if cmd.Start() == nil {
					_ = pr.Close()
					m.watchdogPipe = pw
					m.watchdogCmd = cmd
					go func() { _ = cmd.Wait() }() // reap it once Disable closes the pipe
				} else {
					_ = pr.Close()
					_ = pw.Close()
				}
			}
		}
	}

	// On a partial failure, switch the proxy back off on the services touched so far
	// so the machine isn't left half-proxied. The watchdog is killed rather than
	// released, because releasing it would also switch off services never touched.
	rollback := func(touched []string) {
		DisableServicesProxyDarwin(touched)
		if m.watchdogCmd != nil && m.watchdogCmd.Process != nil {
			_ = m.watchdogCmd.Process.Kill()
		}
		if m.watchdogPipe != nil {
			_ = m.watchdogPipe.Close()
		}
		m.watchdogPipe, m.watchdogCmd = nil, nil
	}
	for i, svc := range services {
		_ = exec.Command("/usr/sbin/networksetup", "-setproxybypassdomains", svc, "127.0.0.1", "localhost", "*.local", "169.254/16").Run()
		if out, err := exec.Command("/usr/sbin/networksetup", "-setwebproxy", svc, host, port).CombinedOutput(); err != nil {
			rollback(services[:i+1])
			return nil, fmt.Errorf("setwebproxy %s: %w (%s)", svc, err, strings.TrimSpace(string(out)))
		}
		if out, err := exec.Command("/usr/sbin/networksetup", "-setsecurewebproxy", svc, host, port).CombinedOutput(); err != nil {
			rollback(services[:i+1])
			return nil, fmt.Errorf("setsecurewebproxy %s: %w (%s)", svc, err, strings.TrimSpace(string(out)))
		}
		_ = exec.Command("/usr/sbin/networksetup", "-setwebproxystate", svc, "on").Run()
		_ = exec.Command("/usr/sbin/networksetup", "-setsecurewebproxystate", svc, "on").Run()
	}

	m.enabled = true
	m.services = services
	return services, nil
}

func (m *SystemProxyManager) Disable() error {
	m.mu.Lock()
	services := append([]string(nil), m.services...)
	pw := m.watchdogPipe
	m.watchdogPipe = nil
	m.enabled = false
	m.services = nil
	m.mu.Unlock()

	if len(services) == 0 {
		services, _ = ListActiveNetworkServicesDarwin()
	}
	DisableServicesProxyDarwin(services)

	if pw != nil {
		_ = pw.Close()
	}
	return nil
}

// DisableServicesProxyDarwin turns off web & secure web proxies on the named macOS network services.
func DisableServicesProxyDarwin(services []string) {
	for _, svc := range services {
		_ = exec.Command("/usr/sbin/networksetup", "-setwebproxystate", svc, "off").Run()
		_ = exec.Command("/usr/sbin/networksetup", "-setsecurewebproxystate", svc, "off").Run()
	}
}

// RunProxyWatchdog blocks until stdin (held open by agtd) closes, then immediately disables
// macOS system proxies on the given network services.
func RunProxyWatchdog(services []string) {
	_, _ = io.Copy(io.Discard, os.Stdin)
	DisableServicesProxyDarwin(services)
}
