//go:build darwin

package vfs

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/center-inc/agt/internal/session"
	nfs "github.com/willscott/go-nfs"
)

func init() {
	// Silence noisy internal go-nfs ENOENT logs during Finder/shell probes.
	nfs.Log.SetLevel(nfs.PanicLevel)
}

// MountServer hosts the unprivileged loopback NFSv3 server and manages the macOS mount_nfs lifecycle.
type MountServer struct {
	mountPoint string
	fs         *AgentsFS
	handler    *StatelessNFSHandler
	ln         net.Listener

	mu      sync.Mutex
	mounted bool
}

func NewMountServer(mountPoint string, mgr *session.Manager) (*MountServer, error) {
	absMount, err := filepath.Abs(mountPoint)
	if err != nil {
		return nil, err
	}
	fs := NewAgentsFS(mgr)
	return &MountServer{
		mountPoint: absMount,
		fs:         fs,
		handler:    NewStatelessNFSHandler(fs),
	}, nil
}

func (m *MountServer) MountPoint() string { return m.mountPoint }

func (m *MountServer) Port() int {
	if m.ln == nil {
		return 0
	}
	if ta, ok := m.ln.Addr().(*net.TCPAddr); ok {
		return ta.Port
	}
	return 0
}

// StartAndMount starts the loopback NFSv3 TCP server on 127.0.0.1:0 and mounts it
// unprivileged at m.mountPoint via /sbin/mount_nfs -o noresvport,...
func (m *MountServer) StartAndMount() error {
	// Clean up any stale soft mount left at m.mountPoint from an earlier SIGKILL.
	_ = ForceUnmountDarwin(m.mountPoint)

	if err := os.MkdirAll(m.mountPoint, 0o755); err != nil {
		return fmt.Errorf("create mount point %s: %w", m.mountPoint, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen loopback NFS: %w", err)
	}
	m.ln = ln
	port := m.Port()

	go func() {
		_ = nfs.Serve(&accessFilterListener{Listener: ln}, m.handler)
	}()

	opts := fmt.Sprintf(
		"noresvport,nolocks,soft,intr,timeo=5,retrans=2,deadtimeout=5,nobrowse,rdirplus,vers=3,tcp,port=%d,mountport=%d,acregmin=0,acregmax=0,acdirmin=0,acdirmax=0,rsize=65536,wsize=65536",
		port, port,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "/sbin/mount_nfs", "-o", opts, "127.0.0.1:/", m.mountPoint)
	out, err := cmd.CombinedOutput()
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("mount_nfs %s failed: %w (%s)", m.mountPoint, err, strings.TrimSpace(string(out)))
	}

	m.mu.Lock()
	m.mounted = true
	m.mu.Unlock()
	return nil
}

// Close unmounts m.mountPoint FIRST (while the NFSv3 loopback server is still alive so XNU
// completes FSSTAT/UMNT cleanly without deadtimeout delay!) and then closes the TCP listener.
func (m *MountServer) Close() error {
	m.mu.Lock()
	wasMounted := m.mounted
	m.mounted = false
	m.mu.Unlock()

	var umountErr error
	if wasMounted {
		umountErr = ForceUnmountDarwin(m.mountPoint)
	}
	if m.ln != nil {
		_ = m.ln.Close()
	}
	return umountErr
}

// IsMountedDarwin checks whether mountPoint currently appears in `/sbin/mount` output.
func IsMountedDarwin(mountPoint string) bool {
	abs, err := filepath.Abs(mountPoint)
	if err == nil {
		mountPoint = abs
	}
	// Resolve /var -> /private/var symlink on macOS so temp dir paths match mount table entries!
	realMP, err := filepath.EvalSymlinks(filepath.Dir(mountPoint))
	var altPath string
	if err == nil {
		altPath = filepath.Join(realMP, filepath.Base(mountPoint))
	}

	out, err := exec.Command("/sbin/mount").Output()
	if err != nil {
		return false
	}
	s := string(out)
	return strings.Contains(s, " on "+mountPoint+" (") ||
		(altPath != "" && strings.Contains(s, " on "+altPath+" ("))
}

// ForceUnmountDarwin cleanly unmounts mountPoint using /sbin/umount or diskutil unmount force.
func ForceUnmountDarwin(mountPoint string) error {
	if !IsMountedDarwin(mountPoint) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, "/sbin/umount", mountPoint).Run(); err == nil {
		return nil
	}
	if err := exec.CommandContext(ctx, "/sbin/umount", "-f", mountPoint).Run(); err == nil {
		return nil
	}
	out, err := exec.CommandContext(ctx, "/usr/sbin/diskutil", "unmount", "force", mountPoint).CombinedOutput()
	if err != nil && IsMountedDarwin(mountPoint) {
		return fmt.Errorf("unmount %s: %w (%s)", mountPoint, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// accessFilterListener wraps the loopback NFSv3 TCP listener so NFSPROC3_ACCESS (proc 4)
// replies mask granted permissions against the target inode's real POSIX mode bits
// (fixing willscott/go-nfs's onAccess stub which otherwise echoes the requested mask verbatim).
type accessFilterListener struct {
	net.Listener
}

func (l *accessFilterListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return newAccessFilterConn(c), nil
}

type accessFilterConn struct {
	net.Conn
	accessXIDs sync.Map // uint32 xid -> struct{}
	readPipe   *io.PipeReader
	writeMu    sync.Mutex
	writeBuf   bytes.Buffer
}

func newAccessFilterConn(c net.Conn) *accessFilterConn {
	pr, pw := io.Pipe()
	ac := &accessFilterConn{
		Conn:     c,
		readPipe: pr,
	}
	go ac.pumpRequests(pw)
	return ac
}

func (c *accessFilterConn) Read(p []byte) (int, error) {
	return c.readPipe.Read(p)
}

func (c *accessFilterConn) pumpRequests(pw *io.PipeWriter) {
	br := bufio.NewReader(c.Conn)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		frag := binary.BigEndian.Uint32(hdr[:])
		recLen := int(frag & 0x7fffffff)
		payload := make([]byte, recLen)
		if _, err := io.ReadFull(br, payload); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		// RPC Call header: [0:4] xid, [4:8] mtype=0, [8:12] rpcvers=2, [12:16] prog, [16:20] vers, [20:24] proc
		if recLen >= 24 {
			mtype := binary.BigEndian.Uint32(payload[4:8])
			prog := binary.BigEndian.Uint32(payload[12:16])
			vers := binary.BigEndian.Uint32(payload[16:20])
			proc := binary.BigEndian.Uint32(payload[20:24])
			if mtype == 0 && prog == 100003 && vers == 3 && proc == 4 {
				xid := binary.BigEndian.Uint32(payload[0:4])
				c.accessXIDs.Store(xid, struct{}{})
			}
		}
		frame := make([]byte, 4+recLen)
		copy(frame[0:4], hdr[:])
		copy(frame[4:], payload)
		if _, err := pw.Write(frame); err != nil {
			return
		}
	}
}

func (c *accessFilterConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	origLen := len(p)
	c.writeBuf.Write(p)

	for c.writeBuf.Len() >= 4 {
		buf := c.writeBuf.Bytes()
		frag := binary.BigEndian.Uint32(buf[0:4])
		recLen := int(frag & 0x7fffffff)
		if c.writeBuf.Len() < 4+recLen {
			break
		}
		frame := make([]byte, 4+recLen)
		_, _ = c.writeBuf.Read(frame)

		if recLen >= 120 {
			xid := binary.BigEndian.Uint32(frame[4:8])
			if _, ok := c.accessXIDs.LoadAndDelete(xid); ok {
				patchAccessReplyMask(frame)
			}
		}
		if _, err := c.Conn.Write(frame); err != nil {
			return 0, err
		}
	}
	return origLen, nil
}

func patchAccessReplyMask(frame []byte) {
	// Verify RPC Accepted Success + NFSStatusOk + PostOpAttr=1 (total 124 bytes):
	// [4:8] xid, [8:12] mtype=1, [12:16] reply_stat=0, [16:24] verf=AuthNull,
	// [24:28] accept_stat=0, [28:32] nfsstat3=0, [32:36] attrs_follow=1,
	// [36:40] fattr3.type, [40:44] fattr3.mode, ..., [120:124] access3 mask.
	if len(frame) < 124 {
		return
	}
	if binary.BigEndian.Uint32(frame[8:12]) != 1 ||
		binary.BigEndian.Uint32(frame[12:16]) != 0 ||
		binary.BigEndian.Uint32(frame[24:28]) != 0 ||
		binary.BigEndian.Uint32(frame[28:32]) != 0 ||
		binary.BigEndian.Uint32(frame[32:36]) != 1 {
		return
	}

	ftype := binary.BigEndian.Uint32(frame[36:40])
	fmode := binary.BigEndian.Uint32(frame[40:44]) & 0o777
	reqMask := binary.BigEndian.Uint32(frame[120:124])

	const (
		accRead    uint32 = 0x0001
		accLookup  uint32 = 0x0002
		accModify  uint32 = 0x0004
		accExtend  uint32 = 0x0008
		accDelete  uint32 = 0x0010
		accExecute uint32 = 0x0020
	)

	var allowed uint32
	if fmode&0o444 != 0 {
		allowed |= accRead
	}
	if ftype == 2 { // NF3DIR
		if fmode&0o111 != 0 {
			allowed |= accLookup
		}
		if fmode&0o222 != 0 {
			allowed |= accModify | accExtend | accDelete
		}
	} else {
		if fmode&0o222 != 0 {
			allowed |= accModify | accExtend
		}
		if fmode&0o111 != 0 {
			allowed |= accExecute
		}
	}

	binary.BigEndian.PutUint32(frame[120:124], reqMask&allowed)
}
