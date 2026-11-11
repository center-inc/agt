package vfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"math"
	"net"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/center-inc/agt/internal/providers"
	"github.com/center-inc/agt/internal/session"
	"github.com/go-git/go-billy/v5"
	nfs "github.com/willscott/go-nfs"
	nfsfile "github.com/willscott/go-nfs/file"
)

var sessionEntryNames = []struct {
	name string
	slot session.FileSlot
}{
	{"ctl", session.SlotCtl},
	{"io", session.SlotIO},
	{"io.pipe", session.SlotIOPipe},
	{"in.pipe", session.SlotInPipe},
	{"thinking", session.SlotThinking},
	{"thinking.pipe", session.SlotThinkingPipe},
	{"trace", session.SlotTrace},
	{"context", session.SlotContext},
	{"context.xml", session.SlotContextXML},
	{"status", session.SlotStatus},
}

func parseSlotName(name string) (session.FileSlot, bool) {
	for _, e := range sessionEntryNames {
		if e.name == name {
			return e.slot, true
		}
	}
	return 0, false
}

func slotToName(slot session.FileSlot) string {
	for _, e := range sessionEntryNames {
		if e.slot == slot {
			return e.name
		}
	}
	return ""
}

var providerSymlinks = map[string]string{
	"anthropic": providers.ProviderClaude,
	"codex":     providers.ProviderOpenAI,
	"google":    providers.ProviderGemini,
	"agy":       providers.ProviderGemini,
	"xai":       providers.ProviderGrok,
}

// AgentsFS implements billy.Filesystem + billy.Change + billy.Capable over live session.Manager state.
type AgentsFS struct {
	mgr      *session.Manager
	uid      uint32
	gid      uint32
	bootTime time.Time

	mu          sync.RWMutex
	rootDirView map[string]*session.Session // optional mkdir-created top-level <provider>-<name> dir views
}

// listingMtime is the mtime of directories whose entries are the live session set.
// It must advance whenever a session, alias, or PID appears; a constant mtime makes
// the macOS NFS client serve stale cached listings.
func (fs *AgentsFS) listingMtime() time.Time {
	if t := fs.mgr.TreeChangedAt(); t.After(fs.bootTime) {
		return t
	}
	return fs.bootTime
}

func NewAgentsFS(mgr *session.Manager) *AgentsFS {
	return &AgentsFS{
		mgr:         mgr,
		uid:         uint32(os.Getuid()),
		gid:         uint32(os.Getgid()),
		bootTime:    time.Now(),
		rootDirView: make(map[string]*session.Session),
	}
}

func (fs *AgentsFS) Capabilities() billy.Capability {
	return billy.AllCapabilities
}

func (fs *AgentsFS) Join(elem ...string) string {
	cleaned := path.Clean("/" + strings.Join(elem, "/"))
	if cleaned == "/" {
		return "/"
	}
	return strings.TrimPrefix(cleaned, "/")
}

func splitClean(p string) []string {
	c := path.Clean("/" + p)
	if c == "/" {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(c, "/"), "/")
	for _, seg := range parts {
		if strings.HasPrefix(seg, ".") {
			// Reject .DS_Store, ._*, .Spotlight-V100, .Trashes immediately.
			return []string{".invalid-dotfile"}
		}
	}
	return parts
}

type resolvedNode struct {
	kind       nodeKind
	name       string
	mode       os.FileMode
	modTime    time.Time
	fileid     uint64
	nlink      uint32
	linkTarget string
	sess       *session.Session
	slot       session.FileSlot
	provider   string // "" for root firehose log, or normalized provider name
}

type nodeKind uint8

const (
	nodeDir nodeKind = iota + 1
	nodeSymlink
	nodeSessionFile
	nodeFirehoseLog
)

// deterministic non-zero 64-bit Fileid generator
func makeFileid(ns uint8, a uint64, b uint64) uint64 {
	if ns == 0 && a == 0 && b == 0 {
		return 2
	}
	h := fnv.New64a()
	var buf [17]byte
	buf[0] = ns
	binary.LittleEndian.PutUint64(buf[1:9], a)
	binary.LittleEndian.PutUint64(buf[9:17], b)
	_, _ = h.Write(buf[:])
	v := h.Sum64()
	if v < 10 {
		v += 10
	}
	return v
}

func (fs *AgentsFS) resolve(parts []string) (*resolvedNode, error) {
	if len(parts) == 1 && parts[0] == ".invalid-dotfile" {
		return nil, os.ErrNotExist
	}

	if len(parts) == 0 {
		return &resolvedNode{
			kind:    nodeDir,
			name:    "/",
			mode:    os.ModeDir | 0o755,
			modTime: fs.listingMtime(),
			fileid:  2,
			nlink:   5,
		}, nil
	}

	switch parts[0] {
	case "log":
		if len(parts) == 1 {
			_, mtime := fs.mgr.Firehose().StatLog("")
			return &resolvedNode{
				kind:     nodeFirehoseLog,
				name:     "log",
				mode:     0o440,
				modTime:  mtime,
				fileid:   makeFileid(1, 4, 0),
				nlink:    1,
				provider: "",
			}, nil
		}
		return nil, os.ErrNotExist

	case "log.pipe":
		if len(parts) == 1 {
			_, mtime := fs.mgr.Firehose().StatLog("")
			return &resolvedNode{
				kind:       nodeSymlink,
				name:       "log.pipe",
				mode:       os.ModeSymlink | 0o777,
				modTime:    mtime,
				fileid:     makeFileid(1, 5, 0),
				nlink:      1,
				linkTarget: fs.mgr.Firehose().AllPipePath(),
			}, nil
		}
		return nil, os.ErrNotExist

	case "by-id":
		if len(parts) == 1 {
			return &resolvedNode{
				kind:    nodeDir,
				name:    "by-id",
				mode:    os.ModeDir | 0o755,
				modTime: fs.listingMtime(),
				fileid:  makeFileid(1, 1, 0),
				nlink:   2,
			}, nil
		}
		sess := fs.mgr.GetByID(parts[1])
		if sess == nil {
			return nil, os.ErrNotExist
		}
		return fs.resolveSessionSubpath(10, sess, parts[1], parts[2:])

	case "by-provider":
		if len(parts) == 1 {
			return &resolvedNode{
				kind:    nodeDir,
				name:    "by-provider",
				mode:    os.ModeDir | 0o755,
				modTime: fs.bootTime,
				fileid:  makeFileid(1, 2, 0),
				nlink:   5,
			}, nil
		}
		prov := parts[1]
		if target, isAlias := providerSymlinks[prov]; isAlias && len(parts) == 2 {
			return &resolvedNode{
				kind:       nodeSymlink,
				name:       prov,
				mode:       os.ModeSymlink | 0o777,
				modTime:    fs.bootTime,
				fileid:     makeFileid(2, fnvStr(prov), 0),
				nlink:      1,
				linkTarget: target,
			}, nil
		}
		normProv := providers.NormalizeProvider(prov)
		if normProv == "" {
			return nil, os.ErrNotExist
		}
		if len(parts) == 2 {
			_, mtime := fs.mgr.Firehose().StatLog(normProv)
			return &resolvedNode{
				kind:    nodeDir,
				name:    prov,
				mode:    os.ModeDir | 0o755,
				modTime: mtime,
				fileid:  makeFileid(3, fnvStr(normProv), 0),
				nlink:   2,
			}, nil
		}
		if len(parts) == 3 && parts[2] == "log" {
			_, mtime := fs.mgr.Firehose().StatLog(normProv)
			return &resolvedNode{
				kind:     nodeFirehoseLog,
				name:     "log",
				mode:     0o440,
				modTime:  mtime,
				fileid:   makeFileid(3, fnvStr(normProv), 1),
				nlink:    1,
				provider: normProv,
			}, nil
		}
		if len(parts) == 3 && parts[2] == "log.pipe" {
			_, mtime := fs.mgr.Firehose().StatLog(normProv)
			return &resolvedNode{
				kind:       nodeSymlink,
				name:       "log.pipe",
				mode:       os.ModeSymlink | 0o777,
				modTime:    mtime,
				fileid:     makeFileid(3, fnvStr(normProv), 2),
				nlink:      1,
				linkTarget: fs.mgr.Firehose().ProviderPipePath(normProv),
			}, nil
		}
		sess := fs.mgr.GetByProviderSlug(normProv, parts[2])
		if sess == nil {
			return nil, os.ErrNotExist
		}
		// Distinct namespace (20) so directory alias views have clean non-colliding directory Fileids,
		// while file slots share canonical session slot behavior!
		return fs.resolveSessionSubpath(20, sess, parts[2], parts[3:])

	case "by-pid":
		if len(parts) == 1 {
			return &resolvedNode{
				kind:    nodeDir,
				name:    "by-pid",
				mode:    os.ModeDir | 0o755,
				modTime: fs.listingMtime(),
				fileid:  makeFileid(1, 3, 0),
				nlink:   2,
			}, nil
		}
		pid, err := strconv.Atoi(parts[1])
		if err != nil || pid <= 0 {
			return nil, os.ErrNotExist
		}
		byPID := fs.mgr.SessionsByPID()
		list := byPID[pid]
		if len(list) == 0 {
			return nil, os.ErrNotExist
		}
		if len(parts) == 2 {
			return &resolvedNode{
				kind:    nodeDir,
				name:    parts[1],
				mode:    os.ModeDir | 0o755,
				modTime: list[len(list)-1].UpdatedAt(),
				fileid:  makeFileid(4, uint64(pid), 0),
				nlink:   2,
			}, nil
		}
		if len(parts) == 3 {
			for _, s := range list {
				if s.ID == parts[2] {
					return &resolvedNode{
						kind:       nodeSymlink,
						name:       s.ID,
						mode:       os.ModeSymlink | 0o777,
						modTime:    s.UpdatedAt(),
						fileid:     makeFileid(5, uint64(pid), s.Seq),
						nlink:      1,
						linkTarget: "../../by-id/" + s.ID,
					}, nil
				}
			}
		}
		return nil, os.ErrNotExist

	case "latest":
		sess := fs.mgr.Latest()
		if sess == nil {
			return nil, os.ErrNotExist
		}
		if len(parts) == 1 {
			return &resolvedNode{
				kind:       nodeSymlink,
				name:       "latest",
				mode:       os.ModeSymlink | 0o777,
				modTime:    sess.UpdatedAt(),
				fileid:     makeFileid(6, 1, 0),
				nlink:      1,
				linkTarget: "by-id/" + sess.ID,
			}, nil
		}
		return fs.resolveSessionSubpath(10, sess, "latest", parts[1:])

	default:
		// Check if created via top-level `mkdir <provider>-<name>` (directory view):
		fs.mu.RLock()
		dirSess := fs.rootDirView[parts[0]]
		fs.mu.RUnlock()
		if dirSess != nil {
			return fs.resolveSessionSubpath(30, dirSess, parts[0], parts[1:])
		}

		// Top-level alias symlink (e.g. claude1, codex1, gemini1, worker1)
		sess := fs.mgr.GetByTopAlias(parts[0])
		if sess == nil {
			return nil, os.ErrNotExist
		}
		if len(parts) == 1 {
			return &resolvedNode{
				kind:       nodeSymlink,
				name:       parts[0],
				mode:       os.ModeSymlink | 0o777,
				modTime:    sess.UpdatedAt(),
				fileid:     makeFileid(7, fnvStr(parts[0]), sess.Seq),
				nlink:      1,
				linkTarget: "by-id/" + sess.ID,
			}, nil
		}
		return fs.resolveSessionSubpath(10, sess, parts[0], parts[1:])
	}
}

func (fs *AgentsFS) resolveSessionSubpath(ns uint8, sess *session.Session, dirName string, rest []string) (*resolvedNode, error) {
	if len(rest) == 0 {
		return &resolvedNode{
			kind:    nodeDir,
			name:    dirName,
			mode:    os.ModeDir | sess.FileMode(session.SlotDir).Perm(),
			modTime: sess.UpdatedAt(),
			fileid:  makeFileid(ns, sess.Seq, 0),
			nlink:   2,
			sess:    sess,
			slot:    session.SlotDir,
		}, nil
	}
	if len(rest) > 1 {
		return nil, os.ErrNotExist
	}
	slot, ok := parseSlotName(rest[0])
	if !ok {
		return nil, os.ErrNotExist
	}

	switch slot {
	case session.SlotThinkingPipe:
		return &resolvedNode{
			kind:       nodeSymlink,
			name:       rest[0],
			mode:       os.ModeSymlink | 0o777,
			modTime:    sess.UpdatedAt(),
			fileid:     makeFileid(ns, sess.Seq, uint64(slot)),
			nlink:      1,
			linkTarget: sess.ThinkingPipePath(),
			sess:       sess,
			slot:       slot,
		}, nil
	case session.SlotIOPipe:
		return &resolvedNode{
			kind:       nodeSymlink,
			name:       rest[0],
			mode:       os.ModeSymlink | 0o777,
			modTime:    sess.UpdatedAt(),
			fileid:     makeFileid(ns, sess.Seq, uint64(slot)),
			nlink:      1,
			linkTarget: sess.IOPipePath(),
			sess:       sess,
			slot:       slot,
		}, nil
	case session.SlotInPipe:
		return &resolvedNode{
			kind:       nodeSymlink,
			name:       rest[0],
			mode:       os.ModeSymlink | 0o777,
			modTime:    sess.UpdatedAt(),
			fileid:     makeFileid(ns, sess.Seq, uint64(slot)),
			nlink:      1,
			linkTarget: sess.InPipePath(),
			sess:       sess,
			slot:       slot,
		}, nil
	default:
		return &resolvedNode{
			kind:    nodeSessionFile,
			name:    rest[0],
			mode:    sess.FileMode(slot).Perm(),
			modTime: sess.UpdatedAt(),
			fileid:  makeFileid(10, sess.Seq, uint64(slot)), // share canonical inode ID for hard-file views
			nlink:   1,
			sess:    sess,
			slot:    slot,
		}, nil
	}
}

func (fs *AgentsFS) nodeToFileInfo(n *resolvedNode) os.FileInfo {
	var size int64
	modTime := n.modTime
	switch n.kind {
	case nodeDir:
		size = 512
	case nodeSymlink:
		size = int64(len(n.linkTarget))
	case nodeSessionFile:
		size = n.sess.SnapshotSize(n.slot)
	case nodeFirehoseLog:
		size, modTime = fs.mgr.Firehose().StatLog(n.provider)
	}
	return &syntheticFileInfo{
		name:    n.name,
		size:    size,
		mode:    n.mode,
		modTime: modTime,
		sys: &nfsfile.FileInfo{
			Nlink:  n.nlink,
			UID:    fs.uid,
			GID:    fs.gid,
			Fileid: n.fileid,
		},
	}
}

// billy.Filesystem methods

func (fs *AgentsFS) Lstat(filename string) (os.FileInfo, error) {
	n, err := fs.resolve(splitClean(filename))
	if err != nil {
		return nil, err
	}
	return fs.nodeToFileInfo(n), nil
}

func (fs *AgentsFS) Stat(filename string) (os.FileInfo, error) {
	parts := splitClean(filename)
	n, err := fs.resolve(parts)
	if err != nil {
		return nil, err
	}
	if n.kind == nodeSymlink {
		// Follow internal VFS symlinks (e.g. "claude1" -> "by-id/<id>", "by-provider/anthropic" -> "claude").
		if strings.HasPrefix(n.linkTarget, "/") {
			return os.Stat(n.linkTarget)
		}
		parent := ""
		if len(parts) > 1 {
			parent = strings.Join(parts[:len(parts)-1], "/")
		}
		resolved := path.Join(parent, n.linkTarget)
		rn, rErr := fs.resolve(splitClean(resolved))
		if rErr != nil {
			return nil, rErr
		}
		return fs.nodeToFileInfo(rn), nil
	}
	return fs.nodeToFileInfo(n), nil
}

func (fs *AgentsFS) Readlink(link string) (string, error) {
	n, err := fs.resolve(splitClean(link))
	if err != nil {
		return "", err
	}
	if n.kind != nodeSymlink {
		return "", os.ErrInvalid
	}
	return n.linkTarget, nil
}

func (fs *AgentsFS) ReadDir(dirPath string) ([]os.FileInfo, error) {
	parts := splitClean(dirPath)
	n, err := fs.resolve(parts)
	if err != nil {
		return nil, err
	}
	if n.kind == nodeSymlink && !strings.HasPrefix(n.linkTarget, "/") {
		parent := ""
		if len(parts) > 1 {
			parent = strings.Join(parts[:len(parts)-1], "/")
		}
		return fs.ReadDir(path.Join(parent, n.linkTarget))
	}
	if n.kind != nodeDir {
		return nil, os.ErrInvalid
	}

	// Session directory contents:
	if n.sess != nil {
		out := make([]os.FileInfo, 0, len(sessionEntryNames))
		for _, e := range sessionEntryNames {
			sub, sErr := fs.resolveSessionSubpath(10, n.sess, n.name, []string{e.name})
			if sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		return out, nil
	}

	if len(parts) == 0 {
		var names []string
		names = append(names, "by-id", "by-provider", "by-pid", "log", "log.pipe")
		if fs.mgr.Latest() != nil {
			names = append(names, "latest")
		}
		aliases := fs.mgr.TopAliasesSnapshot()
		var aliasNames []string
		for a := range aliases {
			aliasNames = append(aliasNames, a)
		}
		fs.mu.RLock()
		for k := range fs.rootDirView {
			if _, exists := aliases[k]; !exists {
				aliasNames = append(aliasNames, k)
			}
		}
		fs.mu.RUnlock()
		sort.Strings(aliasNames)
		names = append(names, aliasNames...)

		var out []os.FileInfo
		for _, name := range names {
			if sub, sErr := fs.resolve([]string{name}); sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		return out, nil
	}

	switch parts[0] {
	case "by-id":
		sessions := fs.mgr.ListSessions()
		out := make([]os.FileInfo, 0, len(sessions))
		for _, s := range sessions {
			if sub, sErr := fs.resolve([]string{"by-id", s.ID}); sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		return out, nil

	case "by-provider":
		if len(parts) == 1 {
			names := []string{"agy", "anthropic", "claude", "codex", "gemini", "google", "grok", "openai", "xai"}
			out := make([]os.FileInfo, 0, len(names))
			for _, name := range names {
				if sub, sErr := fs.resolve([]string{"by-provider", name}); sErr == nil {
					out = append(out, fs.nodeToFileInfo(sub))
				}
			}
			return out, nil
		}
		list := fs.mgr.ListByProvider(parts[1])
		out := make([]os.FileInfo, 0, len(list)+2)
		for _, fixed := range []string{"log", "log.pipe"} {
			if sub, sErr := fs.resolve([]string{"by-provider", parts[1], fixed}); sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		for _, s := range list {
			if sub, sErr := fs.resolve([]string{"by-provider", parts[1], s.Slug()}); sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		return out, nil

	case "by-pid":
		byPID := fs.mgr.SessionsByPID()
		if len(parts) == 1 {
			pids := make([]int, 0, len(byPID))
			for pid := range byPID {
				pids = append(pids, pid)
			}
			sort.Ints(pids)
			out := make([]os.FileInfo, 0, len(pids))
			for _, pid := range pids {
				if sub, sErr := fs.resolve([]string{"by-pid", strconv.Itoa(pid)}); sErr == nil {
					out = append(out, fs.nodeToFileInfo(sub))
				}
			}
			return out, nil
		}
		pid, _ := strconv.Atoi(parts[1])
		list := byPID[pid]
		out := make([]os.FileInfo, 0, len(list))
		for _, s := range list {
			if sub, sErr := fs.resolve([]string{"by-pid", parts[1], s.ID}); sErr == nil {
				out = append(out, fs.nodeToFileInfo(sub))
			}
		}
		return out, nil
	}

	return nil, os.ErrNotExist
}

func (fs *AgentsFS) Open(filename string) (billy.File, error) {
	n, err := fs.resolve(splitClean(filename))
	if err != nil {
		return nil, err
	}
	// go-nfs opens the file again for every READ RPC, so append-only logs are read in
	// place rather than copied whole on each open (which made reads O(size^2)).
	if n.kind == nodeFirehoseLog {
		fh, prov := fs.mgr.Firehose(), n.provider
		return &liveReadFile{
			name:   filename,
			size:   func() int64 { sz, _ := fh.StatLog(prov); return sz },
			readAt: func(p []byte, off int64) (int, error) { return fh.ReadLogAt(prov, p, off) },
		}, nil
	}
	if n.kind != nodeSessionFile {
		return nil, os.ErrPermission
	}
	// Enforce POSIX owner/group read bit (e.g. `chmod 0000 thinking` -> EACCES).
	if n.mode.Perm()&0o444 == 0 {
		return nil, os.ErrPermission
	}
	if session.IsAppendLog(n.slot) {
		sess, slot := n.sess, n.slot
		return &liveReadFile{
			name:   filename,
			size:   func() int64 { return sess.SnapshotSize(slot) },
			readAt: func(p []byte, off int64) (int, error) { return sess.ReadSnapshotAt(slot, p, off) },
		}, nil
	}
	data := n.sess.ReadSnapshot(n.slot)
	return &readOnlyFile{
		name: filename,
		data: data,
	}, nil
}

func (fs *AgentsFS) OpenFile(filename string, flag int, perm os.FileMode) (billy.File, error) {
	// Compatibility with willscott/go-nfs SetFileAttributes.Apply which passes os.O_WRONLY|os.O_EXCL
	// without os.O_CREATE when handling SETATTR(size=0)!
	if flag&os.O_CREATE == 0 {
		flag &^= os.O_EXCL
	}

	n, err := fs.resolve(splitClean(filename))
	if err != nil {
		return nil, err
	}
	if n.kind != nodeSessionFile && n.kind != nodeFirehoseLog {
		return nil, os.ErrPermission
	}

	wantWrite := flag&(os.O_WRONLY|os.O_RDWR|os.O_TRUNC|os.O_APPEND) != 0
	if !wantWrite {
		return fs.Open(filename)
	}
	if n.kind != nodeSessionFile {
		return nil, os.ErrPermission
	}

	// Only `ctl` and `io` are writable synthetic regular files; check write permission bit (0222).
	if (n.slot != session.SlotCtl && n.slot != session.SlotIO) || n.mode.Perm()&0o222 == 0 {
		return nil, os.ErrPermission
	}

	return &sessionWriteFile{
		name:          filename,
		sess:          n.sess,
		slot:          n.slot,
		transcriptLen: n.sess.SnapshotSize(n.slot),
	}, nil
}

func (fs *AgentsFS) Create(filename string) (billy.File, error) {
	return fs.OpenFile(filename, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
}

func (fs *AgentsFS) MkdirAll(dirPath string, perm os.FileMode) error {
	parts := splitClean(dirPath)
	if len(parts) == 1 && parts[0] == ".invalid-dotfile" {
		return os.ErrPermission
	}

	// Primary spawn path: `mkdir ~/.agt/fs/by-provider/<provider>/<name>`
	if len(parts) == 3 && parts[0] == "by-provider" {
		prov := providers.NormalizeProvider(parts[1])
		if prov == "" {
			return os.ErrPermission
		}
		_, err := fs.mgr.Spawn(prov, parts[2], "", "")
		return err
	}

	// Convenience root spawn path: `mkdir ~/.agt/fs/<provider>-<name>` (e.g. `mkdir claude-worker1`)
	if len(parts) == 1 {
		prefix, rest, ok := strings.Cut(parts[0], "-")
		prov := providers.NormalizeProvider(prefix)
		if ok && prov != "" && rest != "" {
			sess, err := fs.mgr.Spawn(prov, rest, "", "")
			if err != nil {
				return err
			}
			fs.mu.Lock()
			fs.rootDirView[parts[0]] = sess
			fs.mu.Unlock()
			return nil
		}
	}

	return os.ErrPermission
}

func (fs *AgentsFS) Remove(filename string) error                    { return os.ErrPermission }
func (fs *AgentsFS) Rename(oldpath, newpath string) error            { return os.ErrPermission }
func (fs *AgentsFS) TempFile(dir, prefix string) (billy.File, error) { return nil, os.ErrPermission }
func (fs *AgentsFS) Symlink(target, link string) error               { return os.ErrPermission }
func (fs *AgentsFS) Chroot(p string) (billy.Filesystem, error)       { return nil, billy.ErrNotSupported }
func (fs *AgentsFS) Root() string                                    { return "/" }

// billy.Change implementation (chmod + benign chown/chtimes for NFSv3 SETATTR compatibility)

func (fs *AgentsFS) Chmod(name string, mode os.FileMode) error {
	n, err := fs.resolve(splitClean(name))
	if err != nil {
		return err
	}
	if n.sess == nil {
		return os.ErrPermission
	}
	return n.sess.SetFileMode(n.slot, mode)
}

func (fs *AgentsFS) Lchown(name string, uid, gid int) error { return nil }
func (fs *AgentsFS) Chown(name string, uid, gid int) error  { return nil }
func (fs *AgentsFS) Chtimes(name string, atime, mtime time.Time) error {
	return nil
}

// Synthetic os.FileInfo & billy.File types

type syntheticFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
	sys     *nfsfile.FileInfo
}

func (fi *syntheticFileInfo) Name() string       { return fi.name }
func (fi *syntheticFileInfo) Size() int64        { return fi.size }
func (fi *syntheticFileInfo) Mode() os.FileMode  { return fi.mode }
func (fi *syntheticFileInfo) ModTime() time.Time { return fi.modTime }
func (fi *syntheticFileInfo) IsDir() bool        { return fi.mode.IsDir() }
func (fi *syntheticFileInfo) Sys() any           { return fi.sys }

type readOnlyFile struct {
	name   string
	data   []byte
	offset int64
}

func (f *readOnlyFile) Name() string { return f.name }

func (f *readOnlyFile) Read(p []byte) (int, error) {
	if f.offset >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.offset:])
	f.offset += int64(n)
	return n, nil
}

func (f *readOnlyFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *readOnlyFile) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.offset + offset
	case io.SeekEnd:
		next = int64(len(f.data)) + offset
	default:
		return 0, os.ErrInvalid
	}
	if next < 0 {
		return 0, os.ErrInvalid
	}
	f.offset = next
	return f.offset, nil
}

func (f *readOnlyFile) Write(p []byte) (int, error) { return 0, os.ErrPermission }
func (f *readOnlyFile) Close() error                { return nil }
func (f *readOnlyFile) Lock() error                 { return nil }
func (f *readOnlyFile) Unlock() error               { return nil }
func (f *readOnlyFile) Truncate(size int64) error   { return os.ErrPermission }

// liveReadFile is a read-only billy.File over a buffer that only grows (or is reset),
// read in place through readAt instead of from a copied snapshot.
type liveReadFile struct {
	name   string
	size   func() int64
	readAt func(p []byte, off int64) (int, error)
	offset int64
}

func (f *liveReadFile) Name() string { return f.name }

func (f *liveReadFile) Read(p []byte) (int, error) {
	n, err := f.readAt(p, f.offset)
	f.offset += int64(n)
	if n > 0 && err == io.EOF {
		err = nil // io.Reader reports EOF on the next call
	}
	return n, err
}

func (f *liveReadFile) ReadAt(p []byte, off int64) (int, error) { return f.readAt(p, off) }

func (f *liveReadFile) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.offset + offset
	case io.SeekEnd:
		next = f.size() + offset
	default:
		return 0, os.ErrInvalid
	}
	if next < 0 {
		return 0, os.ErrInvalid
	}
	f.offset = next
	return f.offset, nil
}

func (f *liveReadFile) Write(p []byte) (int, error) { return 0, os.ErrPermission }
func (f *liveReadFile) Close() error                { return nil }
func (f *liveReadFile) Lock() error                 { return nil }
func (f *liveReadFile) Unlock() error               { return nil }
func (f *liveReadFile) Truncate(size int64) error   { return os.ErrPermission }

// sessionWriteFile implements split write semantics for `ctl` and `io`:
// - Truncate(0) clears only the pending write buffer (never wiping readable transcripts!)
// - Seek handles both multi-chunk streaming offsets and O_APPEND (`offset == transcriptLen`)
type sessionWriteFile struct {
	name          string
	sess          *session.Session
	slot          session.FileSlot
	transcriptLen int64
	offset        int64
	buf           bytes.Buffer
}

func (w *sessionWriteFile) Name() string { return w.name }

func (w *sessionWriteFile) Read(p []byte) (int, error) {
	return 0, io.EOF
}

func (w *sessionWriteFile) ReadAt(p []byte, off int64) (int, error) {
	return 0, io.EOF
}

func (w *sessionWriteFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		w.offset = offset
	case io.SeekCurrent:
		w.offset += offset
	case io.SeekEnd:
		w.offset = w.transcriptLen + offset
	default:
		return 0, os.ErrInvalid
	}
	if w.offset < 0 {
		w.offset = 0
	}
	return w.offset, nil
}

func (w *sessionWriteFile) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *sessionWriteFile) Truncate(size int64) error {
	if size == 0 {
		w.buf.Reset()
		w.offset = 0
	}
	return nil
}

func (w *sessionWriteFile) Close() error {
	if w.buf.Len() == 0 {
		return nil
	}
	switch w.slot {
	case session.SlotCtl:
		return w.sess.ExecCtl(w.buf.String())
	case session.SlotIO:
		// If offset > 0 and wasn't simply an O_APPEND at transcriptLen, this RPC is chunk 2+ of a stream!
		multi := w.offset > 0 && w.offset != w.transcriptLen
		w.sess.WriteIOChunk(w.buf.Bytes(), multi)
		return nil
	default:
		return os.ErrPermission
	}
}

func (w *sessionWriteFile) Lock() error   { return nil }
func (w *sessionWriteFile) Unlock() error { return nil }

// Stateless <= 54-byte NFSv3 File Handle Handler (RFC 1813 NFS3_FHSIZE = 64)

const (
	fhRoot byte = iota + 1
	fhByIDRoot
	fhByProviderRoot
	fhByPIDRoot
	fhLatest
	fhProviderEntry
	fhByIDSession
	fhByProviderSession
	fhByPIDDir
	fhByPIDEntry
	fhTopAlias
	fhRootLog
	fhRootLogPipe
	fhProviderLog
	fhProviderLogPipe
)

var provCodeToName = map[byte]string{
	1: "claude",
	2: "openai",
	3: "gemini",
	4: "anthropic",
	5: "codex",
	6: "google",
	7: "agy",
	8: "grok",
	9: "xai",
}

var provNameToCode = map[string]byte{
	"claude":    1,
	"openai":    2,
	"gemini":    3,
	"anthropic": 4,
	"codex":     5,
	"google":    6,
	"agy":       7,
	"grok":      8,
	"xai":       9,
}

type StatelessNFSHandler struct {
	fs    *AgentsFS
	epoch uint32
}

func NewStatelessNFSHandler(fs *AgentsFS) *StatelessNFSHandler {
	var b [4]byte
	_, _ = rand.Read(b[:])
	epoch := binary.LittleEndian.Uint32(b[:])
	if epoch == 0 {
		epoch = 1
	}
	return &StatelessNFSHandler{
		fs:    fs,
		epoch: epoch,
	}
}

func (h *StatelessNFSHandler) Mount(ctx context.Context, conn net.Conn, req nfs.MountRequest) (nfs.MountStatus, billy.Filesystem, []nfs.AuthFlavor) {
	return nfs.MountStatusOk, h.fs, []nfs.AuthFlavor{nfs.AuthFlavorNull}
}

func (h *StatelessNFSHandler) Change(f billy.Filesystem) billy.Change {
	return h.fs
}

func (h *StatelessNFSHandler) FSStat(ctx context.Context, f billy.Filesystem, s *nfs.FSStat) error {
	s.TotalSize = 1 << 30
	s.FreeSize = 1 << 30
	s.AvailableSize = 1 << 30
	s.TotalFiles = 1 << 20
	s.FreeFiles = 1 << 20
	s.AvailableFiles = 1 << 20
	return nil
}

func (h *StatelessNFSHandler) HandleLimit() int {
	return math.MaxInt32
}

func (h *StatelessNFSHandler) InvalidateHandle(billy.Filesystem, []byte) error {
	return nil
}

func (h *StatelessNFSHandler) makeHandle(kind byte, payload []byte) []byte {
	if len(payload) > 58 {
		payload = payload[:58]
	}
	rawLen := 6 + len(payload)
	alignedLen := (rawLen + 3) &^ 3 // CRITICAL: must be a multiple of 4 bytes due to go-nfs xdr.ReadOpaque!
	b := make([]byte, alignedLen)
	binary.LittleEndian.PutUint32(b[0:4], h.epoch)
	b[4] = kind
	b[5] = byte(len(payload))
	copy(b[6:], payload)
	return b
}

func (h *StatelessNFSHandler) ToHandle(_ billy.Filesystem, p []string) []byte {
	var parts []string
	for _, seg := range p {
		if seg != "" && seg != "/" {
			parts = append(parts, seg)
		}
	}
	if len(parts) == 0 {
		return h.makeHandle(fhRoot, nil)
	}

	switch parts[0] {
	case "log":
		if len(parts) == 1 {
			return h.makeHandle(fhRootLog, nil)
		}
	case "log.pipe":
		if len(parts) == 1 {
			return h.makeHandle(fhRootLogPipe, nil)
		}

	case "by-id":
		if len(parts) == 1 {
			return h.makeHandle(fhByIDRoot, nil)
		}
		if sess := h.fs.mgr.GetByID(parts[1]); sess != nil {
			slot := session.SlotDir
			if len(parts) >= 3 {
				if sl, ok := parseSlotName(parts[2]); ok {
					slot = sl
				}
			}
			var pay [9]byte
			binary.LittleEndian.PutUint64(pay[0:8], sess.Seq)
			pay[8] = byte(slot)
			return h.makeHandle(fhByIDSession, pay[:])
		}

	case "by-provider":
		if len(parts) == 1 {
			return h.makeHandle(fhByProviderRoot, nil)
		}
		pCode := provNameToCode[strings.ToLower(parts[1])]
		if len(parts) == 2 && pCode != 0 {
			return h.makeHandle(fhProviderEntry, []byte{pCode})
		}
		if len(parts) == 3 && pCode != 0 && parts[2] == "log" {
			return h.makeHandle(fhProviderLog, []byte{pCode})
		}
		if len(parts) == 3 && pCode != 0 && parts[2] == "log.pipe" {
			return h.makeHandle(fhProviderLogPipe, []byte{pCode})
		}
		if len(parts) >= 3 && pCode != 0 {
			if sess := h.fs.mgr.GetByProviderSlug(parts[1], parts[2]); sess != nil {
				slot := session.SlotDir
				if len(parts) >= 4 {
					if sl, ok := parseSlotName(parts[3]); ok {
						slot = sl
					}
				}
				var pay [10]byte
				pay[0] = pCode
				binary.LittleEndian.PutUint64(pay[1:9], sess.Seq)
				pay[9] = byte(slot)
				return h.makeHandle(fhByProviderSession, pay[:])
			}
		}

	case "by-pid":
		if len(parts) == 1 {
			return h.makeHandle(fhByPIDRoot, nil)
		}
		pid, _ := strconv.Atoi(parts[1])
		if len(parts) == 2 && pid > 0 {
			var pay [4]byte
			binary.LittleEndian.PutUint32(pay[0:4], uint32(pid))
			return h.makeHandle(fhByPIDDir, pay[:])
		}
		if len(parts) == 3 && pid > 0 {
			if sess := h.fs.mgr.GetByID(parts[2]); sess != nil {
				var pay [12]byte
				binary.LittleEndian.PutUint32(pay[0:4], uint32(pid))
				binary.LittleEndian.PutUint64(pay[4:12], sess.Seq)
				return h.makeHandle(fhByPIDEntry, pay[:])
			}
		}

	case "latest":
		if len(parts) == 1 {
			return h.makeHandle(fhLatest, nil)
		}
	}

	// Top-level alias or top-level mkdir dir view (<= 64-byte NFS3_FHSIZE, 4-byte aligned)
	rel := strings.Join(parts, "/")
	if len(rel) > 58 {
		rel = rel[:58]
	}
	return h.makeHandle(fhTopAlias, []byte(rel))
}

var errStaleHandle = errors.New("stale NFS handle")

func (h *StatelessNFSHandler) FromHandle(fh []byte) (billy.Filesystem, []string, error) {
	if len(fh) < 6 {
		return nil, nil, errStaleHandle
	}
	if binary.LittleEndian.Uint32(fh[0:4]) != h.epoch {
		return nil, nil, errStaleHandle
	}
	kind := fh[4]
	payLen := int(fh[5])
	if 6+payLen > len(fh) {
		return nil, nil, errStaleHandle
	}
	pay := fh[6 : 6+payLen]

	switch kind {
	case fhRoot:
		return h.fs, []string{}, nil
	case fhByIDRoot:
		return h.fs, []string{"by-id"}, nil
	case fhByProviderRoot:
		return h.fs, []string{"by-provider"}, nil
	case fhByPIDRoot:
		return h.fs, []string{"by-pid"}, nil
	case fhLatest:
		return h.fs, []string{"latest"}, nil
	case fhRootLog:
		return h.fs, []string{"log"}, nil
	case fhRootLogPipe:
		return h.fs, []string{"log.pipe"}, nil
	case fhProviderLog:
		if len(pay) < 1 || provCodeToName[pay[0]] == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-provider", provCodeToName[pay[0]], "log"}, nil
	case fhProviderLogPipe:
		if len(pay) < 1 || provCodeToName[pay[0]] == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-provider", provCodeToName[pay[0]], "log.pipe"}, nil

	case fhProviderEntry:
		if len(pay) < 1 {
			return nil, nil, errStaleHandle
		}
		pName := provCodeToName[pay[0]]
		if pName == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-provider", pName}, nil

	case fhByIDSession:
		if len(pay) < 9 {
			return nil, nil, errStaleHandle
		}
		seq := binary.LittleEndian.Uint64(pay[0:8])
		slot := session.FileSlot(pay[8])
		sess := h.fs.mgr.GetBySeq(seq)
		if sess == nil {
			return nil, nil, errStaleHandle
		}
		if slot == session.SlotDir {
			return h.fs, []string{"by-id", sess.ID}, nil
		}
		sName := slotToName(slot)
		if sName == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-id", sess.ID, sName}, nil

	case fhByProviderSession:
		if len(pay) < 10 {
			return nil, nil, errStaleHandle
		}
		pName := provCodeToName[pay[0]]
		seq := binary.LittleEndian.Uint64(pay[1:9])
		slot := session.FileSlot(pay[9])
		sess := h.fs.mgr.GetBySeq(seq)
		if pName == "" || sess == nil {
			return nil, nil, errStaleHandle
		}
		if slot == session.SlotDir {
			return h.fs, []string{"by-provider", pName, sess.Slug()}, nil
		}
		sName := slotToName(slot)
		if sName == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-provider", pName, sess.Slug(), sName}, nil

	case fhByPIDDir:
		if len(pay) < 4 {
			return nil, nil, errStaleHandle
		}
		pid := binary.LittleEndian.Uint32(pay[0:4])
		return h.fs, []string{"by-pid", strconv.FormatUint(uint64(pid), 10)}, nil

	case fhByPIDEntry:
		if len(pay) < 12 {
			return nil, nil, errStaleHandle
		}
		pid := binary.LittleEndian.Uint32(pay[0:4])
		seq := binary.LittleEndian.Uint64(pay[4:12])
		sess := h.fs.mgr.GetBySeq(seq)
		if sess == nil {
			return nil, nil, errStaleHandle
		}
		return h.fs, []string{"by-pid", strconv.FormatUint(uint64(pid), 10), sess.ID}, nil

	case fhTopAlias:
		rel := string(pay)
		if rel == "" {
			return nil, nil, errStaleHandle
		}
		return h.fs, strings.Split(rel, "/"), nil
	}

	return nil, nil, errStaleHandle
}

func fnvStr(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

var _ billy.Filesystem = (*AgentsFS)(nil)
var _ billy.Change = (*AgentsFS)(nil)
var _ billy.Capable = (*AgentsFS)(nil)
var _ nfs.Handler = (*StatelessNFSHandler)(nil)
