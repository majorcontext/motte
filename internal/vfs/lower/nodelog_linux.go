//go:build linux

package lower

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

type logKey struct {
	dev, ino uint64
	name     string
}

var logHolds struct {
	sync.Mutex
	m map[logKey]struct{}
}

type logHold struct {
	l    *nodeid.FileLog
	dir  int
	name string
	key  logKey
}

func createLog(path string, h nodeid.Header) (*logHold, error) {
	dirPath, name := ".", path
	if i := strings.LastIndexByte(path, '/'); i >= 0 {
		dirPath, name = path[:i+1], path[i+1:]
	}
	if name == "" || name == "." || name == ".." {
		return nil, fmt.Errorf("vfs: node log path %q names no file", path)
	}
	dir, err := syscall.Open(dirPath, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("vfs: node log directory: %w", err)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(dir, &st); err != nil {
		_ = syscall.Close(dir)
		return nil, err
	}
	if st.Mode&0o077 != 0 || int(st.Uid) != os.Geteuid() {
		_ = syscall.Close(dir)
		return nil, errors.New("vfs: node log directory is not private to this process")
	}
	key := logKey{uint64(st.Dev), uint64(st.Ino), name}
	if !reserveLog(key) {
		_ = syscall.Close(dir)
		return nil, fmt.Errorf("vfs: node log %q belongs to a live mount", path)
	}
	hold := &logHold{dir: dir, name: name, key: key}
	fd, err := syscall.Openat(dir, name, syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		hold.release()
		return nil, fmt.Errorf("vfs: node log: %w", err)
	}
	hold.l, err = nodeid.NewFileLog(os.NewFile(uintptr(fd), name), h)
	if err != nil {
		err = errors.Join(err, syscall.Unlinkat(dir, name))
		hold.release()
		return nil, err
	}
	return hold, nil
}

func reserveLog(k logKey) bool {
	logHolds.Lock()
	defer logHolds.Unlock()
	if logHolds.m == nil {
		logHolds.m = map[logKey]struct{}{}
	}
	if _, ok := logHolds.m[k]; ok {
		return false
	}
	logHolds.m[k] = struct{}{}
	return true
}

func (h *logHold) release() {
	logHolds.Lock()
	delete(logHolds.m, h.key)
	logHolds.Unlock()
	_ = syscall.Close(h.dir)
}

func (h *logHold) close() {
	if h.l == nil {
		return
	}
	_ = h.l.Close()
	h.release()
}

func (h *logHold) rollback() error {
	if h.l == nil {
		return nil
	}
	_ = h.l.Close()
	err := syscall.Unlinkat(h.dir, h.name)
	h.release()
	return err
}
