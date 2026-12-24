//go:build linux

package linux_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/tools/testcount"
)

var (
	registrarMu  sync.Mutex
	registrarBin string
	registrarDir string
)

// registrarBinary builds the node-driver-registrar of the release that the chart pins, from the tag and not from an
// image: the tag has to point at the pinned commit, and the module has no /v2 in its path, so only a clone builds.
func registrarBinary(t *testing.T) string {
	t.Helper()
	registrarMu.Lock()
	defer registrarMu.Unlock()
	if registrarBin != "" {
		return registrarBin
	}
	if path := os.Getenv("MOTTE_TEST_REGISTRAR"); path != "" {
		registrarBin = binary(t, "MOTTE_TEST_REGISTRAR", "")
		return registrarBin
	}
	values, err := os.ReadFile("../../charts/motte-vfsd/values.yaml")
	mustf(t, err, "read the chart values")
	pin := func(key string) string {
		m := regexp.MustCompile(`(?m)^  ` + key + `: (\S+)$`).FindSubmatch(values)
		if m == nil {
			t.Fatalf("the chart values pin no registrar %s", key)
		}
		return string(m[1])
	}
	version, commit := pin("version"), pin("commit")
	dir, err := os.MkdirTemp("", "registrar-build")
	mustf(t, err, "build dir")
	registrarDir = dir
	src, out := filepath.Join(dir, "src"), filepath.Join(dir, "registrar")
	run := func(cwd, name string, args ...string) string {
		cmd := testcount.Command(t, name, args...)
		cmd.Dir = cwd
		b, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", name, args, err, b)
		}
		return strings.TrimSpace(string(b))
	}
	run(dir, "git", "clone", "--quiet", "--depth", "1", "--branch", version, "https://github.com/kubernetes-csi/node-driver-registrar", src)
	if got := run(src, "git", "rev-parse", "HEAD"); got != commit {
		t.Fatalf("the tag %s points at %s, the chart pins %s", version, got, commit)
	}
	run(src, "go", "build", "-o", out, "./cmd/csi-node-driver-registrar")
	registrarBin = out
	return out
}

// regWatch records what a kubelet reacts to in its registration directory: a created name registers a driver and a
// removed name unregisters it. A kubelet ignores a name with a leading dot.
type regWatch struct {
	mu   sync.Mutex
	ev   []string
	wake chan struct{}
}

func watchRegistration(t *testing.T, dir string) *regWatch {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	mustf(t, err, "inotify")
	stop, err := unix.Eventfd(0, unix.EFD_CLOEXEC)
	if err != nil {
		_ = unix.Close(fd)
		t.Fatalf("eventfd: %v", err)
	}
	w := &regWatch{wake: make(chan struct{}, 1)}
	done := make(chan struct{})
	t.Cleanup(func() {
		_, _ = unix.Write(stop, []byte{1, 0, 0, 0, 0, 0, 0, 0})
		<-done
		_ = unix.Close(fd)
		_ = unix.Close(stop)
	})
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for {
			fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}, {Fd: int32(stop), Events: unix.POLLIN}}
			if _, err := unix.Poll(fds, -1); err != nil {
				if err == unix.EINTR {
					continue
				}
				return
			}
			if fds[1].Revents != 0 {
				return
			}
			n, err := unix.Read(fd, buf)
			if err != nil {
				if err == unix.EAGAIN || err == unix.EINTR {
					continue
				}
				return
			}
			for off := 0; off+unix.SizeofInotifyEvent <= n; {
				e := (*unix.InotifyEvent)(unsafe.Pointer(&buf[off]))
				name := strings.TrimRight(string(buf[off+unix.SizeofInotifyEvent:off+unix.SizeofInotifyEvent+int(e.Len)]), "\x00")
				sign := "+"
				if e.Mask&(unix.IN_DELETE|unix.IN_MOVED_FROM) != 0 {
					sign = "-"
				}
				if !strings.HasPrefix(name, ".") {
					w.mu.Lock()
					w.ev = append(w.ev, sign+name)
					w.mu.Unlock()
				}
				select {
				case w.wake <- struct{}{}:
				default:
				}
				off += unix.SizeofInotifyEvent + int(e.Len)
			}
		}
	}()
	_, err = unix.InotifyAddWatch(fd, dir, unix.IN_CREATE|unix.IN_DELETE|unix.IN_MOVED_FROM|unix.IN_MOVED_TO)
	mustf(t, err, "watch the registration directory")
	return w
}

func (w *regWatch) events() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.ev...)
}

func (w *regWatch) await(t *testing.T, ev string, after int) int {
	t.Helper()
	deadline := time.After(60 * time.Second) //lint:allow wallclock a registrar that does not register has no event
	for {
		for i, e := range w.events() {
			if i >= after && e == ev {
				return i + 1
			}
		}
		select {
		case <-w.wake:
		case <-deadline:
			t.Fatalf("timed out waiting for %s after event %d: %v", ev, after, w.events())
		}
	}
}

func (r *csiRig) registrar(t *testing.T, name, regDir string) *daemon {
	t.Helper()
	cmd := testcount.Command(t, registrarBin, "--csi-address="+r.sock, "--kubelet-registration-path="+r.sock, "--plugin-registration-path="+regDir)
	cmd.Dir = r.dir
	return spawn(t, name, cmd)
}
