package store_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestProbeBareKernel(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	rel, _ := exec.Command("uname", "-a").Output()
	fmt.Fprintf(&out, "uname: %s", rel)
	dm, _ := os.ReadFile("/proc/version")
	fmt.Fprintf(&out, "proc/version: %s", dm)
	fs, _ := exec.Command("sh", "-c", "df -T "+os.TempDir()+" | tail -1; nproc").Output()
	fmt.Fprintf(&out, "tmpdir fs: %s", fs)
	dir := t.TempDir()
	f, err := os.OpenFile(dir, unix.O_TMPFILE|os.O_WRONLY, 0o644)
	if err == nil {
		_, _ = f.Write([]byte("x"))
		err = unix.Linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(int(f.Fd())), unix.AT_FDCWD, filepath.Join(dir, "linked"), unix.AT_SYMLINK_FOLLOW)
		f.Close()
	}
	fmt.Fprintf(&out, "O_TMPFILE+linkat: %v\n", err)
	data := make([]byte, 4096)
	const n = 10000
	modes := map[string]func(d string, i int){
		"temp+flock+rename": func(d string, i int) {
			g, _ := os.CreateTemp(d, ".tmp-")
			_ = syscall.Flock(int(g.Fd()), syscall.LOCK_EX)
			_, _ = g.Write(data)
			_ = os.Rename(g.Name(), filepath.Join(d, "f"+strconv.Itoa(i)))
			g.Close()
		},
		"temp+rename": func(d string, i int) {
			g, _ := os.CreateTemp(d, ".tmp-")
			_, _ = g.Write(data)
			_ = os.Rename(g.Name(), filepath.Join(d, "f"+strconv.Itoa(i)))
			g.Close()
		},
		"tmpfile+linkat": func(d string, i int) {
			g, err := os.OpenFile(d, unix.O_TMPFILE|os.O_WRONLY, 0o644)
			if err != nil {
				return
			}
			_, _ = g.Write(data)
			_ = unix.Linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(int(g.Fd())), unix.AT_FDCWD, filepath.Join(d, "f"+strconv.Itoa(i)), unix.AT_SYMLINK_FOLLOW)
			g.Close()
		},
		"append to one segment": nil,
	}
	for name, fn := range modes {
		for _, w := range []int{1, 8} {
			d := filepath.Join(t.TempDir(), name, strconv.Itoa(w))
			for k := 0; k < 256; k++ {
				_ = os.MkdirAll(filepath.Join(d, fmt.Sprintf("%02x", k)), 0o755)
			}
			t0 := time.Now()
			if fn == nil {
				seg, _ := os.Create(filepath.Join(d, "seg"))
				var mu sync.Mutex
				var wg sync.WaitGroup
				for k := 0; k < w; k++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := k; i < n; i += w {
							mu.Lock()
							_, _ = seg.Write(data)
							mu.Unlock()
						}
					}()
				}
				wg.Wait()
				_ = seg.Sync()
			} else {
				var wg sync.WaitGroup
				for k := 0; k < w; k++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := k; i < n; i += w {
							fn(filepath.Join(d, fmt.Sprintf("%02x", i%256)), i)
						}
					}()
				}
				wg.Wait()
			}
			fmt.Fprintf(&out, "%-24s workers %d: %v for %d files\n", name, w, time.Since(t0), n)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		name := strings.NewReplacer(" ", "_", "/", "_", ":", "=").Replace(line)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			time.Sleep(6 * time.Second) //lint:allow wallclock a report that the runner prints only for slow tests
		})
	}
}
