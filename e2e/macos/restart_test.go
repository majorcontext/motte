//go:build darwin

package macos_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/gitpack"
)

// TestDaemonOnAMount runs one daemon on a mount point that is a symbolic link to a name in the wrong case, through the steps that a user can
// see. Each step leaves the mount as the next one needs it.
func TestDaemonOnAMount(t *testing.T) {
	t.Parallel()
	d := newDaemon(t)
	real := filepath.Join(d.tmp, "real")
	mustf(t, os.Mkdir(real, 0o755), "make the directory behind the link")
	behind, err := filepath.EvalSymlinks(real)
	mustf(t, err, "resolve the directory behind the link")
	wrongCase := filepath.Join(d.tmp, "REAL")
	if _, err := os.Stat(wrongCase); err != nil {
		t.Skip("the volume is case-sensitive")
	}
	mustf(t, os.Symlink(wrongCase, d.mnt), "link the mount point, in the wrong case")
	d.behind = behind
	first, exited := d.start(t)
	if !nfsMounted(behind) {
		t.Fatalf("%s is not mounted", behind)
	}
	trackedNameIsOrdinary(t, d)
	controlSocketSeesMappedWrites(t, d)
	secondDaemonLeavesTheMountAlone(t, d)
	second, exited := restartResumesMount(t, d, first, exited)
	mustf(t, second.Process.Signal(syscall.SIGTERM), "stop the second daemon")
	mustf(t, <-exited, "the second daemon after SIGTERM")
	if nfsMounted(behind) {
		t.Fatalf("%s is still mounted after the daemon ended", behind)
	}
}

// A tracked name that starts with ._ is an ordinary file on the mount. An extended attribute of another file lands in
// a ._ file that the listing and the dirty set never show.
func trackedNameIsOrdinary(t *testing.T, d *daemon) {
	tracked := filepath.Join(d.mnt, "._tracked")
	if got, err := os.ReadFile(tracked); err != nil || string(got) != "meta" {
		t.Fatalf("read of the tracked name gives %q, %v, want meta", got, err)
	}
	mustf(t, os.WriteFile(tracked, []byte("edited"), 0o644), "write the tracked name")
	if got, err := os.ReadFile(tracked); err != nil || string(got) != "edited" {
		t.Fatalf("after the write the tracked name reads %q, %v, want edited", got, err)
	}
	keep := filepath.Join(d.mnt, "keep")
	mustf(t, unix.Setxattr(keep, "com.example.tag", []byte("v"), 0), "set an extended attribute")
	buf := make([]byte, 8)
	if n, err := unix.Getxattr(keep, "com.example.tag", buf); err != nil || string(buf[:n]) != "v" {
		t.Fatalf("the extended attribute reads %q, %v, want v", buf[:max(n, 0)], err)
	}
	if es, err := os.ReadDir(d.mnt); err != nil || len(es) != 3 {
		t.Fatalf("the listing is %v, %v, want ._tracked, keep and skipped", es, err)
	}
	var dirty struct {
		Entries []struct {
			Path string `json:"path"`
		} `json:"entries"`
	}
	d.ask(t, `{"op":"dirty"}`, &dirty)
	for _, e := range dirty.Entries {
		if e.Path == "._keep" {
			t.Fatal("the dirty set holds the ._ file of an extended attribute")
		}
	}
}

// A page that a process wrote through a shared mapping reaches the daemon before the control socket answers, so a
// snapshot that asks for the changes sees the bytes. A page under a skip root of an earlier request is still pushed
// for the request that skips nothing.
func controlSocketSeesMappedWrites(t *testing.T, d *daemon) {
	for _, name := range []string{"keep", "skipped/inner"} {
		f, err := os.OpenFile(filepath.Join(d.mnt, name), os.O_RDWR, 0)
		mustf(t, err, "open %s", name)
		defer f.Close()
		mustf(t, f.Truncate(payloadBytes), "extend %s", name)
		mapping, err := syscall.Mmap(int(f.Fd()), 0, payloadBytes, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		mustf(t, err, "map %s", name)
		defer func() { _ = syscall.Munmap(mapping) }()
		copy(mapping, payload(2))
	}
	var dirty struct {
		Entries []struct {
			Path string `json:"path"`
		} `json:"entries"`
	}
	d.ask(t, `{"op":"dirty","skip":["skipped"]}`, &dirty)
	if len(dirty.Entries) == 0 {
		t.Fatal("the dirty request with a skip root answered no entry")
	}
	var got struct {
		Changes []struct {
			Path   string `json:"path"`
			NewSHA string `json:"new_sha"`
		}
	}
	d.ask(t, `{"op":"changes"}`, &got)
	want := gitpack.Hash(gitpack.Blob, payload(2)).String()
	seen := map[string]bool{}
	for _, c := range got.Changes {
		seen[c.Path] = c.NewSHA == want
	}
	if !seen["keep"] || !seen["skipped/inner"] {
		t.Fatalf("the changes are %+v, want keep and skipped/inner with blob %s", got.Changes, want)
	}
}

// A second daemon on the state of a running one fails, and the mount of the first stays: only a mount that an Attach
// made is unmounted when the Attach fails.
func secondDaemonLeavesTheMountAlone(t *testing.T, d *daemon) {
	if out, err := d.command(t).CombinedOutput(); err == nil {
		t.Fatalf("a second daemon on the same state ran to the end: %s", out)
	}
	if got, err := os.ReadFile(filepath.Join(d.mnt, "._tracked")); err != nil || string(got) != "edited" {
		t.Fatalf("after the failed second daemon the mount reads %q, %v, want edited", got, err)
	}
}

// restartResumesMount kills the daemon of the mount and starts another on the same state. The mount stays hard: a
// write through a descriptor that the first daemon served waits for the second, and the file holds the write that
// the first daemon had acknowledged and the one that waited.
func restartResumesMount(t *testing.T, d *daemon, first *exec.Cmd, exited <-chan error) (*exec.Cmd, <-chan error) {
	path := filepath.Join(d.mnt, "log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	mustf(t, err, "create %s", path)
	_, err = f.Write([]byte("before"))
	mustf(t, err, "write before the kill")
	mustf(t, first.Process.Kill(), "kill the first daemon")
	<-exited
	wrote := make(chan error, 1)
	go func() { _, err := f.WriteAt([]byte("after"), 6); wrote <- err }()
	second, exited := d.start(t)
	mustf(t, <-wrote, "write through the descriptor of the first daemon")
	mustf(t, f.Close(), "close")
	got, err := os.ReadFile(path)
	mustf(t, err, "read")
	if string(got) != "beforeafter" {
		t.Fatalf("the file holds %q, want beforeafter", got)
	}
	return second, exited
}
