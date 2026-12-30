package volumetree

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"
	"golang.org/x/sys/unix"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

func TestRemoveWithFewDescriptors(t *testing.T) {
	t.Parallel()
	if os.Getenv("VOLUME_TREE_CHILD") == "" {
		cmd := testcount.Command(t, os.Args[0], "-test.run=^TestRemoveWithFewDescriptors$")
		cmd.Env = append(os.Environ(), "VOLUME_TREE_CHILD=1", "TMPDIR=/dev/shm")
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) //lint:allow wallclock The child can block in the kernel.
		defer cancel()
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
		err := cmd.Wait()
		stop()
		if err != nil {
			t.Fatalf("%v: %s", err, output.String())
		}
		return
	}
	dir := t.TempDir()
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
	lim.Cur = 32
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(dir, unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20000 {
		if err := unix.Mkdirat(fd, "d", 0700); err != nil {
			t.Fatalf("level %d: %v", i, err)
		}
		next, err := unix.Openat(fd, "d", unix.O_DIRECTORY, 0)
		if err != nil {
			t.Fatal(err)
		}
		unix.Close(fd)
		fd = next
	}
	unix.Close(fd)
	err = Remove(t.Context(), dir)
	if err != nil {
		t.Fatalf("remove: %.200s", err.Error())
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("after removal: %v", err)
	}
}

func TestRemoveResumesAndLeavesLinkTargets(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "vol")
	target := filepath.Join(base, "keep")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(i)), nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Remove(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: %v", err)
	}
	if err := Remove(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); err != nil {
		t.Fatal(err)
	}
}

func TestRemovalReportsAnUnreadableDirectoryAndRetries(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	child := filepath.Join(dir, "child")
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child, "file"), nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(child, 0); err != nil {
		t.Fatal(err)
	}
	err := Remove(t.Context(), dir)
	if os.Geteuid() == 0 && err == nil {
		return
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("remove: %v", err)
	}
	if err := os.Chmod(child, 0700); err != nil {
		t.Fatal(err)
	}
	if err := Remove(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveStopsWhenAFullPassFindsNothing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "vol", "left"), 0700); err != nil {
		t.Fatal(err)
	}
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	reads := 0
	err = remove(t.Context(), int(parent.Fd()), "vol", func(*os.File, int) ([]string, error) {
		reads++
		if reads > 1 {
			return nil, io.ErrNoProgress
		}
		return nil, io.EOF
	})
	if !errors.Is(err, unix.ENOTEMPTY) || reads != 1 {
		t.Errorf("%d passes, %v; want one and ENOTEMPTY", reads, err)
	}
}
