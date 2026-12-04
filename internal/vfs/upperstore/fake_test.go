package upperstore_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

var _ upperstore.Disk = (*upperstore.FakeDisk)(nil)

func write(t *testing.T, d upperstore.Disk, path, s string, sync bool) {
	t.Helper()
	f, err := d.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte(s), 0); err != nil {
		t.Fatal(err)
	}
	if sync {
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()
}

func must(t *testing.T, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

func slurp(t *testing.T, d upperstore.Disk, path string) string {
	t.Helper()
	f, err := d.Open(path)
	if err != nil {
		return "<missing>"
	}
	defer f.Close()
	n, _ := f.Size()
	b := make([]byte, n)
	f.ReadAt(b, 0)
	return string(b)
}

func TestFakeDiskCrashDropsWhatNoFlushMadeDurable(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name         string
		mode         upperstore.CrashMode
		a, b, synced string
	}{
		{"drop", upperstore.DropUnflushed, "AAAA", "<missing>", "<missing>"},
		{"keep", upperstore.KeepAll, "AAzz", "BBBB", "CCCC"},
	} {
		d := upperstore.NewFakeDisk()
		must(t, d.MkdirAll("/s"), d.SyncDir("/"))
		write(t, d, "/s/a", "AAAA", true)
		must(t, d.SyncDir("/s"))
		f, _ := d.Open("/s/a")
		_, err := f.WriteAt([]byte("zz"), 2)
		must(t, err)
		write(t, d, "/s/b", "BBBB", false)
		write(t, d, "/s/c", "CCCC", true)
		d.Crash(c.mode, 1)
		d.Restart()
		if got := [3]string{slurp(t, d, "/s/a"), slurp(t, d, "/s/b"), slurp(t, d, "/s/c")}; got != [3]string{c.a, c.b, c.synced} {
			t.Errorf("%s: got %q, want %q", c.name, got, [3]string{c.a, c.b, c.synced})
		}
	}
}

func TestFakeDiskRandomCrashKeepsASeededSubset(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for seed := int64(1); seed <= 40; seed++ {
		d := upperstore.NewFakeDisk()
		must(t, d.MkdirAll("/s"), d.SyncDir("/"))
		write(t, d, "/s/a", "AAAA", true)
		must(t, d.SyncDir("/s"))
		f, _ := d.Open("/s/a")
		_, err := f.WriteAt([]byte("zz"), 2)
		must(t, err)
		d.Crash(upperstore.RandomSubset, seed)
		d.Restart()
		got := slurp(t, d, "/s/a")
		if len(got) != 4 || got[:2] != "AA" || got[2] != 'A' && got[2] != 'z' || got[3] != 'A' && got[3] != 'z' {
			t.Fatalf("seed %d: got %q", seed, got)
		}
		seen[got] = true
	}
	if len(seen) < 3 {
		t.Errorf("the subset never varies: %v", seen)
	}
}

func TestFakeDiskStopsAtTheArmedPoint(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	d.CrashAt(2, upperstore.DropUnflushed, 1)
	if err := d.Point("one"); err != nil {
		t.Fatal(err)
	}
	if err := d.Point("two"); !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("second point: %v", err)
	}
	if _, err := d.Create("/x"); !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("call after the crash: %v", err)
	}
	if got := d.Hits(); len(got) != 2 || got[1] != "two" {
		t.Fatalf("hits %v", got)
	}
}

func TestDisksRefuseASecondLockAndReadBackSyncedBytes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, d := range []upperstore.Disk{upperstore.OSDisk{}, upperstore.NewFakeDisk()} {
		root := dir
		if _, ok := d.(*upperstore.FakeDisk); ok {
			root = "/s"
		}
		must(t, d.MkdirAll(root))
		l, err := d.Lock(root + "/lock")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Lock(root + "/lock"); err == nil {
			t.Errorf("%T: a second lock succeeded", d)
		}
		l.Close()
		g, err := d.Create(root + "/closed")
		must(t, err, g.Close())
		if _, err := g.WriteAt([]byte("x"), 0); err == nil || g.Sync() == nil {
			t.Errorf("%T: a closed file accepted a call", d)
		}
		write(t, d, root+"/a", "AB", true)
		if err := d.SyncDir(root); err != nil || slurp(t, d, root+"/a") != "AB" {
			t.Errorf("%T: %v %q", d, err, slurp(t, d, root+"/a"))
		}
	}
}

func TestFakeDiskKeepsARemovedDirectoryUntilTheRemovalIsDurable(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	must(t, d.MkdirAll("/s"), d.SyncDir("/"))
	write(t, d, "/s/a", "AAAA", true)
	must(t, d.SyncDir("/s"), d.Remove("/s/a"), d.Remove("/s"))
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := slurp(t, d, "/s/a"); got != "AAAA" {
		t.Fatalf("the directory came back with %q", got)
	}
}

func TestFakeDiskRandomCrashIsReproducibleFromTheSeed(t *testing.T) {
	t.Parallel()
	state := func() string {
		d := upperstore.NewFakeDisk()
		must(t, d.MkdirAll("/s"), d.SyncDir("/"), d.SyncDir("/s"))
		for i := range 40 {
			write(t, d, fmt.Sprintf("/s/f%d", i), "x", false)
		}
		d.Crash(upperstore.RandomSubset, 9)
		d.Restart()
		es, _ := d.ReadDir("/s")
		return fmt.Sprint(es)
	}
	if a, b := state(), state(); a != b {
		t.Fatalf("one seed gave two outcomes:\n%s\n%s", a, b)
	}
}

func TestFakeDiskFineTearStopsInsideARecordHeader(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	d.SetFineTear(true)
	must(t, d.MkdirAll("/s"), d.SyncDir("/"))
	f, err := d.Create("/s/a")
	must(t, err, d.SyncDir("/s"))
	d.CrashAt(1, upperstore.KeepAll, 0)
	if _, err := f.WriteAt(bytes.Repeat([]byte("A"), 600), 0); !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("write: %v", err)
	}
	d.Restart()
	if got := slurp(t, d, "/s/a"); got != "A" {
		t.Fatalf("a torn write kept %d bytes", len(got))
	}
}

func TestFakeDiskRecreatingARemovedDirectoryKeepsTheSavedOne(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	must(t, d.MkdirAll("/s"), d.SyncDir("/"))
	write(t, d, "/s/a", "AAAA", true)
	must(t, d.SyncDir("/s"), d.Remove("/s/a"), d.Remove("/s"), d.Mkdir("/s"))
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := slurp(t, d, "/s/a"); got != "AAAA" {
		t.Fatalf("the saved directory came back with %q", got)
	}
}
