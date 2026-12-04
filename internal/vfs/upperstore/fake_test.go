package upperstore_test

import (
	"errors"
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
	f.WriteAt([]byte(s), 0)
	if sync {
		f.Sync()
	}
	f.Close()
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
		d.MkdirAll("/s")
		d.SyncDir("/")
		write(t, d, "/s/a", "AAAA", true)
		d.SyncDir("/s")
		f, _ := d.Open("/s/a")
		f.WriteAt([]byte("zz"), 2)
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
		d.MkdirAll("/s")
		d.SyncDir("/")
		write(t, d, "/s/a", "AAAA", true)
		d.SyncDir("/s")
		f, _ := d.Open("/s/a")
		f.WriteAt([]byte("zz"), 2)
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
		d.MkdirAll(root)
		l, err := d.Lock(root + "/lock")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Lock(root + "/lock"); err == nil {
			t.Errorf("%T: a second lock succeeded", d)
		}
		l.Close()
		write(t, d, root+"/a", "AB", true)
		if err := d.SyncDir(root); err != nil || slurp(t, d, root+"/a") != "AB" {
			t.Errorf("%T: %v %q", d, err, slurp(t, d, root+"/a"))
		}
	}
}
