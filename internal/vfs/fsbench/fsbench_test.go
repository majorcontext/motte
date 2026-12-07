package fsbench

import (
	"bytes"
	"io/fs"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

func smallConfig() Config {
	return Config{Files: 30, PayloadBytes: 16, Depth: 2, Fanout: 3, LargeMiB: 2, SyncWrites: 4, SyncReps: 2}
}

// noSync keeps the sync workload but not a sync(2) of the whole machine, whose cost depends on every other process.
type noSync struct{ OS }

func (noSync) Sync() error { return nil }

type dropEntry struct{ noSync }

func (dropEntry) ReadDir(p string) ([]fs.DirEntry, error) {
	e, err := os.ReadDir(p)
	if len(e) > 1 {
		e = e[1:]
	}
	return e, err
}

type dropFirst struct {
	OS
	calls atomic.Int32
}

func (d *dropFirst) ReadDir(p string) ([]fs.DirEntry, error) {
	e, err := os.ReadDir(p)
	if d.calls.Add(1) == 1 && len(e) > 1 {
		e = e[1:]
	}
	return e, err
}

type badLarge struct{ OS }

func (badLarge) WriteSync(p string, chunk []byte, n int) error {
	if err := (OS{}).WriteSync(p, chunk, n); err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteAt([]byte{chunk[5] + 1}, 5)
	return err
}

type movingFS struct {
	OS
	calls atomic.Int32
}

func (m *movingFS) FSType(string) (string, error) {
	if m.calls.Add(1) > 2 {
		return "other", nil
	}
	return "fake", nil
}

type wrongBytes struct{ OS }

func (wrongBytes) ReadFile(p string) ([]byte, error) {
	b, err := os.ReadFile(p)
	if len(b) > 0 {
		b[0]++
	}
	return b, err
}

// A passing run must count every op and leave the target empty.
func TestEveryWorkloadCountsAndCleansUp(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := smallConfig()
	res, err := RunOnce(noSync{}, dir, Names(), cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"create": 30, "stat-first": 30, "stat-warm": 30, "read": 30, "readdir": 1, "rename": 30,
		"unlink": 30, "mkdir": 12, "tree-create": 30, "write-large": 1, "sync": 2}
	got := map[string]int{}
	for _, w := range res {
		for _, s := range w.Ops {
			got[s.Op] = s.Count
		}
	}
	for op, n := range want {
		if got[op] != n {
			t.Errorf("op %s counted %d, want %d", op, got[op], n)
		}
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Errorf("run left %d entries", len(left))
	}
}

// A file system that loses a directory entry must fail every workload that lists a directory.
func TestDroppedEntryFailsTheWorkload(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"create", "readdir", "rename", "mkdir-tree", "sync"} {
		if _, err := RunOnce(dropEntry{}, t.TempDir(), []string{name}, smallConfig(), ""); err == nil {
			t.Errorf("%s passed on a file system that drops an entry", name)
		}
	}
}

// A file system that returns other bytes than were written must fail read.
func TestWrongBytesFailRead(t *testing.T) {
	t.Parallel()
	if _, err := RunOnce(wrongBytes{}, t.TempDir(), []string{"read"}, smallConfig(), ""); err == nil {
		t.Error("read passed on a file system that returns wrong bytes")
	}
}

// Compare must print other over base, taken from the median run.
func TestCompareRatio(t *testing.T) {
	t.Parallel()
	mk := func(totals ...int64) Report {
		var r Report
		for _, n := range totals {
			r.Runs = append(r.Runs, Run{Workloads: []WorkloadResult{{Workload: "w", Ops: []OpStat{{Op: "o", TotalNS: n, MeanNS: n}}}}})
		}
		return r
	}
	var out bytes.Buffer
	if err := Compare(&out, mk(100, 900, 110), mk(330, 1, 400)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "3.00") {
		t.Errorf("want ratio 3.00 (330/110), got:\n%s", out.String())
	}
}

// A target that holds a file must be refused unless a subdirectory is used.
func TestPrepareDirRefusesNonEmpty(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	os.WriteFile(dir+"/x", nil, 0o644)
	if _, _, err := PrepareDir(dir, false); err == nil {
		t.Error("non-empty dir accepted")
	}
	root, cleanup, err := PrepareDir(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); err == nil {
		t.Error("subdirectory not removed")
	}
}

// The timed readdir result, not a second listing, must be verified.
func TestDroppedEntryOnTimedReaddirFails(t *testing.T) {
	t.Parallel()
	if _, err := RunOnce(&dropFirst{}, t.TempDir(), []string{"readdir"}, smallConfig(), ""); err == nil {
		t.Error("readdir passed when the timed listing dropped an entry")
	}
}

// A large file whose content differs from the written data must fail write-large.
func TestCorruptedLargeWriteFails(t *testing.T) {
	t.Parallel()
	if _, err := RunOnce(badLarge{}, t.TempDir(), []string{"write-large"}, smallConfig(), ""); err == nil {
		t.Error("write-large passed on corrupted content")
	}
}

// A workload directory that exists must fail the run and keep its files.
func TestExistingWorkloadDirIsKept(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	os.MkdirAll(dir+"/create", 0o755)
	os.WriteFile(dir+"/create/keep", nil, 0o644)
	if _, err := RunOnce(OS{}, dir, []string{"create"}, smallConfig(), ""); err == nil {
		t.Error("run accepted an existing workload directory")
	}
	if _, err := os.Stat(dir + "/create/keep"); err != nil {
		t.Errorf("pre-existing file was removed: %v", err)
	}
}

// A file system type that changes during the run, or differs from -fstype, must fail the run.
func TestFSTypeMismatchFails(t *testing.T) {
	t.Parallel()
	o := Options{Workloads: []string{"create"}, Runs: 1, Config: smallConfig()}
	if _, err := Measure(&movingFS{}, t.TempDir(), o); err == nil {
		t.Error("run passed although the file system type changed")
	}
	o.FSType = "pinned"
	if _, err := Measure(&movingFS{}, t.TempDir(), o); err == nil {
		t.Error("run passed on a file system other than -fstype")
	}
}

// Sizes below 1 must be refused before any file is touched.
func TestInvalidConfigRefused(t *testing.T) {
	t.Parallel()
	for _, mut := range []func(*Config){
		func(c *Config) { c.Files = 0 }, func(c *Config) { c.PayloadBytes = -1 }, func(c *Config) { c.SyncWrites = 0 },
	} {
		c := smallConfig()
		mut(&c)
		if _, err := Measure(OS{}, t.TempDir(), Options{Workloads: []string{"sync"}, Runs: 1, Config: c}); err == nil {
			t.Errorf("config %+v accepted", c)
		}
	}
	if _, err := Measure(OS{}, t.TempDir(), Options{Runs: 0, Config: smallConfig()}); err == nil {
		t.Error("-runs=0 accepted")
	}
}

type unrenamedFirst struct {
	OS
	calls atomic.Int32
}

type bareEntry struct {
	fs.DirEntry
	name string
}

func (b bareEntry) Name() string { return b.name }

func (u *unrenamedFirst) ReadDir(p string) ([]fs.DirEntry, error) {
	e, err := os.ReadDir(p)
	if u.calls.Add(1) > 1 {
		return e, err
	}
	for i := range e {
		e[i] = bareEntry{e[i], strings.TrimSuffix(e[i].Name(), ".r")}
	}
	return e, err
}

// The rename check must judge the one listing that it counts, so names that lack the suffix fail it.
func TestRenameChecksTheListingItCounts(t *testing.T) {
	t.Parallel()
	if _, err := RunOnce(&unrenamedFirst{}, t.TempDir(), []string{"rename"}, smallConfig(), ""); err == nil {
		t.Error("rename passed on a listing of unrenamed names")
	}
}
