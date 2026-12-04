// Package fsbench times file system workloads on any directory, so that a plain directory, a mount and a
// workspace give comparable numbers. Each workload checks its own result and fails on a mismatch.
package fsbench

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"time"
)

type Config struct {
	Files        int `json:"files"`
	PayloadBytes int `json:"payload_bytes"`
	Depth        int `json:"depth"`
	Fanout       int `json:"fanout"`
	LargeMiB     int `json:"large_mib"`
	SyncWrites   int `json:"sync_writes"`
	SyncReps     int `json:"sync_reps"`
}

func DefaultConfig() Config {
	return Config{Files: 10000, PayloadBytes: 100, Depth: 4, Fanout: 5, LargeMiB: 64, SyncWrites: 100, SyncReps: 5}
}

func (c Config) Validate() error {
	for _, f := range []struct {
		name string
		v    int
	}{{"n", c.Files}, {"payload", c.PayloadBytes}, {"depth", c.Depth}, {"fanout", c.Fanout},
		{"large-mib", c.LargeMiB}, {"sync-writes", c.SyncWrites}, {"sync-reps", c.SyncReps}} {
		if f.v < 1 {
			return fmt.Errorf("-%s must be at least 1, got %d", f.name, f.v)
		}
	}
	return nil
}

type WorkloadResult struct {
	Workload string   `json:"workload"`
	Ops      []OpStat `json:"ops"`
}

type env struct {
	fs       FS
	dir      string
	cfg      Config
	payloads [][]byte
	files    []string
}

type workload struct {
	name string
	run  func(*env) ([]OpStat, error)
}

var workloads = []workload{
	{"create", runCreate},
	{"stat-first", func(e *env) ([]OpStat, error) { return runStat(e, "stat-first", false) }},
	{"stat-warm", func(e *env) ([]OpStat, error) { return runStat(e, "stat-warm", true) }},
	{"read", runRead},
	{"readdir", runReaddir},
	{"rename", runRename},
	{"unlink", runUnlink},
	{"mkdir-tree", runMkdirTree},
	{"write-large", runWriteLarge},
	{"sync", runSync},
}

func Names() []string {
	names := make([]string, len(workloads))
	for i, w := range workloads {
		names[i] = w.name
	}
	return names
}

// RunOnce runs each named workload in a new subdirectory of dir and removes it afterwards. A non-empty
// wantFS makes the run fail when the file system type of dir differs before or after a workload.
func RunOnce(fsys FS, dir string, names []string, cfg Config, wantFS string) ([]WorkloadResult, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var out []WorkloadResult
	for _, name := range names {
		i := slices.IndexFunc(workloads, func(w workload) bool { return w.name == name })
		if i < 0 {
			return out, fmt.Errorf("unknown workload %q", name)
		}
		res, err := runWorkload(fsys, dir, workloads[i], cfg, wantFS)
		if err != nil {
			return out, fmt.Errorf("workload %s: %w", name, err)
		}
		out = append(out, res)
	}
	return out, nil
}

func checkFS(fsys FS, dir, want string) error {
	if want == "" {
		return nil
	}
	got, err := fsys.FSType(dir)
	if err != nil {
		return fmt.Errorf("statfs %s: %w", dir, err)
	}
	if got != want {
		return fmt.Errorf("file system of %s is %q, want %q", dir, got, want)
	}
	return nil
}

func runWorkload(fsys FS, dir string, w workload, cfg Config, wantFS string) (res WorkloadResult, err error) {
	if err := checkFS(fsys, dir, wantFS); err != nil {
		return res, err
	}
	sub := filepath.Join(dir, w.name)
	if err := fsys.Mkdir(sub); err != nil {
		return res, err
	}
	defer func() {
		if cerr := fsys.RemoveAll(sub); cerr != nil {
			err = errors.Join(err, fmt.Errorf("remove %s: %w", sub, cerr))
		}
	}()
	e := &env{fs: fsys, dir: sub, cfg: cfg}
	for i := range cfg.Files {
		p := make([]byte, cfg.PayloadBytes)
		for j := range p {
			p[j] = byte(i + j)
		}
		e.payloads = append(e.payloads, p)
		e.files = append(e.files, filepath.Join(sub, fmt.Sprintf("f%06d", i)))
	}
	ops, err := w.run(e)
	if err == nil {
		err = checkFS(fsys, dir, wantFS)
	}
	return WorkloadResult{Workload: w.name, Ops: ops}, err
}

// timeEach times do for every file index. check, when set, runs after each call and is not timed.
func (e *env) timeEach(op string, do func(i int) error, check func(i int) error) (OpStat, error) {
	samples := make([]time.Duration, 0, e.cfg.Files)
	for i := range e.cfg.Files {
		start := time.Now()
		err := do(i)
		samples = append(samples, time.Since(start))
		if err != nil {
			return OpStat{}, fmt.Errorf("%s %d: %w", op, i, err)
		}
		if check != nil {
			if err := check(i); err != nil {
				return OpStat{}, fmt.Errorf("%s %d: %w", op, i, err)
			}
		}
	}
	return summarize(op, samples), nil
}

func (e *env) populate() error {
	for i, p := range e.files {
		if err := e.fs.Create(p, e.payloads[i]); err != nil {
			return fmt.Errorf("populate %d: %w", i, err)
		}
	}
	return nil
}

func checkEntries(dir string, entries []fs.DirEntry, want int) error {
	seen := make(map[string]bool, len(entries))
	for _, en := range entries {
		seen[en.Name()] = true
	}
	if len(entries) != want || len(seen) != want {
		return fmt.Errorf("%s lists %d entries (%d distinct), want %d", dir, len(entries), len(seen), want)
	}
	return nil
}

func (e *env) expectEntries(dir string, want int) error {
	entries, err := e.fs.ReadDir(dir)
	if err != nil {
		return err
	}
	return checkEntries(dir, entries, want)
}
