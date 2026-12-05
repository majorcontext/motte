//go:build linux

package transportbench_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/vfs/fsbench"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fusemerged"
	"github.com/majorcontext/motte/internal/vfs/transport/fuseoverlay"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

const (
	benchDirs  = 200
	benchFiles = 100
)

func benchPath(d, f int) string { return fmt.Sprintf("d%03d/f%04d", d, f) }

func benchLeaves() map[string]string {
	leaves := make(map[string]string, benchDirs*benchFiles)
	for d := range benchDirs {
		for f := range benchFiles {
			leaves[benchPath(d, f)] = fmt.Sprintf("content of %d %d\n", d, f)
		}
	}
	return leaves
}

func timeOp(n int, do func(i int) error) (time.Duration, error) {
	start := time.Now()
	for i := range n {
		if err := do(i); err != nil {
			return 0, err
		}
	}
	return time.Since(start) / time.Duration(n), nil
}

func baseOps(root string) (map[string]time.Duration, error) {
	out := map[string]time.Duration{}
	n := benchDirs * benchFiles
	path := func(i int) string { return filepath.Join(root, benchPath(i/benchFiles, i%benchFiles)) }
	steps := []struct {
		name string
		n    int
		do   func(i int) error
	}{
		{"base-stat-first", n, func(i int) error { _, err := os.Lstat(path(i)); return err }},
		{"base-stat-warm", n, func(i int) error { _, err := os.Lstat(path(i)); return err }},
		{"base-read-first", n, func(i int) error { _, err := os.ReadFile(path(i)); return err }},
		{"base-read-warm", n, func(i int) error { _, err := os.ReadFile(path(i)); return err }},
		{"base-readdir-100", benchDirs, func(i int) error { _, err := os.ReadDir(filepath.Join(root, fmt.Sprintf("d%03d", i))); return err }},
		{"base-readdir-root", 20, func(int) error { _, err := os.ReadDir(root); return err }},
		{"base-write-first", 2000, func(i int) error {
			return os.WriteFile(path(i), []byte("rewritten\n"), 0o644)
		}},
		{"base-rename", 2000, func(i int) error {
			return os.Rename(path(i), path(i)+".moved")
		}},
	}
	for _, s := range steps {
		d, err := timeOp(s.n, s.do)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.name, err)
		}
		out[s.name] = d
	}
	return out, nil
}

func installBurst(root string) (time.Duration, error) {
	const dirs, files = 400, 10
	body := make([]byte, 2048)
	start := time.Now()
	for d := range dirs {
		dir := filepath.Join(root, "node_modules", fmt.Sprintf("pkg%04d", d), "lib")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return 0, err
		}
		for f := range files {
			p := filepath.Join(dir, fmt.Sprintf("m%02d.js", f))
			if err := os.WriteFile(p, body, 0o644); err != nil {
				return 0, err
			}
			if err := os.Chmod(p, 0o755); err != nil {
				return 0, err
			}
		}
	}
	return time.Since(start), nil
}

var baseNames = []string{"base-stat-first", "base-stat-warm", "base-read-first", "base-read-warm", "base-readdir-100", "base-readdir-root", "base-write-first", "base-rename"}

func TestFsbenchTransports(t *testing.T) {
	if os.Getenv("MOTTE_FSBENCH") == "" {
		t.Skip("set MOTTE_FSBENCH=1 to measure; the test needs root and /dev/fuse")
	}
	leaves := benchLeaves()
	type target struct {
		label string
		dir   string
		stop  func()
	}
	var targets []target
	atts := map[string]transport.Attachment{}
	disk := t.TempDir()
	for p, body := range leaves {
		full := filepath.Join(disk, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	targets = append(targets, target{"disk", disk, func() {}})
	for _, tr := range []struct {
		label string
		t     transport.Transport
	}{{"fuseoverlay", fuseoverlay.New()}, {"fusemerged", fusemerged.Transport{DirectMount: true}}, {"fusemerged-noxattr", fusemerged.Transport{DirectMount: true, NoXattrs: true}}} {
		att, err := tr.t.Attach(t.Context(), transporttest.NewWorkspace(t, leaves))
		if err != nil {
			t.Fatalf("%s: %v", tr.label, err)
		}
		atts[tr.label] = att
		targets = append(targets, target{tr.label, att.Path(), func() {
			if err := att.Detach(t.Context()); err != nil {
				t.Errorf("%s detach: %v", tr.label, err)
			}
		}})
	}
	opts := fsbench.Options{Workloads: fsbench.Names(), Runs: 3, Warmup: 1, Config: fsbench.DefaultConfig()}
	reports := map[string]fsbench.Report{}
	bases := map[string]map[string]time.Duration{}
	bursts := map[string]time.Duration{}
	requests := func(label, phase string) {
		if r, ok := atts[label].(interface{ Requests() map[string]uint64 }); ok {
			fmt.Printf("requests after %s on %s: %v\n", phase, label, r.Requests())
		}
	}
	for _, c := range targets {
		sub := filepath.Join(c.dir, "bench")
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		o := opts
		o.Label = c.label
		rep, err := fsbench.Measure(fsbench.OS{}, sub, o)
		if err != nil {
			t.Fatalf("%s: %v", c.label, err)
		}
		reports[c.label] = rep
		requests(c.label, "fsbench workloads")
		if bases[c.label], err = baseOps(c.dir); err != nil {
			t.Fatalf("%s: %v", c.label, err)
		}
		requests(c.label, "base operations")
		if bursts[c.label], err = installBurst(c.dir); err != nil {
			t.Fatalf("%s: %v", c.label, err)
		}
		requests(c.label, "install burst")
	}
	for _, other := range []string{"disk", "fusemerged", "fusemerged-noxattr"} {
		fmt.Printf("\n=== fuseoverlay (base) against %s ===\n", other)
		if err := fsbench.Compare(os.Stdout, reports["fuseoverlay"], reports[other]); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Printf("\n%-18s %12s %12s %12s %8s %12s %8s\n", "operation", "disk", "fuseoverlay", "fusemerged", "ratio", "noxattr", "ratio")
	for _, name := range baseNames {
		d, o, m, x := bases["disk"][name], bases["fuseoverlay"][name], bases["fusemerged"][name], bases["fusemerged-noxattr"][name]
		fmt.Printf("%-18s %12v %12v %12v %8.2f %12v %8.2f\n", name, d, o, m, float64(m)/float64(o), x, float64(x)/float64(o))
	}
	fmt.Printf("%-18s %12v %12v %12v %8.2f %12v %8.2f\n", "install-burst-4000", bursts["disk"], bursts["fuseoverlay"], bursts["fusemerged"], float64(bursts["fusemerged"])/float64(bursts["fuseoverlay"]), bursts["fusemerged-noxattr"], float64(bursts["fusemerged-noxattr"])/float64(bursts["fuseoverlay"]))
	for _, c := range targets {
		c.stop()
	}
}
