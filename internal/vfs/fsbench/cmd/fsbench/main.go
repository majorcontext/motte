// Command fsbench measures file system workloads on a directory. "run" times the workloads and "compare"
// prints the ratio of two JSON reports.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/majorcontext/motte/internal/vfs/fsbench"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: fsbench run -dir D [flags] | fsbench compare BASE.json OTHER.json")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = run(os.Args[2:], fsbench.PrepareDir)
	case "compare":
		err = compare(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fsbench:", err)
		os.Exit(1)
	}
}

type prepareFunc func(dir string, subdir bool) (string, func() error, error)

func run(args []string, prepare prepareFunc) error {
	rep, jsonPath, err := measure(args, prepare)
	if err != nil {
		return err
	}
	if err := rep.WriteTable(os.Stdout); err != nil {
		return err
	}
	if jsonPath == "" {
		return nil
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(jsonPath, b, 0o644)
}

func measure(args []string, prepare prepareFunc) (rep fsbench.Report, jsonPath string, err error) {
	cfg := fsbench.DefaultConfig()
	fl := flag.NewFlagSet("run", flag.ContinueOnError)
	dir := fl.String("dir", "", "target directory")
	names := fl.String("workloads", strings.Join(fsbench.Names(), ","), "comma-separated workloads")
	runs := fl.Int("runs", 3, "measured runs")
	warmup := fl.Int("warmup", 0, "warm-up runs that are not kept")
	fstype := fl.String("fstype", "", "refuse to run unless the file system of -dir has this type")
	label := fl.String("label", "", "label of the report")
	jsonPathFlag := fl.String("json", "", "write the report to this file")
	subdir := fl.Bool("subdir", true, "run in a fresh subdirectory of -dir; false requires an empty -dir")
	fl.IntVar(&cfg.Files, "n", cfg.Files, "files per workload")
	fl.IntVar(&cfg.PayloadBytes, "payload", cfg.PayloadBytes, "bytes per small file")
	fl.IntVar(&cfg.Depth, "depth", cfg.Depth, "depth of mkdir-tree")
	fl.IntVar(&cfg.Fanout, "fanout", cfg.Fanout, "directories per level of mkdir-tree")
	fl.IntVar(&cfg.LargeMiB, "large-mib", cfg.LargeMiB, "size of write-large in MiB")
	fl.IntVar(&cfg.SyncWrites, "sync-writes", cfg.SyncWrites, "dirty files before each sync")
	fl.IntVar(&cfg.SyncReps, "sync-reps", cfg.SyncReps, "sync samples")
	if err := fl.Parse(args); err != nil {
		return rep, "", err
	}
	if err := cfg.Validate(); err != nil {
		return rep, "", err
	}
	if *dir == "" {
		return rep, "", fmt.Errorf("-dir is required")
	}
	root, cleanup, err := prepare(*dir, *subdir)
	if err != nil {
		return rep, "", err
	}
	defer func() {
		if cerr := cleanup(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	rep, err = fsbench.Measure(fsbench.OS{}, root, fsbench.Options{
		Workloads: strings.Split(*names, ","), Runs: *runs, Warmup: *warmup, Label: *label, FSType: *fstype, Config: cfg,
	})
	return rep, *jsonPathFlag, err
}

func compare(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: fsbench compare BASE.json OTHER.json")
	}
	base, err := fsbench.ReadReport(args[0])
	if err != nil {
		return err
	}
	other, err := fsbench.ReadReport(args[1])
	if err != nil {
		return err
	}
	return fsbench.Compare(os.Stdout, base, other)
}
