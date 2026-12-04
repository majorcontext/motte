package fsbench

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"text/tabwriter"
	"time"
)

type Host struct {
	OS        string `json:"os"`
	OSVersion string `json:"os_version"`
	Arch      string `json:"arch"`
	GoVersion string `json:"go_version"`
	FSType    string `json:"fs_type"`
}

type Run struct {
	FSType    string           `json:"fs_type"`
	Workloads []WorkloadResult `json:"workloads"`
}

type Report struct {
	Label   string    `json:"label"`
	Started time.Time `json:"started"`
	Host    Host      `json:"host"`
	Config  Config    `json:"config"`
	Runs    []Run     `json:"runs"`
}

type Options struct {
	Workloads []string
	Runs      int
	Warmup    int
	Label     string
	FSType    string
	Config    Config
}

// Measure runs the workloads Warmup times without keeping the result, then Runs times. The file system
// type of dir must stay the one at the start, or FSType when set.
func Measure(fsys FS, dir string, o Options) (Report, error) {
	if err := o.Config.Validate(); err != nil {
		return Report{}, err
	}
	if o.Runs < 1 || o.Warmup < 0 {
		return Report{}, fmt.Errorf("-runs must be at least 1 and -warmup at least 0, got %d and %d", o.Runs, o.Warmup)
	}
	start, err := fsys.FSType(dir)
	if err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return Report{}, err
	}
	want := o.FSType
	if want != "" && start != want {
		return Report{}, fmt.Errorf("file system of %s is %q, want %q", dir, start, want)
	}
	if want == "" {
		want = start
	}
	rep := Report{
		Label: o.Label, Started: time.Now().UTC(), Config: o.Config,
		Host: Host{runtime.GOOS, osVersion(), runtime.GOARCH, runtime.Version(), start},
	}
	for range o.Warmup {
		if _, err := RunOnce(fsys, dir, o.Workloads, o.Config, want); err != nil {
			return rep, err
		}
	}
	for range o.Runs {
		res, err := RunOnce(fsys, dir, o.Workloads, o.Config, want)
		if err != nil {
			return rep, err
		}
		if err := checkFS(fsys, dir, want); err != nil {
			return rep, err
		}
		rep.Runs = append(rep.Runs, Run{FSType: start, Workloads: res})
	}
	return rep, nil
}

// PrepareDir returns the directory to run in and a function that removes what the run created. With
// subdir it makes a fresh subdirectory of dir; without, dir must be empty.
func PrepareDir(dir string, subdir bool) (string, func() error, error) {
	if subdir {
		sub, err := os.MkdirTemp(dir, "fsbench-")
		if err != nil {
			return "", nil, err
		}
		return sub, func() error { return os.RemoveAll(sub) }, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", nil, err
	}
	if len(entries) > 0 {
		return "", nil, fmt.Errorf("%s is not empty; use -subdir to run in a subdirectory of it", dir)
	}
	return dir, func() error { return nil }, nil
}

func ReadReport(path string) (Report, error) {
	var r Report
	b, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(b, &r)
}

type opKey struct{ workload, op string }

// medians returns, per workload and op in first-run order, the run with the median total.
func (r Report) medians() ([]opKey, map[opKey]OpStat) {
	var order []opKey
	all := map[opKey][]OpStat{}
	for _, run := range r.Runs {
		for _, w := range run.Workloads {
			for _, s := range w.Ops {
				k := opKey{w.Workload, s.Op}
				if _, ok := all[k]; !ok {
					order = append(order, k)
				}
				all[k] = append(all[k], s)
			}
		}
	}
	med := make(map[opKey]OpStat, len(all))
	for k, v := range all {
		med[k] = median(v)
	}
	return order, med
}

func dur(ns int64) string {
	d := time.Duration(ns)
	switch {
	case d >= time.Millisecond:
		return d.Round(10 * time.Microsecond).String()
	case d >= 10*time.Microsecond:
		return d.Round(time.Microsecond).String()
	}
	return d.String()
}

func note(s OpStat) string {
	switch {
	case s.Entries > 0:
		return fmt.Sprintf("entries=%d", s.Entries)
	case s.MBPerSec > 0:
		return fmt.Sprintf("%.1f MB/s", s.MBPerSec)
	case len(s.SamplesNS) > 0:
		return fmt.Sprintf("%d samples", len(s.SamplesNS))
	}
	return ""
}

func (r Report) WriteTable(w io.Writer) error {
	fmt.Fprintf(w, "label=%s os=%s %s %s fs=%s runs=%d files=%d\n", r.Label, r.Host.OS, r.Host.OSVersion,
		r.Host.Arch, r.Host.FSType, len(r.Runs), r.Config.Files)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "workload\top\tcount\ttotal\tmean\tp50\tp95\tp99\tmax\tops/s\tnote")
	order, med := r.medians()
	for _, k := range order {
		s := med[k]
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%.0f\t%s\n", k.workload, k.op, s.Count,
			dur(s.TotalNS), dur(s.MeanNS), dur(s.P50NS), dur(s.P95NS), dur(s.P99NS), dur(s.MaxNS), s.OpsPerSec, note(s))
	}
	return tw.Flush()
}

func Compare(w io.Writer, base, other Report) error {
	fmt.Fprintf(w, "base=%s (%s)  other=%s (%s)\n", base.Label, base.Host.FSType, other.Label, other.Host.FSType)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "workload\top\tbase mean\tother mean\tratio")
	order, bm := base.medians()
	_, om := other.medians()
	for _, k := range order {
		o, ok := om[k]
		if !ok {
			fmt.Fprintf(tw, "%s\t%s\t%s\t-\t-\n", k.workload, k.op, dur(bm[k].MeanNS))
			continue
		}
		ratio := "-"
		if bm[k].MeanNS > 0 {
			ratio = fmt.Sprintf("%.2f", float64(o.MeanNS)/float64(bm[k].MeanNS))
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", k.workload, k.op, dur(bm[k].MeanNS), dur(o.MeanNS), ratio)
	}
	return tw.Flush()
}
