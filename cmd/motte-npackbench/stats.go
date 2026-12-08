package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"time"
)

type Sample struct {
	Lat    time.Duration
	GETs   int64
	Bytes  int64
	Useful int64
	Depth  int
}

type Dist struct {
	P50, P95, P99 float64
	P99Lo, P99Hi  float64
	Mean          float64
}

type Cell struct {
	Dataset  string  `json:"dataset"`
	Impl     string  `json:"impl"`
	Op       string  `json:"op"`
	Layers   int     `json:"layers"`
	CurL     int     `json:"current_layers"`
	State    string  `json:"state"`
	N        int     `json:"n"`
	Errors   int     `json:"errors"`
	LatMS    Dist    `json:"latency_ms"`
	GETs     Dist    `json:"gets"`
	Depth    Dist    `json:"serial_depth"`
	KiB      Dist    `json:"fetched_kib"`
	Excess   Dist    `json:"excess_kib"`
	CacheMB  float64 `json:"cache_mib"`
	Seed     uint64  `json:"seed"`
	Note     string  `json:"note,omitempty"`
	CPUms    Dist    `json:"cpu_ms"`
	AllocMiB Dist    `json:"alloc_mib"`
	Value    Dist    `json:"value"`
}

func dist(xs []float64, seed uint64) Dist {
	if len(xs) == 0 {
		return Dist{}
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	q := func(v []float64, p float64) float64 { return v[min(len(v)-1, int(p*float64(len(v))))] }
	d := Dist{P50: q(s, .50), P95: q(s, .95), P99: q(s, .99)}
	for _, x := range s {
		d.Mean += x / float64(len(s))
	}
	r := rand.New(rand.NewPCG(seed, 99))
	var p99s []float64
	b := make([]float64, len(s))
	for range 200 {
		for i := range b {
			b[i] = s[r.IntN(len(s))]
		}
		slices.Sort(b)
		p99s = append(p99s, q(b, .99))
	}
	slices.Sort(p99s)
	d.P99Lo, d.P99Hi = q(p99s, .025), q(p99s, .975)
	return d
}

func summarize(c Cell, ss []Sample, errs int) Cell {
	var lat, gets, depth, kib, excess []float64
	for _, s := range ss {
		lat = append(lat, float64(s.Lat)/1e6)
		gets = append(gets, float64(s.GETs))
		depth = append(depth, float64(s.Depth))
		kib = append(kib, float64(s.Bytes)/1024)
		excess = append(excess, float64(max(s.Bytes-s.Useful, 0))/1024)
	}
	c.N, c.Errors = len(ss), errs
	c.LatMS, c.GETs, c.Depth, c.KiB, c.Excess = dist(lat, c.Seed), dist(gets, c.Seed), dist(depth, c.Seed), dist(kib, c.Seed), dist(excess, c.Seed)
	return c
}

func printCells(w io.Writer, cells []Cell) {
	fmt.Fprintf(w, "| dataset | impl | op | layers (cur) | state | n | p50 ms | p95 ms | p99 ms [95%% CI] | GETs p50/p99 | depth p50/p99 | KiB p50 | excess KiB p99 | cache MiB |\n")
	fmt.Fprintf(w, "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, c := range cells {
		fmt.Fprintf(w, "| %s | %s | %s | %d (%d) | %s | %d | %.1f | %.1f | %.1f [%.1f, %.1f] | %.0f/%.0f | %.0f/%.0f | %.1f | %.1f | %.1f |\n",
			c.Dataset, c.Impl, c.Op, c.Layers, c.CurL, c.State, c.N, c.LatMS.P50, c.LatMS.P95, c.LatMS.P99, c.LatMS.P99Lo, c.LatMS.P99Hi,
			c.GETs.P50, c.GETs.P99, c.Depth.P50, c.Depth.P99, c.KiB.P50, c.Excess.P99, c.CacheMB)
	}
}

func writeJSON(w io.Writer, v any) error {
	e := json.NewEncoder(w)
	e.SetIndent("", " ")
	return e.Encode(v)
}
