package fsbench

import (
	"math"
	"slices"
	"time"
)

type OpStat struct {
	Op        string  `json:"op"`
	Count     int     `json:"count"`
	TotalNS   int64   `json:"total_ns"`
	MeanNS    int64   `json:"mean_ns"`
	P50NS     int64   `json:"p50_ns"`
	P95NS     int64   `json:"p95_ns"`
	P99NS     int64   `json:"p99_ns"`
	MaxNS     int64   `json:"max_ns"`
	OpsPerSec float64 `json:"ops_per_sec"`
	Entries   int     `json:"entries,omitempty"`
	MBPerSec  float64 `json:"mb_per_sec,omitempty"`
	SamplesNS []int64 `json:"samples_ns,omitempty"`
}

func summarize(op string, samples []time.Duration) OpStat {
	s := OpStat{Op: op, Count: len(samples)}
	if len(samples) == 0 {
		return s
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	var total time.Duration
	for _, d := range sorted {
		total += d
	}
	s.TotalNS = int64(total)
	s.MeanNS = int64(total) / int64(len(sorted))
	s.P50NS = int64(percentile(sorted, 0.50))
	s.P95NS = int64(percentile(sorted, 0.95))
	s.P99NS = int64(percentile(sorted, 0.99))
	s.MaxNS = int64(sorted[len(sorted)-1])
	if total > 0 {
		s.OpsPerSec = float64(len(sorted)) / total.Seconds()
	}
	return s
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(rank, 0)]
}

func median(stats []OpStat) OpStat {
	sorted := slices.Clone(stats)
	slices.SortFunc(sorted, func(a, b OpStat) int { return int(a.TotalNS - b.TotalNS) })
	return sorted[(len(sorted)-1)/2]
}
