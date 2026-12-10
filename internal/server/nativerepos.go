package server

import (
	"github.com/prometheus/client_golang/prometheus"
	"go.majorcontext.com/motte/internal/store"
)

type nativeRepos struct {
	src                                  objects
	writes, fallbacks, corruptions, tail *prometheus.Desc
}

func newNativeRepos(src objects) *nativeRepos {
	return &nativeRepos{
		src:         src,
		writes:      prometheus.NewDesc("motte_native_writes_total", "Writes that stored a native layer, by repository.", []string{"repo"}, nil),
		fallbacks:   prometheus.NewDesc("motte_native_write_fallbacks_total", "Writes of a repository with native writes on that stored a git pack, by repository and reason.", []string{"repo", "reason"}, nil),
		corruptions: prometheus.NewDesc("motte_native_corruption_detections_total", "Damage that a read of a native layer found, by repository: a record, a missing chunk, the trailer or count of a file, or its graph region.", []string{"repo"}, nil),
		tail:        prometheus.NewDesc("motte_native_tail_bytes", "Bytes of the native layers of a repository, as maintenance last read its manifest.", []string{"repo"}, nil),
	}
}

func (c *nativeRepos) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.writes
	ch <- c.fallbacks
	ch <- c.corruptions
	ch <- c.tail
}

func (c *nativeRepos) Collect(ch chan<- prometheus.Metric) {
	for _, r := range c.src.NativeRepos() {
		ch <- prometheus.MustNewConstMetric(c.writes, prometheus.CounterValue, float64(r.Writes), r.Repo)
		for i, reason := range store.NativeFallbackReasons {
			ch <- prometheus.MustNewConstMetric(c.fallbacks, prometheus.CounterValue, float64(r.Fallbacks[i]), r.Repo, reason)
		}
		ch <- prometheus.MustNewConstMetric(c.corruptions, prometheus.CounterValue, float64(r.Corruptions), r.Repo)
		ch <- prometheus.MustNewConstMetric(c.tail, prometheus.GaugeValue, float64(r.TailBytes), r.Repo)
	}
}
