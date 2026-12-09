package main

import (
	"context"
	"slices"
	"testing"

	promclient "github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// A backend that sums the points of a counter counts a cumulative total again at each export.
func TestExportedCounterPointsAreIncrements(t *testing.T) {
	t.Parallel()
	reg := promclient.NewRegistry()
	c := promclient.NewCounter(promclient.CounterOpts{Name: "requests_total"})
	reg.MustRegister(c)
	p := metricProducer(reg)
	var got []float64
	for i, n := range []float64{3, 2, 0, 6} {
		if i == 3 {
			reg.Unregister(c)
			c = promclient.NewCounter(promclient.CounterOpts{Name: "requests_total"})
			reg.MustRegister(c)
		}
		c.Add(n)
		sms, err := p.Produce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, sm := range sms {
			for _, m := range sm.Metrics {
				if s, ok := m.Data.(metricdata.Sum[float64]); ok && m.Name == "requests_total" {
					if s.Temporality != metricdata.DeltaTemporality {
						t.Errorf("temporality %v, want delta", s.Temporality)
					}
					got = append(got, s.DataPoints[0].Value)
				}
			}
		}
	}
	if !slices.Equal(got, []float64{3, 2, 0, 6}) {
		t.Errorf("points %v, want [3 2 0 6]: a recreated counter starts again", got)
	}
}
