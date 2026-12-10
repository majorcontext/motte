package server

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestAHistoryReadIsCheckedAgainstWhatTheRequestHoldsAndItsPeak(t *testing.T) {
	t.Parallel()
	rows := 0
	m := &histMem{rows: &rows, held: historyBase + 4*10, cap: historyBase + 4*20}
	if err := m.check(10); err != nil {
		t.Errorf("a read inside the reservation: %v", err)
	}
	m.objects = 6
	var rs restart
	if err := m.check(10); !errors.As(err, &rs) || rs.need != historyBase+4*20 {
		t.Errorf("a read past the reservation on an empty page: %v, want a restart that needs the cap, %d", err, historyBase+4*20)
	}
	m.cap, m.held, m.objects = 100<<20, 16<<20, 0
	if err := m.check(5 << 20); !errors.As(err, &rs) || rs.need != 32<<20 {
		t.Errorf("a read that needs a little more than the reservation: %v, want a restart that doubles it to %d", err, 32<<20)
	}
	m.cap, m.held, m.objects = historyBase+4*20, historyBase+4*10, 6
	if err := m.check(15); !errors.Is(err, errPeak) {
		t.Errorf("a read past the peak: %v, want errPeak", err)
	}
	m.objects = 0
	if err := m.retain(4 * 11); !errors.As(err, &rs) || m.retained != 4*11 {
		t.Errorf("retained bytes past the reservation: %v, %d retained", err, m.retained)
	}
	m.release()
	if m.objects != 0 || m.retained != 0 || m.held != 0 {
		t.Errorf("after release: %d objects, %d retained, %d held; want none", m.objects, m.retained, m.held)
	}
}

func TestTheHistoryPoolHoldsTheGlobalCapAndCountsWaits(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := newHistoryMetrics(reg)
	p := newHistPool(2, m)
	r1, err := p.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := p.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := metricValue(t, reg, "motte_history_ranges_in_flight"); got != 2 {
		t.Errorf("in flight %v, want 2", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan error)
	go func() {
		release, err := p.acquire(ctx)
		if err == nil {
			release()
		}
		got <- err
	}()
	for metricValue(t, reg, "motte_history_range_waits_total") == 0 {
		runtime.Gosched()
	}
	r1()
	r2()
	if err := <-got; err != nil {
		t.Errorf("a waiter after a release: %v", err)
	}
	cancel()
	r3, _ := p.acquire(context.Background())
	r4, _ := p.acquire(context.Background())
	if _, err := p.acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("a wait on a canceled request: %v, want canceled", err)
	}
	r3()
	r4()
}

func metricValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() == name {
			m := f.GetMetric()[0]
			if g := m.GetGauge(); g != nil {
				return g.GetValue()
			}
			return m.GetCounter().GetValue()
		}
	}
	t.Fatalf("no metric %s", name)
	return 0
}
