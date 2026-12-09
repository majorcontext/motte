package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type historyTiming struct {
	window, first, ready time.Duration
	out                  int64
	plan                 store.History
}

// writeHistoryAnswer writes the answer of the history pack route for tip in the framing of the route.
func writeHistoryAnswer(ctx context.Context, svc *store.Service, side store.Repo, tip gitpack.SHA, n int, out io.Writer) (historyTiming, error) {
	var t historyTiming
	t0 := time.Now()
	a, err := svc.HistoryPack(ctx, side, tip, n, nil)
	if err != nil {
		return t, err
	}
	defer a.Close()
	h, err := a.Window(ctx)
	if err != nil {
		return t, err
	}
	t.window, t.plan = time.Since(t0), h
	cw := &countWriter{out, &t.out}
	win := api.HistoryWindow{V: 1, SinceFound: h.SinceFound, Complete: h.Complete}
	for _, c := range h.Commits {
		win.Commits = append(win.Commits, c.String())
	}
	head, err := json.Marshal(win)
	if err != nil {
		return t, err
	}
	if err := api.WriteHistoryFrame(cw, api.FrameHistoryWindow, head); err != nil {
		return t, err
	}
	for i := 0; ; i++ {
		pack, ok, err := a.Pack(ctx, i)
		if err != nil {
			return t, err
		}
		if !ok {
			break
		}
		if i == 0 {
			t.first = time.Since(t0)
		}
		if err := api.WriteHistoryFrame(cw, api.FrameHistoryPack, pack); err != nil {
			return t, err
		}
	}
	if len(h.Large) > 0 {
		var large api.HistoryLarge
		for _, l := range h.Large {
			large.Large = append(large.Large, api.HistoryLargeBlob{SHA: l.SHA.String(), Size: l.Size})
		}
		raw, err := json.Marshal(large)
		if err != nil {
			return t, err
		}
		if err := api.WriteHistoryFrame(cw, api.FrameHistoryLarge, raw); err != nil {
			return t, err
		}
	}
	t.ready = time.Since(t0)
	return t, api.WriteEndFrame(cw)
}

// peakRSS resets the peak resident size of the process when reset is set, and returns it in MiB, or -1 when the
// kernel does not report it.
func peakRSS(reset bool) float64 {
	if reset {
		_ = os.WriteFile("/proc/self/clear_refs", []byte("5"), 0)
	}
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "VmHWM:" {
			kb, err := strconv.ParseFloat(f[1], 64)
			if err == nil {
				return kb / 1024
			}
		}
	}
	return -1
}

// historyService is a service with the production bounds of history builds, apart from a deadline long enough to
// measure a build that would pass the production one.
func (w *storeWorld) historyService() *store.Service {
	l := store.DefaultHistoryLimits
	l.Deadline = 10 * time.Minute
	return store.New(w.sim, w.meta, store.WithHistoryLimits(l))
}

func (w *storeWorld) historyTips() []gitpack.SHA {
	return w.starts[:min(8, len(w.starts))]
}

// historyCells measures one build of N=200 for each of the newest first-parent tips: cold on a new service, and steady
// on a service that built the same tip before. A burst cell then runs builds of one tip and of distinct tips beside a
// loop of foreground gets.
func (w *storeWorld) historyCells(ctx context.Context, samples int) ([]Cell, error) {
	var cells []Cell
	tips := w.historyTips()
	for _, side := range []store.Repo{w.git, w.native} {
		for _, state := range []string{"cold", "steady"} {
			c := Cell{Dataset: w.name, Impl: w.impl(side), Op: "history200", Layers: w.layers, CurL: w.layers, State: state, Seed: w.seed}
			var ss []Sample
			var cpu, alloc, out, first, window, rss []float64
			var last historyTiming
			var alone, skipped int64
			var gcCell gcSpan
			for i := range samples {
				tip := tips[i%len(tips)]
				svc := w.historyService()
				if state == "steady" {
					w.sim.Probe.Off(true)
					if _, err := writeHistoryAnswer(ctx, svc, side, tip, 200, io.Discard); err != nil {
						c.Note = "warm-up: " + err.Error()
					}
					w.sim.Probe.Off(false)
				}
				runtime.GC()
				base := peakRSS(true)
				w.sim.Probe.Reset(uint64(i))
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				a0, c0 := ms.TotalAlloc, cpuNow()
				if w.trace && i == 0 && state == "cold" {
					fmt.Printf("trace %s history200 cold\n", w.impl(side))
					w.sim.Probe.SetTrace(func(key string, off, n int64, depth int) {
						fmt.Printf("  depth %3d  %-40s off %10d len %8d\n", depth, traceKey(key), off, n)
					})
				}
				g0 := gcNow()
				t, err := writeHistoryAnswer(ctx, svc, side, tip, 200, io.Discard)
				gcCell.add(g0, gcNow())
				w.sim.Probe.Wait()
				w.sim.Probe.SetTrace(nil)
				alone += svc.HistoryStats().Alone
				skipped += svc.NativeStats().AheadSkipped
				cpu = append(cpu, float64(cpuNow()-c0)/1e6)
				runtime.ReadMemStats(&ms)
				alloc = append(alloc, float64(ms.TotalAlloc-a0)/(1<<20))
				rss = append(rss, peakRSS(false)-base)
				svc.StopKept()
				if err != nil {
					c.Note = fmt.Sprintf("sample %d: %v; ", i, err)
					continue
				}
				gets, bytes, depth := w.sim.Probe.Counts()
				ss = append(ss, Sample{Lat: t.ready, GETs: gets, Bytes: bytes, Useful: bytes, Depth: depth})
				out = append(out, float64(t.out)/(1<<20))
				first = append(first, float64(t.first)/1e6)
				window = append(window, float64(t.window)/1e6)
				last = t
			}
			note := c.Note
			c = summarize(c, ss, samples-len(ss))
			c.CPUms, c.AllocMiB, c.Value = dist(cpu, w.seed), dist(alloc, w.seed), dist(out, w.seed)
			objects := 0
			for _, p := range last.plan.Packs {
				objects += len(p)
			}
			c.Note = note + fmt.Sprintf("value = egress MiB; window p50 %.0f ms, first pack p50 %.0f ms, ready = latency; last tip: %d commits, %d objects, %.1f MiB object bytes, %d packs, %d large, complete %v; peak RSS growth p50 %.1f MiB max %.1f MiB; %d trees read alone and %d native entries left out of a read ahead in all samples; %s in all samples",
				dist(window, w.seed).P50, dist(first, w.seed).P50, len(last.plan.Commits), objects, float64(last.plan.Bytes)/(1<<20), len(last.plan.Packs), len(last.plan.Large), last.plan.Complete, dist(rss, w.seed).P50, slices.Max(rss), alone, skipped, &gcCell)
			printCells(os.Stdout, []Cell{c})
			fmt.Println(c.Note)
			cells = append(cells, c)
		}
		for _, shape := range []struct {
			op             string
			same, distinct int
			warm           bool
		}{{"history-burst", 4, 4, false}, {"history-pair", 0, 2, false}, {"history-burst-warm", 4, 4, true}, {"history-pair-warm", 0, 2, true}} {
			c, err := w.historyBurst(ctx, side, shape.op, shape.same, shape.distinct, shape.warm)
			if err != nil {
				return cells, err
			}
			printCells(os.Stdout, []Cell{c})
			fmt.Println(c.Note)
			cells = append(cells, c)
		}
	}
	return cells, nil
}

// historyRounds is the number of rounds of the burst cell. A round runs the foreground gets beside a burst and then
// alone for as long as the burst took, twice, each run on a new service, so the samples interleave and each side pools
// about 3000 gets: the p95 of one run of about 500 gets moves 6% from run to run, more than the 5% that the gate allows.
// Each run replays the same gets, and a new service gets faster as its caches fill, so only windows of one length
// compare the same gets.
const historyRounds = 5

const historyWarmup = 3 * time.Second

// historyBurst runs foreground gets beside a burst of same builds of one tip and distinct builds of distinct tips on one
// service and then alone, in historyRounds rounds, and compares the pooled p95 and p99 of the gets.
// With warm, the gets run historyWarmup on the new service before the measured part and the bursts begin, as on a
// service that has served requests before.
func (w *storeWorld) historyBurst(ctx context.Context, side store.Repo, op string, same, distinct int, warm bool) (Cell, error) {
	c := Cell{Dataset: w.name, Impl: w.impl(side), Op: op, Layers: w.layers, CurL: w.layers, State: "cold", Seed: w.seed}
	var fgReads, fgGets atomic.Int64
	var fgMu sync.Mutex
	var fgSlow []fgGet
	gets := func(svc *store.Service, stop <-chan struct{}, rec *atomic.Bool, seed uint64) ([]float64, error) {
		r := rand.New(rand.NewPCG(seed, 9))
		var lat []float64
		for {
			select {
			case <-stop:
				return lat, nil
			default:
			}
			o := w.d.Objects[r.IntN(len(w.d.Objects))]
			if o.Size > gitpack.MaxObjectBytes {
				continue
			}
			t0 := time.Now()
			gctx, st := store.WithStats(ctx)
			if _, _, err := svc.Get(gctx, side, o.OID); err != nil {
				return lat, err
			}
			if !rec.Load() {
				continue
			}
			lat = append(lat, float64(time.Since(t0))/1e6)
			fgReads.Add(st.RangeReads.Load() + st.IndexReads.Load())
			fgGets.Add(1)
			fgMu.Lock()
			fgSlow = append(fgSlow, fgGet{lat[len(lat)-1], float64(st.ProbeNanos.Load()) / 1e6, float64(st.ReadNanos.Load()) / 1e6, st.HandleLoads.Load(), st.IndexReads.Load(), st.RangeReads.Load()})
			fgMu.Unlock()
		}
	}
	const fg = 8
	run := func(burst bool, solo time.Duration) ([]float64, store.HistoryStats, time.Duration, error) {
		svc := w.historyService()
		defer svc.StopKept()
		stop := make(chan struct{})
		var mu sync.Mutex
		var all []float64
		var firstErr error
		var wg sync.WaitGroup
		rec := new(atomic.Bool)
		rec.Store(!warm)
		for g := range fg {
			wg.Go(func() {
				l, err := gets(svc, stop, rec, uint64(g))
				mu.Lock()
				all = append(all, l...)
				if err != nil && firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			})
		}
		if warm {
			time.Sleep(historyWarmup) //lint:allow wallclock the gets warm the caches of the new service for a fixed time
			rec.Store(true)
		}
		t0 := time.Now()
		if burst {
			tips := w.historyTips()
			var bg sync.WaitGroup
			for i := range same + distinct {
				tip := tips[0]
				if i >= same {
					tip = tips[(i-same+1)%len(tips)]
				}
				bg.Go(func() {
					_, err := writeHistoryAnswer(ctx, svc, side, tip, 200, io.Discard)
					if err != nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						mu.Unlock()
					}
				})
			}
			bg.Wait()
		} else {
			time.Sleep(solo) //lint:allow wallclock the baseline runs the foreground gets as long as the burst it pairs with
		}
		took := time.Since(t0)
		close(stop)
		wg.Wait()
		return all, svc.HistoryStats(), took, firstErr
	}
	var base, with []float64
	var st store.HistoryStats
	var took time.Duration
	var soloP95, burstP95, readsAlone, readsBurst []string
	var gcSolo, gcBurst gcSpan
	var slowSolo, slowBurst []fgGet
	var waitSolo, waitBurst time.Duration
	var waitsSolo, waitsBurst int64
	alone := func(d time.Duration) error {
		fgReads.Store(0)
		fgGets.Store(0)
		g0 := gcNow()
		n0, w0 := w.sim.Probe.SlotWait()
		fgSlow = nil
		samples, _, _, err := run(false, d)
		slowSolo = append(slowSolo, fgSlow...)
		fgSlow = nil
		gcSolo.add(g0, gcNow())
		n1, w1 := w.sim.Probe.SlotWait()
		waitSolo, waitsSolo = waitSolo+w1-w0, waitsSolo+n1-n0
		readsAlone = append(readsAlone, fmt.Sprintf("%.1f", float64(fgReads.Load())/float64(max(1, fgGets.Load()))))
		fgReads.Store(0)
		fgGets.Store(0)
		if err != nil {
			return err
		}
		base = append(base, samples...)
		soloP95 = append(soloP95, fmt.Sprintf("%.0f", dist(samples, w.seed).P95))
		return nil
	}
	for range historyRounds {
		for range 2 {
			g0 := gcNow()
			n0, w0 := w.sim.Probe.SlotWait()
			fgSlow = nil
			beside, s, t, err := run(true, 0)
			slowBurst = append(slowBurst, fgSlow...)
			gcBurst.add(g0, gcNow())
			n1, w1 := w.sim.Probe.SlotWait()
			waitBurst, waitsBurst = waitBurst+w1-w0, waitsBurst+n1-n0
			if err != nil && c.Note == "" {
				c.Note = "burst error: " + err.Error() + "; "
			}
			with = append(with, beside...)
			readsBurst = append(readsBurst, fmt.Sprintf("%.1f", float64(fgReads.Load())/float64(max(1, fgGets.Load()))))
			fgReads.Store(0)
			fgGets.Store(0)
			burstP95 = append(burstP95, fmt.Sprintf("%.0f", dist(beside, w.seed).P95))
			if err := alone(t); err != nil {
				return c, err
			}
			st.Builds, st.Joins, st.Busy, st.Cut, st.Alone = st.Builds+s.Builds, st.Joins+s.Joins, st.Busy+s.Busy, st.Cut+s.Cut, st.Alone+s.Alone
			took += t
		}
	}
	bd, wd := dist(base, w.seed), dist(with, w.seed)
	c.LatMS = wd
	c.Note += fmt.Sprintf("pooled foreground get p50/p95/p99 alone %.1f/%.1f/%.1f ms (%d gets), beside the bursts %.1f/%.1f/%.1f ms (%d gets): p95 %+.1f%%, p99 %+.1f%%; p95 of each solo run %s, of each burst %s; %d bursts of %d requests (%d of one tip, %d distinct) took %.0f ms in all: %d builds, %d joins, %d busy, %d cut, %d trees read alone; bucket reads per foreground get, solo runs %s, bursts %s",
		bd.P50, bd.P95, bd.P99, len(base), wd.P50, wd.P95, wd.P99, len(with), 100*(wd.P95/bd.P95-1), 100*(wd.P99/bd.P99-1), strings.Join(soloP95, " "), strings.Join(burstP95, " "), 2*historyRounds, same+distinct, same, distinct, float64(took)/1e6, st.Builds, st.Joins, st.Busy, st.Cut, st.Alone, strings.Join(readsAlone, " "), strings.Join(readsBurst, " "))
	c.Note += fmt.Sprintf("; slowest 1%% of gets, solo: %s; beside the bursts: %s", slowest(slowSolo), slowest(slowBurst))
	c.Note += fmt.Sprintf("; solo runs: %s, %d bucket reads waited %.0f ms for a slot of the model; bursts: %s, %d bucket reads waited %.0f ms for a slot", &gcSolo, waitsSolo, float64(waitSolo)/1e6, &gcBurst, waitsBurst, float64(waitBurst)/1e6)
	return c, nil
}

// gcSnap is a sample of the runtime counters that split the CPU of the process between the program and the collector.
type gcSnap struct {
	total, gc, idle, allocs float64
	pauses                  *metrics.Float64Histogram
}

var gcNames = []string{"/cpu/classes/total:cpu-seconds", "/cpu/classes/gc/total:cpu-seconds", "/cpu/classes/idle:cpu-seconds", "/gc/heap/allocs:bytes", "/gc/pauses:seconds"}

func gcNow() gcSnap {
	s := make([]metrics.Sample, len(gcNames))
	for i, n := range gcNames {
		s[i].Name = n
	}
	metrics.Read(s)
	return gcSnap{s[0].Value.Float64(), s[1].Value.Float64(), s[2].Value.Float64(), float64(s[3].Value.Uint64()), s[4].Value.Float64Histogram()}
}

// gcSpan sums the differences of gcNow samples over the spans that it is given.
type gcSpan struct {
	total, gc, idle, allocs float64
	pauses                  []uint64
	buckets                 []float64
}

func (g *gcSpan) add(a, b gcSnap) {
	g.total, g.gc, g.idle, g.allocs = g.total+b.total-a.total, g.gc+b.gc-a.gc, g.idle+b.idle-a.idle, g.allocs+b.allocs-a.allocs
	if g.pauses == nil {
		g.pauses, g.buckets = make([]uint64, len(b.pauses.Counts)), b.pauses.Buckets
	}
	for i := range b.pauses.Counts {
		g.pauses[i] += b.pauses.Counts[i] - a.pauses.Counts[i]
	}
}

func (g *gcSpan) String() string {
	var n, seen uint64
	for _, c := range g.pauses {
		n += c
	}
	p99 := 0.0
	for i, c := range g.pauses {
		seen += c
		if n > 0 && float64(seen) >= 0.99*float64(n) {
			p99 = g.buckets[i+1]
			break
		}
	}
	busy, gc := 0.0, 0.0
	if g.total > 0 {
		busy, gc = 1-g.idle/g.total, g.gc/g.total
	}
	return fmt.Sprintf("cpu busy %.0f%%, gc %.1f%% of cpu, %d gc pauses p99 %.2f ms, %.0f MiB allocated", 100*busy, 100*gc, n, 1000*p99, g.allocs/(1<<20))
}

// fgGet is the time of one foreground get and where it went, in milliseconds.
type fgGet struct {
	lat, probe, read       float64
	handles, index, ranges int64
}

func slowest(gets []fgGet) string {
	slices.SortFunc(gets, func(a, b fgGet) int { return cmp.Compare(b.lat, a.lat) })
	gets = gets[:max(1, len(gets)/100)]
	var m fgGet
	for _, g := range gets {
		m.lat, m.probe, m.read = m.lat+g.lat, m.probe+g.probe, m.read+g.read
		m.handles, m.index, m.ranges = m.handles+g.handles, m.index+g.index, m.ranges+g.ranges
	}
	n := float64(len(gets))
	return fmt.Sprintf("%d gets of mean %.0f ms: probe %.0f ms, bucket reads %.0f ms, %.1f handle loads, %.1f index reads, %.1f range reads", len(gets), m.lat/n, m.probe/n, m.read/n, float64(m.handles)/n, float64(m.index)/n, float64(m.ranges)/n)
}
