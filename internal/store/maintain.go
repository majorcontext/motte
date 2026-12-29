package store

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.opentelemetry.io/otel/trace"
)

const (
	// DefaultGrace is how long a retired file stays before it is deleted.
	DefaultGrace = time.Hour
	// MaxReadLifetime is the longest read that holds a manifest which the service plans for. A grace under twice this
	// time is refused, so a read that began just before a file was retired still ends before the file is deleted.
	MaxReadLifetime = 10 * time.Minute
	// CompactMaxBytes bounds the pack that one compaction writes.
	CompactMaxBytes = MaxPackBytes
	// MaxLayerObjects bounds the records of one layer file.
	MaxLayerObjects = 8 << 20
	// inlineMaxObjects bounds the layer merge that a write does before it returns.
	inlineMaxObjects = 1 << 17
	maxFanIn         = 64
	// splitEntryBytes bounds the maps and lists that a split keeps for each object.
	splitEntryBytes = 400
	// maintainBudget bounds the time that one pass spends on the compactions and merges of a repository.
	maintainBudget = 20 * time.Second
	// deleteLease is how long a collector owns the files it marked.
	deleteLease = 10 * time.Minute
)

type yieldCounter struct{ n atomic.Int64 }

type maintStats struct {
	compactRuns, compactBytes, compactObjects atomic.Int64
	mergeRuns, mergeObjects                   atomic.Int64
	deleted, failures, blocked                atomic.Int64
	oldestDue                                 map[string]time.Duration
	yieldTime, yieldPass, yieldFiles          yieldCounter
	yieldPrune, yieldMemory                   yieldCounter
	stepNanos, stepRuns                       [maintSteps]atomic.Int64
	manifestSwaps, manifestConflicts          [manifestSteps]atomic.Int64
	tailAsync, tailInline                     atomic.Int64
	mu                                        sync.Mutex
	layers                                    map[string]int
	native                                    map[string]nativeTail
	reported                                  map[string]bool
	keptCycle                                 map[string]int
	walksPruned                               atomic.Int64
}

// MaintStats counts the work of Maintain, the layers of the repos that it has seen, and the swaps of manifests that
// every writer and Maintain made.
type MaintStats struct {
	CompactRuns, CompactBytes, CompactObjects int64
	MergeRuns, MergeObjects                   int64
	Deleted, Failures, Blocked                int64
	YieldTime, YieldPass, YieldFiles          int64
	YieldPrune, YieldMemory                   int64
	StepNanos, StepRuns                       [maintSteps]int64
	ManifestSwaps, ManifestConflicts          [manifestSteps]int64
	TailMergesAsync, TailMergesInline         int64
	Repos, LayersMax, LayersSum               int64
	NativeLayersMax, NativeLayersSum          int64
	OldestDue                                 time.Duration
	KeptWalksLastCycle, WalksPruned           int64
}

// MaintStats returns the counters of Maintain.
func (s *Service) MaintStats() MaintStats {
	st := &s.stats
	out := MaintStats{
		CompactRuns: st.compactRuns.Load(), CompactBytes: st.compactBytes.Load(), CompactObjects: st.compactObjects.Load(),
		MergeRuns: st.mergeRuns.Load(), MergeObjects: st.mergeObjects.Load(), Deleted: st.deleted.Load(), Failures: st.failures.Load(), Blocked: st.blocked.Load(), YieldTime: st.yieldTime.n.Load(), YieldPass: st.yieldPass.n.Load(), YieldFiles: st.yieldFiles.n.Load(), YieldPrune: st.yieldPrune.n.Load(), YieldMemory: st.yieldMemory.n.Load(),
	}
	for i := range maintSteps {
		out.StepNanos[i], out.StepRuns[i] = st.stepNanos[i].Load(), st.stepRuns[i].Load()
	}
	out.TailMergesAsync, out.TailMergesInline = st.tailAsync.Load(), st.tailInline.Load()
	for i := range manifestSteps {
		out.ManifestSwaps[i], out.ManifestConflicts[i] = st.manifestSwaps[i].Load(), st.manifestConflicts[i].Load()
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, n := range st.keptCycle {
		out.KeptWalksLastCycle += int64(n)
	}
	out.WalksPruned = st.walksPruned.Load()
	for _, age := range st.oldestDue {
		out.OldestDue = max(out.OldestDue, age)
	}
	for _, n := range st.layers {
		out.Repos++
		out.LayersSum += int64(n)
		out.LayersMax = max(out.LayersMax, int64(n))
	}
	for _, t := range st.native {
		out.NativeLayersSum += int64(t.layers)
		out.NativeLayersMax = max(out.NativeLayersMax, int64(t.layers))
	}
	return out
}

func (s *Service) seeDue(repo Repo, oldest time.Duration) {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	if oldest <= 0 {
		delete(s.stats.oldestDue, repo.String())
		return
	}
	if s.stats.oldestDue == nil {
		s.stats.oldestDue = map[string]time.Duration{}
	}
	s.stats.oldestDue[repo.String()] = oldest
}

func (s *Service) reportDue(repo Repo, count int, more bool, oldest time.Duration) {
	s.stats.mu.Lock()
	first := !s.stats.reported[repo.String()]
	if first {
		if s.stats.reported == nil {
			s.stats.reported = map[string]bool{}
		}
		s.stats.reported[repo.String()] = true
	}
	s.stats.mu.Unlock()
	if first {
		s.logger.Info("deleted retired files that were past the grace", "repo", repo.String(), "files", count, "more_due", more, "oldest_age", oldest.Round(time.Second).String(), "grace", s.grace.String())
	}
}

type nativeTail struct {
	layers int
	bytes  int64
}

func (s *Service) seeLayers(repo Repo, layers []midx.Entry) {
	var native nativeTail
	for _, e := range layers {
		if e.IsNative() {
			native.layers++
			native.bytes += e.Size
		}
	}
	if p, err := repoPrefix(repo); err == nil && native.layers > 0 {
		s.nrepo(p)
	}
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	if s.stats.layers == nil {
		s.stats.layers, s.stats.native = map[string]int{}, map[string]nativeTail{}
	}
	s.stats.layers[repo.String()] = len(layers)
	s.stats.native[repo.String()] = native
}

type repoMutex chan struct{}

func (m repoMutex) lock(ctx context.Context) error {
	select {
	case m <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m repoMutex) tryLock() bool {
	select {
	case m <- struct{}{}:
		return true
	default:
		return false
	}
}

func (m repoMutex) unlock() { <-m }

func (s *Service) repoLock(repo Repo) repoMutex {
	l, _ := s.maint.LoadOrStore(repo.String(), make(repoMutex, 1))
	return l.(repoMutex)
}

// tailState is the tail merge of one repository in this process: again asks the running merge to look again, and
// running is closed when the merge that runs ends.
type tailState struct {
	again   atomic.Bool
	mu      sync.Mutex
	running chan struct{}
}

func (s *Service) tailOf(repo Repo) *tailState {
	v, _ := s.tailAgain.LoadOrStore(repo.String(), &tailState{})
	return v.(*tailState)
}

// afterWrite merges the tail of repo after a write that left a tail run of tail layers. A run of at most maxAsyncTail
// layers merges after the write returns, so the write does not wait for it. A longer run merges before the write
// returns, and waits for the tail merge of the process that runs, so a burst of writes that outruns the merges waits
// for them. After StopKept, a short run merges nothing: the next write or maintenance merges it.
func (s *Service) afterWrite(ctx context.Context, repo Repo, tail int) {
	if tail < 2 {
		return
	}
	mode := "async"
	if tail > maxAsyncTail {
		mode = "inline"
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("tail_layers", tail), attribute.String("tail_merge", mode))
	if tail > maxAsyncTail {
		s.stats.tailInline.Add(1)
		s.mergeTail(ctx, repo, true)
		return
	}
	s.stats.tailAsync.Add(1)
	s.preMu.Lock()
	if s.preClosed {
		s.preMu.Unlock()
		return
	}
	s.keepers.Add(1)
	s.preMu.Unlock()
	go func() {
		defer s.keepers.Done()
		s.mergeTail(s.preCtx, repo, false)
	}()
}

// maxAsyncTail is the longest tail run that merges after its write returns: 99 % of the tail merges of production take
// at most 4 layers.
const maxAsyncTail = 4

// mergeTail merges the small layers at the tail of repo. It asks for a merge, and when another merge of the repo runs it
// returns at once, or, with wait set, waits for that merge to end, because that merge looks again after it ends: it
// takes every request that came while it ran, and it repeats after a merge that ran, because a merge can make the
// next run. One call runs at most maxTailMerges in all, so a write is not held for ever by a burst; the next write
// goes on. A failure
// leaves the layers as they are, and Maintain merges them later.
func (s *Service) mergeTail(ctx context.Context, repo Repo, wait bool) {
	t := s.tailOf(repo)
	t.again.Store(true)
	budget := maxTailMerges
	for {
		t.mu.Lock()
		if ch := t.running; ch != nil {
			t.mu.Unlock()
			if !wait {
				return
			}
			select {
			case <-ch:
			case <-ctx.Done():
				return
			}
			if !t.again.Load() {
				return
			}
			continue
		}
		ch := make(chan struct{})
		t.running = ch
		t.mu.Unlock()
		left := s.runTail(ctx, repo, t, &budget)
		t.mu.Lock()
		t.running = nil
		close(ch)
		more := t.again.Load()
		t.mu.Unlock()
		if !more || !left {
			return
		}
	}
}

// runTail runs the merges that t asks for under the lock of repo, at most budget of them, and reports whether it may
// run again: false when it spent the budget, met a failure or found the lock held.
func (s *Service) runTail(ctx context.Context, repo Repo, t *tailState, budget *int) bool {
	l := s.repoLock(repo)
	if !l.tryLock() {
		return false
	}
	defer l.unlock()
	for t.again.Swap(false) {
		if *budget == 0 {
			t.again.Store(true)
			return false
		}
		*budget--
		_, merged, err := s.mergeOnce(ctx, repo, inlineMaxObjects, true)
		if err != nil {
			return false
		}
		if merged {
			t.again.Store(true)
		}
	}
	return true
}

// maxTailMerges is the most merges that one call of mergeTail runs.
const maxTailMerges = 16

// mergeClasses and compactClasses are the classes whose layers a merge and a compaction take. A compaction reads its
// packs whole, so it never takes a layer of class midx.ClassLarge; a merge reads indexes only.
var (
	mergeClasses   = []string{"", midx.ClassMeta, midx.ClassBlob, midx.ClassLarge}
	compactClasses = []string{"", midx.ClassMeta, midx.ClassBlob}
)

// planByClass applies plan to the layers of each of classes in turn, and returns the layers of the first plan. A layer
// of one class never merges or compacts with a layer of another, so a class keeps its own geometric sizes.
func planByClass(layers []midx.Entry, classes []string, plan func(class string, l []midx.Entry) (midx.Plan, bool)) ([]midx.Entry, bool) {
	for _, class := range classes {
		var sub []midx.Entry
		for _, e := range layers {
			if e.Class == class {
				sub = append(sub, e)
			}
		}
		if p, ok := plan(class, sub); ok {
			return sub[p.Lo:p.Hi], true
		}
	}
	return nil, false
}

func (s *Service) Maintain(ctx context.Context, repo Repo) error {
	_, err := s.MaintainWithin(ctx, repo, DefaultBudgets())
	return err
}

func (s *Service) locked(ctx context.Context, repo Repo, f func() error) error {
	l := s.repoLock(repo)
	if err := l.lock(ctx); err != nil {
		return err
	}
	defer l.unlock()
	return f()
}

func (s *Service) failed(err error) error {
	if !errors.Is(err, context.Canceled) {
		s.stats.failures.Add(1)
	}
	return err
}

// run is the layers of a plan, with the packs that they hold, listed once each in order.
type run struct {
	layers []midx.Entry
	hs     []*layerH
	packs  []midx.Pack
	ords   [][]uint32
}

func (s *Service) openRun(ctx context.Context, prefix string, layers []midx.Entry) (*run, error) {
	r := &run{layers: layers}
	at := map[string]uint32{}
	for _, e := range layers {
		h, err := s.layer(ctx, prefix, e)
		if err != nil {
			return nil, err
		}
		r.hs = append(r.hs, h)
		ords := make([]uint32, len(h.packs))
		for i, p := range h.packs {
			u, ok := at[p.FileKey()]
			if !ok {
				u = uint32(len(r.packs))
				at[p.FileKey()] = u
				r.packs = append(r.packs, p)
			}
			ords[i] = u
		}
		r.ords = append(r.ords, ords)
	}
	return r, nil
}

func (r *run) objects() (n int) {
	for _, e := range r.layers {
		n += e.Objects
	}
	return n
}

func (r *run) bytes() (n int64) {
	for _, p := range r.packs {
		n += p.Bytes
	}
	return n
}

type idxRecords struct{ it *gitpack.IdxIter }

func (x idxRecords) Next() (midx.Record, bool, error) {
	sha, off, ok, err := x.it.Next()
	if err != nil || !ok {
		return midx.Record{}, false, err
	}
	if off > midx.MaxOffset {
		return midx.Record{}, false, midx.ErrCorrupt
	}
	return midx.Record{SHA: sha, Off: uint32(off)}, true, nil
}

// afterLastGraph returns the layers newer than the newest layer that has a graph. A tail merge stops there, so a write
// reads and writes no graph.
func afterLastGraph(layers []midx.Entry) []midx.Entry {
	for i := len(layers) - 1; i >= 0; i-- {
		if layers[i].Graph != "" {
			return layers[i+1:]
		}
	}
	return layers
}

func (s *Service) planMerge(layers []midx.Entry, maxObjects int) ([]midx.Entry, bool) {
	return planByClass(layers, mergeClasses, func(class string, l []midx.Entry) (midx.Plan, bool) {
		// The bytes rule of PlanMerge keeps small packs apart for a compaction, which a large layer never has.
		compact := int64(CompactMaxBytes)
		if class == midx.ClassLarge {
			compact = math.MaxInt64
		}
		return midx.PlanMerge(l, maxObjects, maxFanIn, compact, s.mergePacks, tailMaxBytes)
	})
}

// tailRun is the number of layers that a tail merge of a manifest of layers would take, or 0.
func (s *Service) tailRun(layers []midx.Entry) int {
	run, ok := s.planMerge(afterLastGraph(layers), inlineMaxObjects)
	if !ok {
		return 0
	}
	return len(run)
}

// mergeOnce merges the newest run that the rule picks, and returns the records of that run, also when the merge fails. A
// write calls it with try set, and it then reserves from inlineBudget and does nothing when that lacks the bytes.
func (s *Service) mergeOnce(ctx context.Context, repo Repo, maxObjects int, try bool) (records int, merged bool, err error) {
	m, _, err := s.loadManifest(ctx, repo)
	if err != nil {
		return 0, false, err
	}
	layers := m.Layers
	if try {
		layers = afterLastGraph(layers)
	}
	run, ok := s.planMerge(layers, maxObjects)
	if !ok {
		return 0, false, nil
	}
	for _, e := range run {
		records += e.Objects
	}
	ctx, end := StartRootSpan(ctx, "vcs.maintain.merge", attribute.Int("layers", len(run)), attribute.String("class", run[0].Class), attribute.Bool("tail", try))
	var did opCount
	err = s.mergeRun(ctx, repo, run, try, &did)
	did.end(ctx, end, err, attribute.Int64("objects", did.objects))
	if errors.Is(err, errStale) {
		return records, false, nil
	}
	return records, err == nil, err
}

func (s *Service) compactOnce(ctx context.Context, repo Repo) (bool, error) {
	return s.compactBounded(ctx, repo, formatGit, CompactMaxBytes, 0)
}

// packFormat is the kind of pack that a compaction writes. Git packs, with their index and commit graph, are the only
// kind so far; another kind is a case of compactBounded.
type packFormat string

const formatGit packFormat = "git"

var errPackFormat = errors.New("store: no compaction for this kind of pack")

// compactBounded compacts the newest window of layers whose packs hold at most maxBytes, and at most maxPacks packs when
// that is not 0: it leaves a larger window to the maintenance pass. The output is a pack of the given format.
func (s *Service) compactBounded(ctx context.Context, repo Repo, format packFormat, maxBytes int64, maxPacks int) (bool, error) {
	return s.compactWithin(ctx, repo, format, maxBytes, MaxLayerObjects, defaultPackReads, maxPacks, false)
}

func (s *Service) compactWithin(ctx context.Context, repo Repo, format packFormat, maxBytes int64, maxObjects, conc, maxPacks int, lone bool) (bool, error) {
	if format != formatGit {
		return false, errPackFormat
	}
	m, _, err := s.loadManifest(ctx, repo)
	if err != nil {
		return false, err
	}
	run, ok := planByClass(m.Layers, compactClasses, func(_ string, l []midx.Entry) (midx.Plan, bool) {
		return midx.PlanCompact(l, maxBytes, maxObjects, maxFanIn, maxPacks, lone)
	})
	if !ok {
		return false, nil
	}
	if lone && maxPacks > 0 && len(run) == 1 && run[0].NPacks > maxPacks {
		s.extendStep(ctx, time.Duration(run[0].NPacks)*lonePackTime)
	}
	ctx, end := StartRootSpan(ctx, "vcs.maintain.compact", attribute.Int("layers", len(run)), attribute.String("class", run[0].Class))
	var did opCount
	err = s.compactRun(ctx, repo, run, conc, &did)
	did.end(ctx, end, err, attribute.Int64("bytes_written", did.bytes), attribute.Int64("objects", did.objects))
	if errors.Is(err, errStale) {
		return false, nil
	}
	return err == nil, err
}

// replace swaps the layers old, found by key, for the layers add. The new layers take the place of the newest of old.
// It records the files in retire first, so a crash leaves a file that is retired and still held, which collect
// forgets, and never a file that is dropped and not retired.
func (s *Service) replace(ctx context.Context, repo Repo, old []midx.Entry, add []midx.Entry, retire []string) error {
	if err := s.index.RetireFiles(ctx, repo.String(), retire, s.clk.Now()); err != nil {
		return err
	}
	gone := map[string]bool{}
	for _, e := range old {
		gone[e.Key] = true
	}
	return s.updateManifest(ctx, repo, stepReplace, func(m *midx.Manifest) (bool, error) {
		var out []midx.Entry
		found, at := 0, -1
		for _, e := range m.Layers {
			if gone[e.Key] {
				found++
				at = len(out)
				continue
			}
			out = append(out, e)
		}
		if found != len(old) {
			return false, errStale
		}
		m.Layers = append(append(append([]midx.Entry{}, out[:at]...), add...), out[at:]...)
		return true, nil
	})
}

var errStale = errors.New("store: the layers changed under a merge")

var errNoMemory = errors.New("store: no free memory for a maintenance step")

// opCount is what one maintenance run did, for its span. reserved is the memory that it held, or that it asked for in
// vain when it was skipped.
type opCount struct {
	bytes, objects, reserved int64
	skipped                  bool
}

// end ends the span of the run. A run that found no free memory is no error: a later pass does it.
func (c *opCount) end(ctx context.Context, end func(error, ...attribute.KeyValue), err error, attrs ...attribute.KeyValue) {
	if errors.Is(err, errNoMemory) {
		c.skipped, err = true, nil
	}
	if err != nil {
		attrs = append(attrs, attribute.String("cause", endCause(ctx, err)))
	}
	end(err, append(attrs, attribute.Int64("reserved_bytes", c.reserved), attribute.Bool("skipped", c.skipped))...)
}

// endCause names why a run ended with an error: another writer changed its layers first, the time budget of its step
// ended, the service stopped it, or it failed. The first three are normal, and a later pass does the work.
func endCause(ctx context.Context, err error) string {
	switch {
	case errors.Is(err, errStale):
		return "lost_race"
	case ctx.Err() == nil || !errors.Is(err, ctx.Err()):
		return "failure"
	case context.Cause(ctx) == errBudget:
		return "time_budget"
	}
	return "stopped"
}

// spare takes bytes of MemoryBudget for work that no request waits on, or fails at once with errNoMemory. Such work
// never waits: the budget serves its waiters in order, so a large reservation at the head of the line would hold up
// every request behind it, also the small ones that fit.
func (s *Service) spare(bytes int64) (release func(), err error) {
	release, ok := s.TryReserve(bytes)
	if !ok {
		s.stats.yieldMemory.n.Add(1)
		return nil, errNoMemory
	}
	return release, nil
}

// spareFor is spare for a step that has no span yet: a skip gets a span with the name step.
func (s *Service) spareFor(ctx context.Context, step string, bytes int64) (func(), error) {
	release, err := s.spare(bytes)
	if err != nil {
		_, end := StartRootSpan(ctx, step)
		did := opCount{reserved: bytes}
		did.end(ctx, end, err)
	}
	return release, err
}

func (s *Service) mergeRun(ctx context.Context, repo Repo, layers []midx.Entry, try bool, did *opCount) error {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return err
	}
	r, err := s.openRun(ctx, prefix, layers)
	if err != nil {
		return err
	}
	need, inputSizes := mergeNeed(layers, r.objects())
	did.reserved = need
	var release func()
	if try {
		if release = s.tryReserveInline(need); release == nil {
			did.skipped = true
			return nil
		}
	} else if release, err = s.spare(need); err != nil {
		return err
	}
	defer release()
	ins, err := s.recordIters(ctx, r)
	if err != nil {
		return err
	}
	if inputSizes {
		zs := make([]*midx.Sizes, len(layers))
		var lg errgroup.Group
		for i, e := range layers {
			lg.Go(func() error { zs[i] = s.sizesWhole(ctx, prefix, e); return nil })
		}
		_ = lg.Wait()
		for i, z := range zs {
			if z != nil {
				ins[i] = midx.WithSizes(ins[i], z)
			}
		}
	}
	l, seen, err := midx.Merge(ctx, ins, r.packs, r.objects(), func(in int, rec midx.Record) (midx.Record, error) {
		if int(rec.Ord) >= len(r.ords[in]) {
			return rec, midx.ErrCorrupt
		}
		rec.Ord = r.ords[in][rec.Ord]
		return rec, nil
	})
	if err != nil {
		return err
	}
	if seen != r.objects() {
		return fmt.Errorf("store: merge read %d records of %d", seen, r.objects())
	}
	ctx, endWrite := s.writePhase(ctx)
	defer endWrite()
	var entry midx.Entry
	var zkey string
	var pg errgroup.Group
	pg.Go(func() (err error) { entry, err = s.putLayer(ctx, repo, prefix, l, r); return })
	pg.Go(func() (err error) { zkey, err = s.sizeObject(ctx, repo, prefix, l.Sizes, l.Objects); return })
	if err := pg.Wait(); err != nil {
		return err
	}
	if entry, err = s.mergedGraph(ctx, repo, prefix, entry, layers); err != nil {
		return err
	}
	entry.Sizes = zkey
	retire := make([]string, 0, len(layers))
	for _, e := range layers {
		if e.Sizes != "" {
			retire = append(retire, e.Sizes)
		}
		if !e.IsIndex() {
			retire = append(retire, e.Key)
		}
		if e.Graph != "" {
			retire = append(retire, e.Graph)
		}
	}
	if err := s.replace(ctx, repo, layers, []midx.Entry{entry}, retire); err != nil {
		return s.discard(ctx, repo, err, entry.Key, entry.Graph, entry.Sizes)
	}
	did.objects = int64(r.objects())
	s.stats.mergeRuns.Add(1)
	s.stats.mergeObjects.Add(did.objects)
	return nil
}

func (s *Service) putLayer(ctx context.Context, repo Repo, prefix string, l midx.Layer, r *run) (midx.Entry, error) {
	key := uniqueKey(l.Key, writeID())
	if _, err := s.st.Create(ctx, prefix+"/"+key, l.Data); err != nil {
		return midx.Entry{}, err
	}
	return midx.Entry{Key: key, Objects: l.Objects, Bytes: r.bytes(), NPacks: len(r.packs), Packs: r.packs, Size: int64(len(l.Data)), Dir: l.Dir, Class: r.layers[0].Class}, nil
}

// recordIters opens the record streams of the layers of a run, from the index of a pack or from a layer file.
func (s *Service) recordIters(ctx context.Context, r *run) ([]midx.Iter, error) {
	out := make([]midx.Iter, len(r.hs))
	for i, h := range r.hs {
		if l, ok := h.rd.(*dirLayer); ok {
			out[i] = midx.NewIter(ctx, l.dir, s.readLayer(h))
			continue
		}
		out[i] = idxRecords{gitpack.NewIdxIter(ctx, h.entry.Objects, s.readLayer(h))}
	}
	return primeIters(out), nil
}

// primeParallel is the most layers whose first records primeIters reads at once.
const primeParallel = 16

// primed is an Iter whose first record a goroutine has read already.
type primed struct {
	midx.Iter
	rec  midx.Record
	ok   bool
	err  error
	used bool
}

func (p *primed) Next() (midx.Record, bool, error) {
	if !p.used {
		p.used = true
		return p.rec, p.ok, p.err
	}
	return p.Iter.Next()
}

// primeIters reads the first record of each iterator at the same time. A merge pulls the first record of every layer
// before it writes a record, and each first pull reads the bucket, so a run of 60 small layers took 60 reads one after
// the other.
func primeIters(ins []midx.Iter) []midx.Iter {
	out := make([]midx.Iter, len(ins))
	var g errgroup.Group
	g.SetLimit(primeParallel)
	for i, it := range ins {
		p := &primed{Iter: it}
		out[i] = p
		g.Go(func() error {
			p.rec, p.ok, p.err = it.Next()
			return nil
		})
	}
	_ = g.Wait()
	return out
}

// packOut is a pack that a compaction wrote, with its index files and its layer.
type packOut struct {
	id      string
	pack    []byte
	idx     []byte
	layer   midx.Layer
	class   string
	objects int
	// graph holds the commits of a metadata pack, for its commit graph.
	graph []midx.Commit
}

// packsAtOnce is the most bytes that conc packs in a row hold, which is what prefetchPacks holds.
func packsAtOnce(packs []midx.Pack, conc int) (most int64) {
	var sum int64
	for i, p := range packs {
		if sum += p.Bytes; i >= conc {
			sum -= packs[i-conc].Bytes
		}
		most = max(most, sum)
	}
	return most
}

func (s *Service) compactRun(ctx context.Context, repo Repo, layers []midx.Entry, conc int, did *opCount) error {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return err
	}
	r, err := s.openRun(ctx, prefix, layers)
	if err != nil {
		return err
	}
	total := r.bytes()
	if total > CompactMaxBytes {
		return fmt.Errorf("store: compaction of %d bytes is over the limit", total)
	}
	recs := int64(midx.RecordSize) * int64(r.objects())
	fixed := total + recs + max(2*recs, iterBytes(len(layers), r.objects())) + 2*sizeBytes*int64(r.objects()) + 4<<20 + 3*graphBytes(layers)
	class := layers[0].Class
	splitMore := 2*total + splitEntryBytes*int64(r.objects()) + 2*gitpack.MaxObjectBytes
	var release func()
	var split bool
	// Fewer packs read at once need less memory, so a compaction still runs while requests hold a large part of it.
	for conc = max(conc, 1); ; conc /= 2 {
		need := fixed + 2*packsAtOnce(r.packs, conc)
		if split = class != midx.ClassBlob && need+splitMore <= MemoryBudget/2; split {
			need += splitMore
		}
		did.reserved = need
		var ok bool
		if release, ok = s.TryReserve(need); ok {
			break
		}
		if conc == 1 {
			s.stats.yieldMemory.n.Add(1)
			return errNoMemory
		}
	}
	defer release()
	var outs []packOut
	if split {
		outs, err = s.splitPacks(ctx, repo, prefix, r, conc)
	}
	if !split || errors.Is(err, errInflated) || errors.Is(err, errUnproven) {
		var o packOut
		if o, err = s.copyPacks(ctx, prefix, r, class, conc); err == nil {
			outs = []packOut{o}
		}
	}
	if err != nil {
		return err
	}
	ctx, endWrite := s.writePhase(ctx)
	defer endWrite()
	entries, err := s.writeOuts(ctx, repo, prefix, outs, layers)
	if err != nil {
		return err
	}
	var bytes int64
	objects := 0
	for _, o := range outs {
		bytes += int64(len(o.pack))
		objects += o.objects
	}
	retire, err := s.retiredByCompaction(ctx, repo, prefix, r)
	if err != nil {
		return err
	}
	if err := s.replace(ctx, repo, layers, entries, retire); err != nil {
		var keys []string
		for _, e := range entries {
			keys = append(keys, entryKeys(e)...)
		}
		return s.discard(ctx, repo, err, keys...)
	}
	did.bytes, did.objects = bytes, int64(objects)
	s.stats.compactRuns.Add(1)
	s.stats.compactBytes.Add(bytes)
	s.stats.compactObjects.Add(int64(objects))
	return nil
}

// writeOuts uploads the packs of outs with their index files and returns their layer entries. A metadata pack
// without its own graph gets the union of the graphs of layers.
func (s *Service) writeOuts(ctx context.Context, repo Repo, prefix string, outs []packOut, layers []midx.Entry) ([]midx.Entry, error) {
	var entries []midx.Entry
	for _, o := range outs {
		wid := writeID()
		pk := midx.Pack{ID: o.id, Bytes: int64(len(o.pack)), Key: uniqueKey(o.id+".pack", wid), Idx: uniqueKey(o.id+".idx", wid)}
		layerKey := uniqueKey(o.layer.Key, wid)
		for key, data := range map[string][]byte{pk.Key: o.pack, pk.Idx: o.idx, layerKey: o.layer.Data} {
			if _, err := s.st.Create(ctx, prefix+"/"+key, data); err != nil {
				return entries, err
			}
		}
		entry := midx.Entry{Key: layerKey, Objects: o.layer.Objects, Bytes: int64(len(o.pack)), NPacks: 1, Packs: []midx.Pack{pk}, Size: int64(len(o.layer.Data)), Dir: o.layer.Dir, Class: o.class}
		var err error
		if vals, verr := layerSizes(o.layer, o.pack); verr == nil {
			if entry.Sizes, err = s.sizeObject(ctx, repo, prefix, midx.BuildSizes(vals), len(vals)); err != nil {
				return entries, err
			}
		}
		switch {
		case o.graph != nil:
			entry, err = s.withGraph(ctx, repo, prefix, "", entry, o.graph)
		case o.class != midx.ClassBlob:
			entry, err = s.mergedGraph(ctx, repo, prefix, entry, layers)
		}
		if err != nil {
			return entries, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// finishPack seals the entries of a pack body, copied from sources, into a pack of count entries and its layer.
func (s *Service) finishPack(ctx context.Context, body []byte, count int, class string, ins []midx.Iter, objects int, remap func(int, midx.Record) (midx.Record, error)) (packOut, int, error) {
	if int64(len(body)) > midx.MaxOffset {
		return packOut{}, 0, errors.New("store: compacted pack is too large")
	}
	copy(body, "PACK")
	binary.BigEndian.PutUint32(body[4:], 2)
	binary.BigEndian.PutUint32(body[8:], uint32(count))
	sum := sha1.Sum(body)
	body = append(body, sum[:]...)
	idSum := sha256.Sum256(body)
	id := hex.EncodeToString(idSum[:])
	l, seen, err := midx.Merge(ctx, ins, []midx.Pack{midx.Pack{ID: id, Bytes: int64(len(body))}.Keyed()}, objects, remap)
	if err != nil {
		return packOut{}, 0, err
	}
	idx, err := legacyIndex(ctx, l, sum)
	if err != nil {
		return packOut{}, 0, err
	}
	return packOut{id: id, pack: body, idx: idx, layer: l, class: class, objects: count}, seen, nil
}

// copyPacks copies the entries of the packs of r, in order and unchanged, into one pack of the class.
func (s *Service) copyPacks(ctx context.Context, prefix string, r *run, class string, conc int) (packOut, error) {
	out := make([]byte, 12, r.bytes()+16)
	shift := make([]int64, len(r.packs))
	count := 0
	fetch, stop := s.prefetchPacks(ctx, prefix, r.packs, conc)
	defer stop()
	for u, p := range r.packs {
		data, err := fetch(u)
		if err != nil {
			return packOut{}, err
		}
		n, err := packEntries(data, p.Bytes)
		if err != nil {
			return packOut{}, fmt.Errorf("store: pack %s: %w", p.ID, err)
		}
		shift[u] = int64(len(out) - 12)
		out = append(out, data[12:len(data)-20]...)
		count += n
	}
	ins, err := s.recordIters(ctx, r)
	if err != nil {
		return packOut{}, err
	}
	o, seen, err := s.finishPack(ctx, out, count, class, ins, r.objects(), func(in int, rec midx.Record) (midx.Record, error) {
		if int(rec.Ord) >= len(r.ords[in]) || rec.Off < 12 {
			return rec, midx.ErrCorrupt
		}
		off := int64(rec.Off) + shift[r.ords[in][rec.Ord]]
		if off >= int64(len(out)) {
			return rec, midx.ErrCorrupt
		}
		return midx.Record{SHA: rec.SHA, Off: uint32(off)}, nil
	})
	if err == nil && seen != r.objects() {
		err = fmt.Errorf("store: compaction read %d records of %d", seen, r.objects())
	}
	return o, err
}

// legacyIndex writes the v2 index of a compacted pack from its layer, so a release that reads packs by their own index
// can read the pack. The index names each object once, at its first copy, and its CRC fields are zero, which that
// release does not check.
func legacyIndex(ctx context.Context, l midx.Layer, packSum [20]byte) ([]byte, error) {
	d, err := midx.Parse(l.Data[len(l.Data)-l.Dir:], int64(len(l.Data)))
	if err != nil {
		return nil, err
	}
	it := midx.NewIter(ctx, d, func(_ context.Context, off, n int64) ([]byte, error) { return l.Data[off : off+n], nil })
	entries := make([]gitpack.IdxEntry, 0, l.Objects)
	for {
		r, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return gitpack.BuildIdx(entries, packSum), nil
		}
		entries = append(entries, gitpack.IdxEntry{Name: r.SHA, Off: r.Off})
	}
}

// retiredByCompaction lists the files that a compaction frees: the layers, and the packs that no other layer holds.
func (s *Service) retiredByCompaction(ctx context.Context, repo Repo, prefix string, r *run) ([]string, error) {
	m, _, err := s.loadManifest(ctx, repo)
	if err != nil {
		return nil, err
	}
	inRun := map[string]bool{}
	var out []string
	for _, e := range r.layers {
		inRun[e.Key] = true
		if !e.IsIndex() {
			out = append(out, e.Key)
		}
		if e.Graph != "" {
			out = append(out, e.Graph)
		}
		if e.Sizes != "" {
			out = append(out, e.Sizes)
		}
	}
	var rest []midx.Entry
	for _, e := range m.Layers {
		if !inRun[e.Key] {
			rest = append(rest, e)
		}
	}
	held, err := s.heldPacks(ctx, prefix, rest)
	if err != nil {
		return nil, err
	}
	for _, p := range r.packs {
		if _, live := held[p.FileKey()]; !live {
			out = append(out, p.FileKey(), p.IdxKey())
		}
	}
	return out, nil
}

// heldPacks lists the packs of layers by the key of the pack file.
func (s *Service) heldPacks(ctx context.Context, prefix string, layers []midx.Entry) (map[string]midx.Pack, error) {
	held := map[string]midx.Pack{}
	for _, e := range layers {
		h, err := s.layer(ctx, prefix, e)
		if err != nil {
			return nil, err
		}
		for _, p := range h.packs {
			held[p.FileKey()] = p
		}
	}
	return held, nil
}

// packEntries checks a stored pack and returns its number of entries.
func packEntries(data []byte, size int64) (int, error) {
	if int64(len(data)) != size || len(data) < 32 || string(data[:4]) != "PACK" {
		return 0, gitpack.ErrCorrupt
	}
	if v := binary.BigEndian.Uint32(data[4:8]); v != 2 && v != 3 {
		return 0, gitpack.ErrCorrupt
	}
	sum := sha1.Sum(data[:len(data)-20])
	if string(sum[:]) != string(data[len(data)-20:]) {
		return 0, gitpack.ErrCorrupt
	}
	return int(binary.BigEndian.Uint32(data[8:12])), nil
}
