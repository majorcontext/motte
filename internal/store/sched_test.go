package store_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

func retireManyFiles(t *testing.T, w *world) {
	t.Helper()
	landChain(t, w, 16)
	for range 6 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	w.clock.Advance(grace + time.Minute)
}

func TestACollectionSliceDeletesAtMostItsFileBudgetAndTheRestWaitsForTheNextPass(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	b := store.DefaultBudgets()
	b.Collect.Files = 10
	total := int64(0)
	for pass := 0; ; pass++ {
		before := w.svc.MaintStats().Deleted
		res, err := w.svc.MaintainWithin(t.Context(), repo, b)
		if err != nil {
			t.Fatal(err)
		}
		got := w.svc.MaintStats().Deleted - before
		if got > 10 {
			t.Fatalf("pass %d deleted %d files with a budget of 10", pass, got)
		}
		total += got
		if !res.Yielded {
			break
		}
		if pass > 1000 {
			t.Fatal("collection never finished")
		}
	}
	if total <= 10 {
		t.Fatalf("deleted %d files in all, want more than one slice: the test holds no retired files", total)
	}
}

func TestACompactionRunStaysWithinItsByteBudget(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		bytes int64
		runs  int64
	}{{800, 0}, {2000, 1}} {
		w := newWorld(t)
		landChain(t, w, 40)
		b := store.DefaultBudgets()
		b.Compact.Bytes = c.bytes
		if _, err := w.svc.MaintainWithin(t.Context(), repo, b); err != nil {
			t.Fatal(err)
		}
		if st := w.svc.MaintStats(); st.CompactRuns != c.runs || st.CompactBytes > c.bytes {
			t.Fatalf("budget %d: %d runs wrote %d bytes, want %d runs of at most the budget", c.bytes, st.CompactRuns, st.CompactBytes, c.runs)
		}
	}
}

type packGate struct {
	bucket.Store
	armed   atomic.Bool
	holdOn  atomic.Bool
	failOn  atomic.Bool
	hold    chan struct{}
	entered chan struct{}
	reading chan struct{}
}

func (g *packGate) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if g.hold != nil && g.holdOn.Load() {
		select {
		case g.entered <- struct{}{}:
		default:
		}
		<-g.hold
	}
	if g.failOn.Load() {
		return false, errors.New("bucket write failed")
	}
	return g.Store.Create(ctx, key, data)
}

func (g *packGate) block(ctx context.Context, key string) error {
	if g.armed.Load() && strings.HasSuffix(key, ".pack") {
		select {
		case g.reading <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (g *packGate) Get(ctx context.Context, key string) ([]byte, error) {
	if err := g.block(ctx, key); err != nil {
		return nil, err
	}
	return g.Store.Get(ctx, key)
}

func (g *packGate) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := g.block(ctx, key); err != nil {
		return nil, err
	}
	return g.Store.GetRange(ctx, key, off, n)
}

func TestAStepThatPassesItsTimeBudgetYieldsWithoutFailureAndTheNextRunIsSmaller(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 40)
	gate := &packGate{Store: w.spy, reading: make(chan struct{}, 1)}
	svc := newService(w, gate)
	before, err := store.LayerCount(svc, repo)
	if err != nil {
		t.Fatal(err)
	}
	b := store.DefaultBudgets()
	gate.armed.Store(true)
	trap := w.clock.Trap().AfterFunc()
	type out struct {
		res store.Result
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := svc.MaintainWithin(t.Context(), repo, b)
		done <- out{res, err}
	}()
	call := trap.MustWait(t.Context())
	call.MustRelease(t.Context())
	trap.Close()
	<-gate.reading
	w.clock.Advance(b.Compact.Time).MustWait(t.Context())
	got := <-done
	if got.err != nil || !got.res.Yielded {
		t.Fatalf("result %+v, error %v: a step that passes its time budget yields", got.res, got.err)
	}
	if after, _ := store.LayerCount(svc, repo); after != before {
		t.Fatalf("layers %d before and %d after a step that was cut off", before, after)
	}
	if f := svc.MaintStats().Failures; f != 0 {
		t.Fatalf("%d failures for a budget stop", f)
	}
	if lvl := store.ShrinkLevel(svc, repo); lvl != 1 {
		t.Fatalf("shrink level %d after one cut-off, want 1", lvl)
	}
	gate.armed.Store(false)
	if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
		t.Fatal(err)
	}
	if lvl := store.ShrinkLevel(svc, repo); lvl != 0 {
		t.Fatalf("shrink level %d after a step that finished, want 0", lvl)
	}
}

func TestAShrunkBudgetHalvesBytesAndObjectsAndKeepsAFloor(t *testing.T) {
	t.Parallel()
	b := store.Budget{Time: time.Second, Bytes: 64 << 20, Objects: 1 << 20, Files: 100}
	if got := store.ShrinkBudget(b, 2); got.Bytes != 16<<20 || got.Objects != 1<<18 || got.Time != time.Second || got.Files != 25 {
		t.Fatalf("level 2: %+v", got)
	}
	if got := store.ShrinkBudget(b, 30); got.Bytes < 1<<20 || got.Objects < 1<<14 || got.Files != 1 {
		t.Fatalf("level 30 went under the floor: %+v", got)
	}
}

func TestACutBudgetDoesNotRetryAtTheSameBoundBeforeItsBackoffEnds(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	store.ShrinkCut(w.svc, repo)
	if !store.ShrinkIdle(w.svc, repo) || store.ShrinkLevel(w.svc, repo) != 1 {
		t.Fatalf("a step that found no run at a shrunk bound grew its budget before the backoff ended: level %d", store.ShrinkLevel(w.svc, repo))
	}
	w.clock.Advance(31 * time.Second)
	store.ShrinkIdle(w.svc, repo)
	if store.ShrinkLevel(w.svc, repo) != 0 {
		t.Fatalf("level %d after the backoff, want 0", store.ShrinkLevel(w.svc, repo))
	}
	store.ShrinkCut(w.svc, repo)
	store.ShrinkCut(w.svc, repo)
	w.clock.Advance(31 * time.Second)
	store.ShrinkIdle(w.svc, repo)
	if store.ShrinkLevel(w.svc, repo) != 2 {
		t.Fatalf("level %d: the second cut must wait longer than the first", store.ShrinkLevel(w.svc, repo))
	}
	store.ShrinkCut(w.svc, repo)
	w.clock.Advance(241 * time.Second)
	store.ShrinkIdle(w.svc, repo)
	store.ShrinkIdle(w.svc, repo)
	if store.ShrinkLevel(w.svc, repo) != 2 {
		t.Fatalf("level %d: a growth must start the wait again, after a wait that the cuts so far doubled", store.ShrinkLevel(w.svc, repo))
	}
	store.ForgetRepo(w.svc, repo)
	if store.ShrinkLevel(w.svc, repo) != 0 {
		t.Fatal("forgetting a repository kept its shrink state")
	}
}

func TestACutDuringTheWritesLetsTheStepFinishAndLeavesNoOrphan(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 40)
	gate := &packGate{Store: w.spy, hold: make(chan struct{}), entered: make(chan struct{}, 1)}
	svc := newService(w, gate)
	b := store.DefaultBudgets()
	gate.holdOn.Store(true)
	trap := w.clock.Trap().AfterFunc()
	type out struct {
		res store.Result
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := svc.MaintainWithin(t.Context(), repo, b)
		done <- out{res, err}
	}()
	call := trap.MustWait(t.Context())
	call.MustRelease(t.Context())
	trap.Close()
	<-gate.entered
	w.clock.Advance(b.Compact.Time).MustWait(t.Context())
	gate.holdOn.Store(false)
	close(gate.hold)
	got := <-done
	if got.err != nil || !got.res.Yielded {
		t.Fatalf("result %+v, error %v: a step cut during its writes finishes and reports the yield", got.res, got.err)
	}
	if svc.MaintStats().CompactRuns == 0 {
		t.Fatal("the step that was cut during its writes did not commit")
	}
	if st := svc.MaintStats(); st.Failures != 0 || st.YieldTime == 0 {
		t.Fatalf("failures %d, time yields %d", st.Failures, st.YieldTime)
	}
}

func TestAWriteThatFailsAfterTheCutIsAFailureAndDoesNotShrinkTheNextStep(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 40)
	gate := &packGate{Store: w.spy, hold: make(chan struct{}), entered: make(chan struct{}, 1)}
	svc := newService(w, gate)
	b := store.DefaultBudgets()
	gate.holdOn.Store(true)
	trap := w.clock.Trap().AfterFunc()
	done := make(chan error, 1)
	go func() {
		_, err := svc.MaintainWithin(t.Context(), repo, b)
		done <- err
	}()
	call := trap.MustWait(t.Context())
	call.MustRelease(t.Context())
	trap.Close()
	<-gate.entered
	w.clock.Advance(b.Compact.Time).MustWait(t.Context())
	gate.failOn.Store(true)
	close(gate.hold)
	if err := <-done; err == nil {
		t.Fatal("a failed write after the cut was not reported")
	}
	if lvl, f := store.ShrinkLevel(svc, repo), svc.MaintStats().Failures; lvl != 0 || f != 1 {
		t.Fatalf("shrink level %d and %d failures, want 0 and 1: a failed write is not a budget cut", lvl, f)
	}
}

func TestAStepAtItsFloorWaitsForTheBackoffInsteadOfTimingOutOnEveryPass(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 8 {
		store.ShrinkCut(w.svc, repo)
	}
	if !store.ShrinkHeld(w.svc, repo) {
		t.Fatal("a step cut at its floor was not held for the backoff")
	}
	w.clock.Advance(time.Hour + time.Second)
	if store.ShrinkHeld(w.svc, repo) {
		t.Fatal("the step was still held after the backoff")
	}
}

type latePack struct {
	bucket.Store
	wait time.Duration
}

func (b latePack) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") {
		time.Sleep(b.wait) //lint:allow wallclock the only caller runs inside synctest.Test
	}
	return b.Store.Get(ctx, key)
}

func TestACompactionReadsItsPacksInParallelWithinItsConcurrencyBudget(t *testing.T) {
	t.Parallel()
	took := map[int]time.Duration{}
	for _, conc := range []int{1, 4} {
		synctest.Test(t, func(t *testing.T) {
			w := newWorld(t)
			landChain(t, w, 24)
			svc := newService(w, latePack{Store: w.spy, wait: 20 * time.Millisecond})
			b := store.DefaultBudgets()
			b.Compact.Conc = conc
			start := time.Now()
			if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
				t.Fatal(err)
			}
			took[conc] = time.Since(start)
			if svc.MaintStats().CompactRuns == 0 {
				t.Fatal("no compaction ran")
			}
		})
	}
	if took[1] < 3*took[4] {
		t.Fatalf("1 read at a time took %v and 4 took %v: reading the packs of a run one after the other is the cost", took[1], took[4])
	}
}

func TestTheTailCompactionLeavesFewSmallPacksBecauseMergesNeverBuildALayerAboveItsCap(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 70)
	if before := store.SmallPacks(w.svc, repo); before < 70 {
		t.Fatalf("%d small packs of 70 lands", before)
	}
	if !w.svc.CompactTailForTest(repo) {
		t.Fatal("nothing was compacted")
	}
	if after := store.SmallPacks(w.svc, repo); after >= 16 {
		t.Fatalf("%d small packs after one tail job: a layer of more than 32 packs blocks the packs that come after it", after)
	}
}

func legacyLayers(t *testing.T) *world {
	t.Helper()
	w := newWorld(t)
	store.SetMergePacks(w.svc, 0)
	landChain(t, w, 40)
	store.SetMergePacks(w.svc, 32)
	return w
}

func TestAMaintenanceStepCompactsALayerThatAnOlderReleaseBuiltAboveItsPackBudgetAlone(t *testing.T) {
	t.Parallel()
	w := legacyLayers(t)
	b := store.DefaultBudgets()
	b.Compact.Packs = 16
	if _, err := w.svc.MaintainWithin(t.Context(), repo, b); err != nil {
		t.Fatal(err)
	}
	if left := store.SmallPacks(w.svc, repo); left >= 16 {
		t.Fatalf("%d small packs left: a layer above the budget of 16 packs must be compacted alone", left)
	}
}

type heldPacks struct {
	bucket.Store
	hold    chan struct{}
	entered chan struct{}
}

func (g *heldPacks) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") {
		select {
		case g.entered <- struct{}{}:
		default:
		}
		select {
		case <-g.hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.Store.Get(ctx, key)
}

func TestTheStepOfALayerAboveItsPackBudgetGetsMoreTimeThanTheBudget(t *testing.T) {
	t.Parallel()
	w := legacyLayers(t)
	w.svc.CompactTailForTest(repo)
	gate := &heldPacks{Store: w.spy, hold: make(chan struct{}), entered: make(chan struct{}, 1)}
	svc := newService(w, gate)
	b := store.DefaultBudgets()
	b.Compact.Packs, b.Compact.Time = 16, time.Second
	trap := w.clock.Trap().AfterFunc()
	done := make(chan error, 1)
	go func() {
		_, err := svc.MaintainWithin(t.Context(), repo, b)
		done <- err
	}()
	call := trap.MustWait(t.Context())
	call.MustRelease(t.Context())
	trap.Close()
	<-gate.entered
	w.clock.Advance(2 * time.Second).MustWait(t.Context())
	close(gate.hold)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := svc.MaintStats(); st.YieldTime != 0 || st.CompactRuns == 0 {
		t.Fatalf("time yields %d and %d compactions: a layer above the pack budget must not be cut by a time budget of 1 s", st.YieldTime, st.CompactRuns)
	}
}

type listGate struct {
	bucket.Store
	entered chan struct{}
}

func (g *listGate) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	select {
	case g.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAPruneThatIsCutCountsAsAYieldButDoesNotAskForAnotherPassAtOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 5)
	gate := &listGate{Store: w.spy, entered: make(chan struct{}, 1)}
	svc := newService(w, gate)
	b := store.DefaultBudgets()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	trap := w.clock.Trap().AfterFunc()
	released := make(chan struct{})
	go func() {
		defer close(released)
		for {
			call, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			call.MustRelease(t.Context())
		}
	}()
	done := make(chan store.Result, 1)
	go func() {
		res, err := svc.MaintainWithin(t.Context(), repo, b)
		if err != nil {
			t.Error(err)
		}
		done <- res
	}()
	<-gate.entered
	stop()
	<-released
	trap.Close()
	w.clock.Advance(b.Prune.Time).MustWait(t.Context())
	res := <-done
	if res.Yielded || svc.MaintStats().YieldPrune != 1 {
		t.Fatalf("yielded %v and %d prune cuts, want the cut counted and no request for another pass", res.Yielded, svc.MaintStats().YieldPrune)
	}
}

func TestTheOldestFilePastTheGraceIsReportedUntilCollectionDeletesIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	b := store.DefaultBudgets()
	b.Collect.Files = 10
	if _, err := w.svc.MaintainWithin(t.Context(), repo, b); err != nil {
		t.Fatal(err)
	}
	if age := w.svc.MaintStats().OldestDue; age < grace {
		t.Fatalf("oldest due age %v after a pass that left files to delete, want at least the grace %v", age, grace)
	}
	for range 1000 {
		res, err := w.svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets())
		if err != nil {
			t.Fatal(err)
		}
		if !res.Yielded {
			break
		}
	}
	if age := w.svc.MaintStats().OldestDue; age != 0 {
		t.Fatalf("oldest due age %v after every file was deleted, want 0", age)
	}
}

func TestAFileThatAnotherCollectorHoldsStaysInTheReportOfTheOldestFilePastTheGrace(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	now := w.clock.Now()
	held, err := w.meta.RetiredFiles(t.Context(), repo.String(), now.Add(-grace), now.Add(time.Hour), 1000)
	if err != nil || len(held) == 0 {
		t.Fatalf("%d retired files past the grace, error %v", len(held), err)
	}
	keys := make([]string, len(held))
	for i, r := range held {
		keys[i] = r.Key
	}
	if _, err := w.meta.BeginDelete(t.Context(), repo.String(), keys, now, now.Add(-10*time.Minute), now.Add(-grace)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if age := w.svc.MaintStats().OldestDue; age < grace {
		t.Fatalf("oldest due age %v while another collector holds every due file, want at least the grace", age)
	}
}

type recordedLogs struct {
	mu   sync.Mutex
	logs []slog.Record
}

func (r *recordedLogs) Enabled(context.Context, slog.Level) bool { return true }
func (r *recordedLogs) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *recordedLogs) WithGroup(string) slog.Handler            { return r }
func (r *recordedLogs) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, rec)
	return nil
}

func (r *recordedLogs) files() (out []int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.logs {
		if rec.Message != "deleted retired files that were past the grace" {
			continue
		}
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == "files" {
				out = append(out, a.Value.Int64())
			}
			return true
		})
	}
	return out
}

func TestTheReportOfFilesPastTheGraceWaitsForASliceThatDeletesAndCountsItsFiles(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	logs := &recordedLogs{}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithLogger(slog.New(logs)))
	now := w.clock.Now()
	due, err := w.meta.RetiredFiles(t.Context(), repo.String(), now.Add(-grace), now.Add(time.Hour), 1000)
	if err != nil || len(due) == 0 {
		t.Fatalf("%d due files, error %v", len(due), err)
	}
	keys := make([]string, len(due))
	for i, r := range due {
		keys[i] = r.Key
	}
	if _, err := w.meta.BeginDelete(t.Context(), repo.String(), keys, now, now.Add(-10*time.Minute), now.Add(-grace)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if got := logs.files(); len(got) != 0 {
		t.Fatalf("reported %v files while another collector held every file", got)
	}
	w.clock.Advance(11 * time.Minute)
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if got := logs.files(); len(got) != 1 || got[0] == 0 {
		t.Fatalf("reports %v, want one report with the files of the slice", got)
	}
}

type failingDue struct {
	*sqlite.Store
	fail atomic.Bool
}

func (f *failingDue) RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]meta.Retired, error) {
	if f.fail.Load() && limit == 1 {
		return nil, errors.New("metadata store down")
	}
	return f.Store.RetiredFiles(ctx, repo, retiredBefore, staleBefore, limit)
}

func TestAFailedReadOfTheDueFilesKeepsTheLastReportOfTheOldestFile(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	db := &failingDue{Store: w.meta}
	svc := store.New(w.spy, db, store.WithClock(w.clock), store.WithGrace(grace))
	b := store.DefaultBudgets()
	b.Collect.Files = 10
	if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
		t.Fatal(err)
	}
	before := svc.MaintStats().OldestDue
	if before < grace {
		t.Fatalf("oldest due age %v, want at least the grace", before)
	}
	db.fail.Store(true)
	_, _ = svc.MaintainWithin(t.Context(), repo, b)
	if got := svc.MaintStats().OldestDue; got < grace {
		t.Fatalf("oldest due age %v after a failed read, want the last known age of at least the grace", got)
	}
}

type slowVersions struct {
	bucket.Store
	clock quartz.Clock
	wait  time.Duration
}

func (b slowVersions) Version(ctx context.Context, key string) (string, error) {
	t := b.clock.NewTimer(b.wait)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return b.Store.Version(ctx, key)
}

func TestCollectionOnABucketWhereTwoVersionReadsPassTheBudgetStillDeletesFilesOneByOne(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	svc := newService(w, slowVersions{Store: w.spy, clock: w.clock, wait: 2600 * time.Millisecond})
	trap := w.clock.Trap().NewTimer()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	driven := make(chan struct{})
	go func() {
		defer close(driven)
		for {
			call, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			call.MustRelease(t.Context())
			w.clock.AdvanceNext()
		}
	}()
	for pass := range 16 {
		b := store.DefaultBudgets()
		b.Collect.Files = 128
		if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
			t.Fatal(err)
		}
		if svc.MaintStats().Deleted > 0 {
			stop()
			<-driven
			trap.Close()
			return
		}
		_ = pass
	}
	stop()
	<-driven
	trap.Close()
	t.Fatal("no file was deleted in 16 passes: with 2.6 s for a version read only a slice of one file ends inside the budget of 5 s, and the retries did not shrink the slice that far")
}

type failingDelete struct {
	bucket.Store
	fail atomic.Bool
}

func (b *failingDelete) Delete(ctx context.Context, key, version string) error {
	if b.fail.Load() {
		return errors.New("bucket down")
	}
	return b.Store.Delete(ctx, key, version)
}

func TestTheReportOfDeletedFilesWaitsForARealDeletionAfterASliceThatFailed(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	logs := &recordedLogs{}
	gate := &failingDelete{Store: w.spy}
	gate.fail.Store(true)
	svc := store.New(gate, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithLogger(slog.New(logs)))
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err == nil {
		t.Fatal("a failed delete was not reported")
	}
	if got := logs.files(); len(got) != 0 {
		t.Fatalf("reported %v deleted files after a slice that deleted nothing", got)
	}
	gate.fail.Store(false)
	w.clock.Advance(11 * time.Minute)
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if got := logs.files(); len(got) == 0 || got[0] == 0 {
		t.Fatalf("reports %v, want a report with the files that were deleted", got)
	}
}

func TestTheReportOfDeletedFilesIgnoresFilesThatWereAlreadyGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	retireManyFiles(t, w)
	now := w.clock.Now()
	due, err := w.meta.RetiredFiles(t.Context(), repo.String(), now.Add(-grace), now.Add(time.Hour), 4096)
	if err != nil || len(due) == 0 {
		t.Fatalf("%d due files, error %v", len(due), err)
	}
	prefix := "repos/native/" + b64("repo_x") + "/"
	for _, r := range due {
		if v, err := w.mem.Version(t.Context(), prefix+r.Key); err == nil {
			_ = w.mem.Delete(t.Context(), prefix+r.Key, v)
		}
	}
	logs := &recordedLogs{}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithLogger(slog.New(logs)))
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if got := logs.files(); len(got) != 0 {
		t.Fatalf("reported %v deleted files for files that were gone already", got)
	}
}

func TestTheTailCompactionJobIsCutAtItsTimeBudgetBeforeItsWrites(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 40)
	gate := &heldPacks{Store: w.spy, hold: make(chan struct{}), entered: make(chan struct{}, 1)}
	svc := newService(w, gate)
	trap := w.clock.Trap().AfterFunc()
	done := make(chan bool, 1)
	go func() { done <- svc.CompactTailForTest(repo) }()
	call := trap.MustWait(t.Context())
	call.MustRelease(t.Context())
	trap.Close()
	<-gate.entered
	w.clock.Advance(10 * time.Second).MustWait(t.Context())
	if did := <-done; did {
		t.Fatal("a job that its budget cut before its writes reports a compaction")
	}
	if st := svc.MaintStats(); st.CompactRuns != 0 {
		t.Fatalf("%d compactions after a job that was cut", st.CompactRuns)
	}
}

type slowRanges struct {
	bucket.Store
	clock quartz.Clock
	wait  time.Duration
}

func (b slowRanges) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	t := b.clock.NewTimer(b.wait)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func (r *recordedLogs) count(level slog.Level) (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.logs {
		if rec.Level >= level {
			n++
		}
	}
	return n
}

func TestAPruneThatIsCutResumesWhereItStoppedAndLogsNoWarningForTheWalksItLeaves(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	const walks = 80
	for i := range walks {
		if err := store.PutKeptWalk(w.svc, repo, fmt.Sprintf("w%03d", i), w.clock.Now().Add(-time.Duration(i)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	logs := &recordedLogs{}
	svc := store.New(slowRanges{Store: w.spy, clock: w.clock, wait: 700 * time.Millisecond}, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithLogger(slog.New(logs)))
	trap := w.clock.Trap().NewTimer()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	driven := make(chan struct{})
	go func() {
		defer close(driven)
		for {
			call, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			call.MustRelease(t.Context())
			if d, ok := w.clock.Peek(); ok {
				w.clock.Advance(d).MustWait(t.Context())
			}
		}
	}()
	prefix := "repos/native/" + b64("repo_x") + "/walks/"
	left := walks
	for pass := 0; pass < 80 && (left > 32 || svc.MaintStats().KeptWalksLastCycle == 0); pass++ {
		if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
			t.Fatal(err)
		}
		names, err := w.spy.List(t.Context(), prefix, "", 1000)
		if err != nil {
			t.Fatal(err)
		}
		left = len(names)
	}
	stop()
	<-driven
	trap.Close()
	if left != 32 {
		t.Fatalf("%d kept walks left after 80 passes of a prune that reads 4 headers inside its budget, none ending at the instant of the cut, want 32: a prune that starts again at the first name never reaches the others", left)
	}
	if n := logs.count(slog.LevelWarn); n != 0 {
		t.Fatalf("%d warnings for walks that a cut prune left", n)
	}
	if st := svc.MaintStats(); st.KeptWalksLastCycle != walks || st.WalksPruned != walks-32 || st.YieldPrune == 0 {
		t.Fatalf("last cycle %d walks, %d pruned, %d cuts: want %d, %d and some cuts", st.KeptWalksLastCycle, st.WalksPruned, st.YieldPrune, walks, walks-32)
	}
}

func TestAPruneWhoseHeaderReadPassesTheBudgetStillMovesPastTheNameAndDeletesNothingUnread(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for i := range 8 {
		if err := store.PutKeptWalk(w.svc, repo, fmt.Sprintf("w%03d", i), w.clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	svc := store.New(slowRanges{Store: w.spy, clock: w.clock, wait: 4 * time.Second}, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	trap := w.clock.Trap().NewTimer()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	driven := make(chan struct{})
	go func() {
		defer close(driven)
		for {
			call, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			call.MustRelease(t.Context())
			if d, ok := w.clock.Peek(); ok {
				w.clock.Advance(d).MustWait(t.Context())
			}
		}
	}()
	moved, started := false, false
	for pass := range 24 {
		if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
			t.Fatal(err)
		}
		if after, _ := store.PruneCursor(svc, repo); pass == 0 && after != "" {
			t.Fatalf("the cursor moved to %q after one cut: a name is skipped only at the second cut in a row", after)
		}
		if _, saved := store.PruneCursor(svc, repo); saved {
			started = true
		} else if started {
			moved = true
			break
		}
	}
	stop()
	<-driven
	trap.Close()
	names, err := w.spy.List(t.Context(), "repos/native/"+b64("repo_x")+"/walks/", "", 100)
	if err != nil || len(names) != 8 || !moved {
		t.Fatalf("%d walks left (error %v) and the cycle ended: %v; want 8 walks and a cycle that ended: a header read of 4 s against a budget of 3 s pinned the cursor", len(names), err, moved)
	}
}

type keptLists struct {
	bucket.Store
	clock *quartz.Mock
	n     atomic.Int64
}

func (b *keptLists) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if strings.HasSuffix(prefix, "/walks/") || strings.HasSuffix(prefix, "/trees/") {
		b.n.Add(1)
		b.clock.Advance(time.Second).MustWait(ctx)
	}
	return b.Store.List(ctx, prefix, after, limit)
}

func TestMaintenanceReadsTheKeptObjectsAgainOnlyAnHourAfterACompletePrune(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	lists := &keptLists{Store: w.spy, clock: w.clock}
	svc := store.New(lists, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	pass := func(want int64) {
		t.Helper()
		if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
			t.Fatal(err)
		}
		if got := lists.n.Load(); got != want {
			t.Fatalf("%d lists of kept objects, want %d", got, want)
		}
	}
	pass(2)
	w.clock.Advance(time.Hour - 2*time.Second).MustWait(t.Context())
	pass(2)
	w.clock.Advance(2 * time.Second).MustWait(t.Context())
	pass(4)
}

type slowOps struct {
	bucket.Store
	clock         quartz.Clock
	header, probe time.Duration
}

func (b slowOps) after(ctx context.Context, d time.Duration) error {
	t := b.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b slowOps) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := b.after(ctx, b.header); err != nil {
		return nil, err
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func (b slowOps) Version(ctx context.Context, key string) (string, error) {
	if err := b.after(ctx, b.probe); err != nil {
		return "", err
	}
	return b.Store.Version(ctx, key)
}

func TestAPruneDoesTheDeleteThatItsBudgetCutBeforeItReadsAnotherHeader(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	const walks = 6
	for i := range walks {
		if err := store.PutKeptWalk(w.svc, repo, fmt.Sprintf("w%03d", i), w.clock.Now().Add(-8*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	svc := store.New(slowOps{Store: w.spy, clock: w.clock, header: 2 * time.Second, probe: 1500 * time.Millisecond}, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	trap := w.clock.Trap().NewTimer()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	driven := make(chan struct{})
	go func() {
		defer close(driven)
		for {
			call, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			call.MustRelease(t.Context())
			if d, ok := w.clock.Peek(); ok {
				w.clock.Advance(d).MustWait(t.Context())
			}
		}
	}()
	prefix := "repos/native/" + b64("repo_x") + "/walks/"
	left := walks
	for pass := 0; pass < 40 && left > 0; pass++ {
		if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
			t.Fatal(err)
		}
		names, err := w.spy.List(t.Context(), prefix, "", 100)
		if err != nil {
			t.Fatal(err)
		}
		left = len(names)
	}
	stop()
	<-driven
	trap.Close()
	if left != 0 {
		t.Fatalf("%d expired walks left: a header read of 2 s and a delete of 1.5 s each fit a budget of 3 s, but the delete that a cut stopped was lost", left)
	}
}

type blockedRanges struct {
	bucket.Store
	entered chan struct{}
	release chan struct{}
}

func (b blockedRanges) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.Store.GetRange(ctx, key, off, n)
}

func TestAPruneThatRunsWhileARepositoryIsForgottenLeavesNoStateOfTheRepository(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for i := range 3 {
		if err := store.PutKeptWalk(w.svc, repo, fmt.Sprintf("w%03d", i), w.clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	gate := blockedRanges{Store: w.spy, entered: make(chan struct{}, 1), release: make(chan struct{})}
	svc := store.New(gate, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	done := make(chan error, 1)
	go func() {
		_, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets())
		done <- err
	}()
	<-gate.entered
	store.ForgetRepo(svc, repo)
	close(gate.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, saved := store.PruneCursor(svc, repo); saved || svc.MaintStats().KeptWalksLastCycle != 0 {
		t.Fatalf("the prune published the state of a forgotten repository: cursor saved %v, last cycle %d", saved, svc.MaintStats().KeptWalksLastCycle)
	}
}

type countedRanges struct {
	bucket.Store
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (b *countedRanges) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.calls.Add(1)
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.Store.GetRange(ctx, key, off, n)
}

func TestTwoPrunesOfOnePrefixDoNotRunAtTheSameTime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for i := range 3 {
		if err := store.PutKeptWalk(w.svc, repo, fmt.Sprintf("w%03d", i), w.clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	gate := &countedRanges{Store: w.spy, entered: make(chan struct{}, 1), release: make(chan struct{})}
	svc := store.New(gate, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	first := make(chan error, 1)
	go func() {
		_, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets())
		first <- err
	}()
	<-gate.entered
	if _, err := svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil {
		t.Fatal(err)
	}
	if n := gate.calls.Load(); n != 1 {
		t.Fatalf("%d header reads while one prune of the prefix was running, want only the read of the first", n)
	}
	close(gate.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}

func TestForgettingRepositoriesThatNoPruneRunsOnKeepsNoFence(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for i := range 5 {
		store.ForgetRepo(w.svc, store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_%d", i)})
	}
	if n := store.PruneFences(w.svc); n != 0 {
		t.Fatalf("%d fences kept after forgetting 5 repositories that no prune runs on", n)
	}
}

func TestCollectionKeepsTheRecordOfAnAbsentSearchFileForTheHold(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 2)
	keys := func() []string {
		rs, err := w.meta.RetiredFiles(t.Context(), repo.String(), w.clock.Now().Add(time.Hour), w.clock.Now().Add(time.Hour), 100)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range rs {
			if r.Key == store.SearchPrefix+"layers/late.mtsx" || r.Key == "absent.pack" {
				out = append(out, r.Key)
			}
		}
		return out
	}
	if err := w.meta.RetireFiles(t.Context(), repo.String(), []string{store.SearchPrefix + "layers/late.mtsx", "absent.pack"}, w.clock.Now()); err != nil {
		t.Fatal(err)
	}
	w.clock.Advance(grace + time.Minute)
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	if got := keys(); !slices.Equal(got, []string{store.SearchPrefix + "layers/late.mtsx"}) {
		t.Fatalf("records after the grace: %v, want only the absent search file", got)
	}
	w.clock.Advance(store.SearchAbsentHold)
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	if got := keys(); len(got) != 0 {
		t.Errorf("records after the hold: %v", got)
	}
}

func TestMaintenanceSkipsItsWorkWhileRequestsHoldTheMemoryAndDoesItLater(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 40)
	release, err := w.svc.Reserve(t.Context(), store.MemoryBudget)
	if err != nil {
		t.Fatal(err)
	}
	res, err := w.svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets())
	if st := w.svc.MaintStats(); err != nil || res.Yielded || st.YieldMemory == 0 || st.CompactRuns != 0 {
		t.Fatalf("with no memory free: %+v, %v, %+v; want steps skipped for memory", res, err, st)
	}
	release()
	if _, err := w.svc.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil || w.svc.MaintStats().CompactRuns == 0 {
		t.Fatalf("with the memory free again: %v, %+v; want a compaction", err, w.svc.MaintStats())
	}
}

func TestACompactionReadsFewerPacksAtOnceWhenLittleMemoryIsFree(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	rng := rand.New(rand.NewPCG(1, 2))
	for range 8 {
		data := make([]byte, 1<<20)
		fillRandom(rng, data)
		if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: data}}); err != nil {
			t.Fatal(err)
		}
	}
	store.WaitForKeptWalks(w.svc)
	// 62 MiB is the work of the split with one pack at once, and each further pack needs 2 MiB more.
	low := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithMemoryBudget(63<<20))
	if _, err := low.MaintainWithin(t.Context(), repo, store.DefaultBudgets()); err != nil || low.MaintStats().CompactRuns == 0 {
		t.Fatalf("with 63 MiB free: %v, %+v; want a compaction", err, low.MaintStats())
	}
}
