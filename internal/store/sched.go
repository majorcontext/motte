package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/internal/midx"
)

type Budget struct {
	Time    time.Duration
	Bytes   int64
	Objects int
	Files   int
	Conc    int
	Packs   int
}

type Budgets struct {
	Pass                           time.Duration
	Compact, Merge, Collect, Prune Budget
}

type Result struct {
	Yielded bool
	Layers  int
}

const (
	shrinkFloorBytes    = 1 << 20
	shrinkFloorObjects  = 1 << 14
	maxShrink           = 7
	mergeStepObjects    = 1 << 21
	collectSliceFiles   = 128
	defaultPackReads    = 4
	tailStepTime        = 10 * time.Second
	lonePackTime        = 100 * time.Millisecond
	defaultCompactPacks = 128
	writeAllowance      = 30 * time.Second
	finalReadBudget     = 5 * time.Second
	retryBase           = 30 * time.Second
	retryMax            = time.Hour
)

const (
	stepCompact = iota
	stepMerge
	stepCollect
	stepPrune
	stepNative
	stepConvert
	maintSteps
)

var StepNames = [maintSteps]string{"compact", "merge", "collect", "prune", "compact-native", "convert-native"}

var errBudget = errors.New("store: step budget spent")

type stepKey struct{}

type stepState struct {
	parent context.Context
	base   time.Duration
	timer  *quartz.Timer
	wrote  atomic.Bool
}

func DefaultBudgets() Budgets {
	return Budgets{
		Pass:    maintainBudget,
		Compact: Budget{Time: 10 * time.Second, Bytes: CompactMaxBytes, Objects: MaxLayerObjects, Conc: defaultPackReads, Packs: defaultCompactPacks},
		Merge:   Budget{Time: 10 * time.Second, Objects: mergeStepObjects},
		Collect: Budget{Time: 5 * time.Second, Files: 512},
		Prune:   Budget{Time: 3 * time.Second},
	}
}

func shrinkBudget(b Budget, level int) Budget {
	level = min(level, maxShrink)
	if b.Bytes > 0 {
		b.Bytes = max(b.Bytes>>level, min(b.Bytes, shrinkFloorBytes))
	}
	if b.Objects > 0 {
		b.Objects = max(b.Objects>>level, min(b.Objects, shrinkFloorObjects))
	}
	if b.Files > 0 {
		b.Files = max(b.Files>>level, 1)
	}
	return b
}

type shrinkState struct {
	level, cuts int
	floorCut    bool
	retryAt     time.Time
	// run is the records of the merge that the last cut stopped, and 0 for the other steps.
	run int
}

type schedState struct {
	shrink map[string]shrinkState
}

func shrinkKey(repo Repo, step string) string { return repo.String() + "\x00" + step }

func (s *Service) shrinkLevel(repo Repo, step string) int {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	return s.sched.shrink[shrinkKey(repo, step)].level
}

func (s *Service) updateShrink(repo Repo, step string, f func(*shrinkState)) {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	key := shrinkKey(repo, step)
	st := s.sched.shrink[key]
	f(&st)
	if st == (shrinkState{}) {
		delete(s.sched.shrink, key)
		return
	}
	if s.sched.shrink == nil {
		s.sched.shrink = map[string]shrinkState{}
	}
	s.sched.shrink[key] = st
}

func (s *Service) shrinkCut(repo Repo, step string, run int) {
	now := s.clk.Now()
	s.updateShrink(repo, step, func(st *shrinkState) {
		if st.level >= maxShrink {
			st.floorCut = true
		}
		st.run = run
		st.level = min(st.level+1, maxShrink)
		st.cuts = min(st.cuts+1, 8)
		st.retryAt = now.Add(min(retryBase<<(st.cuts-1), retryMax))
	})
}

// shrinkDone grows the bound of a step that finished work. A merge of fewer records than the run that was cut does not
// show that this run fits its time: it does not let the run back in before its wait ends, and does not reset the wait.
func (s *Service) shrinkDone(repo Repo, step string, full Budget, run int) {
	now := s.clk.Now()
	s.updateShrink(repo, step, func(st *shrinkState) {
		smaller := run < st.run
		if smaller && (st.level == 0 || now.Before(st.retryAt) && shrinkBudget(full, st.level-1).Objects >= st.run) {
			return
		}
		if st.level--; st.level <= 0 && !smaller {
			*st = shrinkState{}
			return
		}
		st.floorCut = false
	})
}

func (s *Service) shrinkIdle(repo Repo, step string) (blocked bool) {
	now := s.clk.Now()
	s.updateShrink(repo, step, func(st *shrinkState) {
		if st.level == 0 {
			return
		}
		blocked = true
		if !now.Before(st.retryAt) {
			st.level--
			st.floorCut = false
			st.retryAt = now.Add(min(retryBase<<(st.cuts-1), retryMax))
		}
	})
	return blocked
}

func (s *Service) shrinkHeld(repo Repo, step string) bool {
	now := s.clk.Now()
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	st := s.sched.shrink[shrinkKey(repo, step)]
	return st.floorCut && now.Before(st.retryAt)
}

func (s *Service) forgetShrink(repo Repo) {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	for _, name := range StepNames {
		delete(s.sched.shrink, shrinkKey(repo, name))
	}
}

func (s *Service) stepCtx(ctx context.Context, d time.Duration) (context.Context, func()) {
	st := &stepState{parent: ctx, base: d}
	c, cancel := context.WithCancelCause(context.WithValue(ctx, stepKey{}, st))
	t := s.clk.AfterFunc(d, func() { cancel(errBudget) })
	st.timer = t
	return c, func() { t.Stop(); cancel(nil) }
}

func (s *Service) writePhase(ctx context.Context) (context.Context, func()) {
	st, ok := ctx.Value(stepKey{}).(*stepState)
	if !ok || ctx.Err() != nil {
		return ctx, func() {}
	}
	st.wrote.Store(true)
	c, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeAllowance)
	stop := context.AfterFunc(st.parent, cancel)
	return c, func() { stop(); cancel() }
}

func (s *Service) extendStep(ctx context.Context, extra time.Duration) {
	if st, ok := ctx.Value(stepKey{}).(*stepState); ok && st.timer != nil {
		st.timer.Reset(st.base + extra)
	}
}

func (s *Service) spent(ctx context.Context) bool { return context.Cause(ctx) == errBudget }

func (s *Service) cutBeforeWrites(ctx context.Context) bool {
	st, ok := ctx.Value(stepKey{}).(*stepState)
	return ok && s.spent(ctx) && !st.wrote.Load()
}

func (s *Service) MaintainWithin(ctx context.Context, repo Repo, b Budgets) (Result, error) {
	passEnd := s.clk.Now().Add(b.Pass)
	var res Result
	yield := func(reason *yieldCounter) {
		reason.n.Add(1)
		res.Yielded = true
	}
	var run int
	step := func(idx int, bud Budget, inPass bool, f func(context.Context, Budget) (bool, error)) (did, stop bool, err error) {
		name := StepNames[idx]
		left := bud.Time
		if inPass {
			if left = min(left, passEnd.Sub(s.clk.Now())); left <= 0 {
				yield(&s.stats.yieldPass)
				return false, true, nil
			}
		}
		if s.shrinkHeld(repo, name) {
			s.stats.blocked.Add(1)
			return false, false, nil
		}
		full := bud
		bud, run = shrinkBudget(full, s.shrinkLevel(repo, name)), 0
		began := s.clk.Now()
		defer func() {
			s.stats.stepNanos[idx].Add(int64(s.clk.Since(began)))
			s.stats.stepRuns[idx].Add(1)
		}()
		cctx, done := s.stepCtx(ctx, left)
		defer done()
		started := false
		err = s.locked(cctx, repo, func() (err error) {
			started = true
			did, err = f(cctx, bud)
			return err
		})
		switch {
		case errors.Is(err, errNoMemory):
			return false, false, nil
		case err == nil:
			if did {
				s.shrinkDone(repo, name, full, run)
			} else if s.shrinkIdle(repo, name) {
				s.stats.blocked.Add(1)
			}
			if s.spent(cctx) {
				yield(&s.stats.yieldTime)
			}
			return did, false, nil
		case ctx.Err() == nil && s.cutBeforeWrites(cctx):
			if started {
				s.shrinkCut(repo, name, run)
			}
			yield(&s.stats.yieldTime)
			return false, true, nil
		}
		return false, true, s.failed(err)
	}
	compact := func(c context.Context, bud Budget) (bool, error) {
		return s.compactWithin(c, repo, formatGit, bud.Bytes, bud.Objects, bud.Conc, bud.Packs, true)
	}
	merge := func(c context.Context, bud Budget) (did bool, err error) {
		run, did, err = s.mergeOnce(c, repo, bud.Objects, false)
		return did, err
	}
	native := func(c context.Context, bud Budget) (bool, error) { return s.compactNative(c, repo, bud) }
	convert := func(c context.Context, bud Budget) (bool, error) { return s.convertNative(c, repo, bud) }
	var slice int
	collect := func(c context.Context, bud Budget) (bool, error) {
		n, more, err := s.collectSlice(c, repo, bud.Files)
		slice = n
		return more, err
	}
	var compactErr error
compacting:
	for compacted := true; compacted; {
		did, stop, err := step(stepCompact, b.Compact, true, compact)
		if err != nil {
			if ctx.Err() != nil {
				return res, err
			}
			if compactErr == nil {
				compactErr = err
			}
			did, stop = false, false
		}
		if stop {
			break
		}
		compacted = did
		did, stop, err = step(stepNative, b.Compact, true, native)
		if err != nil {
			if ctx.Err() != nil {
				return res, err
			}
			if compactErr == nil {
				compactErr = err
			}
			did, stop = false, false
		}
		if stop {
			break
		}
		compacted = compacted || did
		did, stop, err = step(stepConvert, b.Compact, true, convert)
		if err != nil {
			if ctx.Err() != nil {
				return res, err
			}
			if compactErr == nil {
				compactErr = err
			}
			did, stop = false, false
		}
		if stop {
			break
		}
		compacted = compacted || did
		for merged := true; merged; {
			did, stop, err = step(stepMerge, b.Merge, true, merge)
			if err != nil {
				return res, err
			}
			if stop {
				break compacting
			}
			merged = did
			compacted = compacted || did
		}
	}
	collectEnd := s.clk.Now().Add(b.Collect.Time)
	for left := b.Collect.Files; ; {
		bud := Budget{Time: collectEnd.Sub(s.clk.Now()), Files: min(left, collectSliceFiles)}
		if bud.Time <= 0 {
			yield(&s.stats.yieldTime)
			break
		}
		if bud.Files <= 0 {
			yield(&s.stats.yieldFiles)
			break
		}
		more, stop, err := step(stepCollect, bud, false, collect)
		if err != nil {
			return res, err
		}
		if stop {
			break
		}
		if left -= slice; !more {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	pctx, done := s.stepCtx(ctx, b.Prune.Time)
	began := s.clk.Now()
	s.pruneWalks(pctx, repo)
	s.stats.stepNanos[stepPrune].Add(int64(s.clk.Since(began)))
	s.stats.stepRuns[stepPrune].Add(1)
	if s.spent(pctx) {
		s.stats.yieldPrune.n.Add(1)
	}
	done()
	lctx, done := s.stepCtx(ctx, finalReadBudget)
	defer done()
	m, _, err := s.loadManifest(lctx, repo)
	switch {
	case err == nil:
		s.seeLayers(repo, m.Layers)
		res.Layers = len(m.Layers)
	case ctx.Err() == nil:
		yield(&s.stats.yieldTime)
	}
	return res, compactErr
}

type fetched struct {
	data []byte
	err  error
}

func (s *Service) prefetchPacks(ctx context.Context, prefix string, packs []midx.Pack, conc int) (func(int) ([]byte, error), func()) {
	conc = max(conc, 1)
	ctx, cancel := context.WithCancel(ctx)
	slots := make([]chan fetched, len(packs))
	started := 0
	var wg sync.WaitGroup
	next := func(u int) ([]byte, error) {
		for ; started < min(u+conc, len(packs)); started++ {
			at := started
			slots[at] = make(chan fetched, 1)
			wg.Go(func() {
				data, err := s.st.Get(ctx, prefix+"/"+packs[at].FileKey())
				if err != nil {
					err = mapNotFound(err)
				}
				slots[at] <- fetched{data, err}
			})
		}
		f := <-slots[u]
		return f.data, f.err
	}
	return next, func() { cancel(); wg.Wait() }
}
