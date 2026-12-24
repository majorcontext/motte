package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

var errDrainStopped = errors.New("store: a drain write did not start after an earlier failure")

const (
	drainBatch  = 32
	drainWrites = 8
)

type DrainLimits struct {
	Bodies, Bytes int
	Trigger       string
}

type DrainResult struct {
	Bodies, Bytes int
	Empty         bool
}

func (s *Service) Pending(ctx context.Context, repo Repo) (int64, error) {
	if s.small == nil {
		return 0, nil
	}
	m, err := s.index.Manifest(ctx, repo.String())
	if errors.Is(err, meta.ErrNotFound) {
		return 0, nil
	}
	return m.Pending, err
}

func (s *Service) drainSlot(repo Repo) *semaphore.Weighted {
	v, _ := s.drains.LoadOrStore(repo.String(), semaphore.NewWeighted(1))
	return v.(*semaphore.Weighted)
}

const (
	TriggerRef  = "ref"
	TriggerHint = "hint"
)

func (s *Service) takeDrain(ctx context.Context, repo Repo, trigger string) (context.Context, func(), error) {
	slot, key := s.drainSlot(repo), repo.String()
	s.hintMu.Lock()
	if trigger == TriggerHint {
		if s.waiting[key] > 0 || !slot.TryAcquire(1) {
			s.hintMu.Unlock()
			return ctx, nil, nil
		}
		hctx, cancel := context.WithCancel(ctx)
		if s.hints == nil {
			s.hints = map[string]context.CancelFunc{}
		}
		s.hints[key] = cancel
		s.hintMu.Unlock()
		return hctx, func() {
			s.hintMu.Lock()
			delete(s.hints, key)
			s.hintMu.Unlock()
			cancel()
			slot.Release(1)
		}, nil
	}
	if slot.TryAcquire(1) {
		s.hintMu.Unlock()
		return ctx, func() { slot.Release(1) }, nil
	}
	if cancel := s.hints[key]; cancel != nil && trigger == TriggerRef {
		cancel()
	}
	if s.waiting == nil {
		s.waiting = map[string]int{}
	}
	s.waiting[key]++
	s.hintMu.Unlock()
	err := s.queueDrain(ctx, slot, key)
	if err != nil {
		return ctx, nil, err
	}
	return ctx, func() { slot.Release(1) }, nil
}

func (s *Service) queueDrain(ctx context.Context, slot *semaphore.Weighted, key string) error {
	defer func() {
		s.hintMu.Lock()
		if s.waiting[key]--; s.waiting[key] == 0 {
			delete(s.waiting, key)
		}
		s.hintMu.Unlock()
	}()
	if s.gap != nil {
		s.gap()
	}
	return slot.Acquire(ctx, 1)
}

func (s *Service) Drain(ctx context.Context, repo Repo, lim DrainLimits) (DrainResult, error) {
	p, err := s.Pending(ctx, repo)
	if err != nil || p == 0 {
		return DrainResult{Empty: err == nil}, err
	}
	var held func()
	if lim.Trigger == TriggerHint {
		var herr error
		if ctx, held, herr = s.takeDrain(ctx, repo, lim.Trigger); held == nil {
			return DrainResult{}, herr
		}
		defer held()
	}
	start := time.Now()
	ctx, end, on := s.stageSpan(ctx, "vcs.small.drain", true)
	if !on {
		return s.drainRounds(ctx, repo, lim, held != nil)
	}
	stage := &drainStage{}
	res, err := s.drainRounds(context.WithValue(ctx, drainStageKey{}, stage), repo, lim, held != nil)
	end(err, attribute.String("trigger", lim.Trigger), attribute.Int("bodies", res.Bodies), attribute.Int("bytes", res.Bytes), attribute.Int64("duration_us", time.Since(start).Microseconds()),
		attribute.Int64("stage.op_writes", stage.ops.Load()), attribute.Int64("stage.op_bytes", stage.opBytes.Load()), attribute.Int64("stage.op_max_ms", stage.opMaxUs.Load()/1000))
	return res, err
}

const drainOpSpans = 8

type drainStageKey struct{}

type drainStage struct {
	spans, ops, opBytes, opMaxUs atomic.Int64
}

func drainStageFrom(ctx context.Context) *drainStage {
	st, _ := ctx.Value(drainStageKey{}).(*drainStage)
	return st
}

func (d *drainStage) opDone(n int, took time.Duration) {
	d.ops.Add(1)
	d.opBytes.Add(int64(n))
	for us := took.Microseconds(); ; {
		cur := d.opMaxUs.Load()
		if us <= cur || d.opMaxUs.CompareAndSwap(cur, us) {
			return
		}
	}
}

func (s *Service) drainRounds(ctx context.Context, repo Repo, lim DrainLimits, held bool) (DrainResult, error) {
	var res DrainResult
	if !held {
		var release func()
		var err error
		if ctx, release, err = s.takeDrain(ctx, repo, lim.Trigger); err != nil {
			return res, err
		}
		defer release()
	}
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		room := min(drainBatch, lim.Bodies-res.Bodies)
		bodies, err := s.small.SmallPending(ctx, repo.String(), max(room, 1))
		if err != nil {
			return res, err
		}
		if len(bodies) == 0 {
			res.Empty = true
			return res, nil
		}
		if room <= 0 {
			return res, ErrBusy
		}
		fit, size := 0, 0
		for _, b := range bodies {
			if res.Bytes+size+len(b.Body) > lim.Bytes {
				break
			}
			fit, size = fit+1, size+len(b.Body)
		}
		if fit == 0 {
			return res, ErrBusy
		}
		bodies = bodies[:fit]
		n, err := s.drainBodies(ctx, repo, bodies)
		if err != nil {
			return res, err
		}
		res.Bodies += len(bodies)
		res.Bytes += n
	}
}

type opWriteKey struct {
	ws   string
	kind OpKind
	id   string
}

type inlineOp struct {
	ws   string
	kind OpKind
	id   string
	data []byte
}

func (s *Service) packOnlyHas(ctx context.Context, repo Repo, shas []gitpack.SHA) ([]bool, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return nil, err
	}
	v.pending = 0
	return newReader(v).Has(ctx, shas)
}

func (s *Service) drainBodies(ctx context.Context, repo Repo, bodies []smallstore.Body) (int, error) {
	objs := map[gitpack.SHA]gitpack.Object{}
	var ops []inlineOp
	seen := map[opWriteKey]struct{}{}
	refs := make([]smallstore.Ref, len(bodies))
	total := 0
	for i, b := range bodies {
		refs[i] = b.Ref
		total += len(b.Body)
		for _, it := range b.Items {
			if it.Offset < 0 || it.Length < 0 || it.Offset+it.Length > len(b.Body) {
				return 0, ErrInvalid
			}
			raw := b.Body[it.Offset : it.Offset+it.Length]
			if it.Workspace {
				k := opWriteKey{b.Workspace, OpKind(it.Kind), it.ID}
				if _, dup := seen[k]; !dup {
					seen[k] = struct{}{}
					ops = append(ops, inlineOp{b.Workspace, OpKind(it.Kind), it.ID, raw})
				}
				continue
			}
			sha, err := gitpack.ParseSHA(it.ID)
			if it.Kind != SmallGit || len(raw) == 0 || err != nil {
				return 0, ErrInvalid
			}
			objs[sha] = gitpack.Object{Type: gitpack.Type(raw[0]), Data: raw[1:]}
		}
	}
	shas := make([]gitpack.SHA, 0, len(objs))
	for sha := range objs {
		shas = append(shas, sha)
	}
	slices.SortFunc(shas, func(a, b gitpack.SHA) int { return slices.Compare(a[:], b[:]) })
	if err := s.writeDrained(ctx, repo, shas, objs, ops); err != nil {
		return 0, err
	}
	rctx, endRetire, _ := s.stageSpan(ctx, "vcs.small.drain.retire", false, attribute.Int("stage.bodies", len(bodies)), attribute.Int("stage.bytes", total))
	err := s.small.SmallRetire(rctx, repo.String(), refs)
	endRetire(err)
	if err != nil {
		return 0, err
	}
	return total, nil
}

func (s *Service) verifyPacked(ctx context.Context, repo Repo, shas []gitpack.SHA, objs map[gitpack.SHA]gitpack.Object) error {
	if len(shas) == 0 {
		return nil
	}
	v, err := s.view(ctx, repo)
	if err != nil {
		return err
	}
	v.pending = 0
	for _, sha := range shas {
		o, err := v.locate(ctx, sha)
		if err != nil {
			return fmt.Errorf("store: a drained object is not in a pack: %w: %v", ErrBusy, err)
		}
		t, data, err := o.get(statsFrom(ctx), func(int64) error { return nil })
		if err != nil {
			return fmt.Errorf("store: a drained object does not read from its pack: %w: %v", ErrBusy, err)
		}
		if want := objs[sha]; t != want.Type || !bytes.Equal(data, want.Data) {
			return fmt.Errorf("store: a drained object reads back with other bytes: %w", ErrBusy)
		}
	}
	return nil
}

type PackState int

const (
	Packed PackState = iota
	BodyOnly
	Absent
)

func (s *Service) hasPacked(ctx context.Context, repo Repo, shas []gitpack.SHA) ([]bool, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return nil, err
	}
	v.pending = 0
	return newReader(v).Has(ctx, shas)
}

func (s *Service) PackStateOf(ctx context.Context, repo Repo, shas []gitpack.SHA) (PackState, error) {
	if len(shas) == 0 {
		return Packed, nil
	}
	v, err := s.view(ctx, repo)
	if err != nil {
		return Packed, err
	}
	pending := v.pending
	v.pending = 0
	packed, err := newReader(v).Has(ctx, shas)
	if err != nil {
		return Packed, err
	}
	var missing []gitpack.SHA
	for i, sha := range shas {
		if !packed[i] {
			missing = append(missing, sha)
		}
	}
	if len(missing) == 0 {
		return Packed, nil
	}
	if pending == 0 {
		return Absent, nil
	}
	v.pending = pending
	rest, err := newReader(v).inlineHas(ctx, missing)
	if err != nil {
		return Packed, err
	}
	if len(rest) > 0 {
		return Absent, nil
	}
	return BodyOnly, nil
}

type writeResult struct {
	skipped bool
	err     error
}

func (s *Service) writeDrained(ctx context.Context, repo Repo, shas []gitpack.SHA, objs map[gitpack.SHA]gitpack.Object, ops []inlineOp) error {
	live := func(ctx context.Context) error {
		_, err := s.small.SmallRead(ctx, repo.String(), "", nil)
		return err
	}
	var failed atomic.Bool
	admit := func() bool { return ctx.Err() == nil && !failed.Load() }
	var pack writeResult
	var verified bool
	results := make([]writeResult, len(ops))
	var writes errgroup.Group
	writes.SetLimit(drainWrites)
	if len(shas) > 0 {
		writes.Go(func() error {
			pctx, endPack, on := s.stageSpan(ctx, "vcs.small.drain.pack", false)
			wrote, err := s.drainPack(pctx, repo, shas, objs, admit)
			pack.skipped, pack.err = wrote.skipped, err
			if err != nil {
				failed.Store(true)
			}
			if on {
				size, wroteBytes := 0, 0
				for _, o := range objs {
					size += len(o.Data)
				}
				for _, o := range wrote.written {
					wroteBytes += len(o.Data)
				}
				endPack(err, attribute.Int("stage.objects", len(shas)), attribute.Int("stage.bytes", size), attribute.Int("stage.written", len(wrote.written)), attribute.Int("stage.written_bytes", wroteBytes), attribute.Bool("stage.skipped", wrote.skipped))
			}
			if err == nil && !wrote.skipped && admit() {
				vctx, endVerify, _ := s.stageSpan(ctx, "vcs.small.drain.verify", false, attribute.Int("stage.objects", len(shas)))
				if !admit() {
					endVerify(nil, attribute.Bool("stage.skipped", true))
					return nil
				}
				pack.err = s.verifyPacked(vctx, repo, shas, objs)
				if pack.err != nil {
					failed.Store(true)
				}
				endVerify(pack.err)
				verified = pack.err == nil
			}
			return nil
		})
	}
	stage := drainStageFrom(ctx)
	for i, op := range ops {
		writes.Go(func() error {
			if !admit() {
				results[i].skipped = true
				return nil
			}
			octx, endOp := ctx, noSpan
			if stage != nil && stage.spans.Add(1) <= drainOpSpans {
				octx, endOp, _ = s.stageSpan(ctx, "vcs.small.drain.op", false, attribute.String("stage.kind", string(op.kind)), attribute.Int("stage.bytes", len(op.data)))
			}
			if !admit() {
				results[i].skipped = true
				endOp(nil, attribute.Bool("stage.skipped", true))
				return nil
			}
			var start time.Time
			if stage != nil {
				start = time.Now()
			}
			err := s.PutOpLive(octx, op.ws, op.kind, op.id, op.data, live)
			results[i].err = err
			if err != nil {
				failed.Store(true)
			}
			if stage != nil {
				stage.opDone(len(op.data), time.Since(start))
			}
			endOp(err)
			return nil
		})
	}
	_ = writes.Wait()
	if pack.err != nil {
		return pack.err
	}
	skipped := pack.skipped
	for _, r := range results {
		if r.err != nil {
			return r.err
		}
		skipped = skipped || r.skipped
	}
	if !skipped && (len(shas) == 0 || verified) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errDrainStopped
}

type packWrite struct {
	skipped bool
	written []gitpack.Object
}

func (s *Service) drainPack(ctx context.Context, repo Repo, shas []gitpack.SHA, objs map[gitpack.SHA]gitpack.Object, admit func() bool) (packWrite, error) {
	if !admit() {
		return packWrite{skipped: true}, nil
	}
	have, err := s.packOnlyHas(ctx, repo, shas)
	if err != nil {
		return packWrite{}, err
	}
	var missing []gitpack.Object
	for i, sha := range shas {
		if !have[i] {
			missing = append(missing, objs[sha])
		}
	}
	if len(missing) == 0 {
		return packWrite{}, nil
	}
	if !admit() {
		return packWrite{skipped: true}, nil
	}
	_, err = s.storeObjects(ctx, repo, missing, false)
	if err != nil {
		return packWrite{}, err
	}
	return packWrite{written: missing}, nil
}
