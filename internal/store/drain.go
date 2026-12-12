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

func (s *Service) Drain(ctx context.Context, repo Repo, lim DrainLimits) (DrainResult, error) {
	p, err := s.Pending(ctx, repo)
	if err != nil || p == 0 {
		return DrainResult{Empty: err == nil}, err
	}
	start := time.Now()
	ctx, end := StartSpan(ctx, "vcs.small.drain")
	res, err := s.drainRounds(ctx, repo, lim)
	end(err, attribute.String("trigger", lim.Trigger), attribute.Int("bodies", res.Bodies), attribute.Int("bytes", res.Bytes), attribute.Int64("duration_us", time.Since(start).Microseconds()))
	return res, err
}

func (s *Service) drainRounds(ctx context.Context, repo Repo, lim DrainLimits) (DrainResult, error) {
	var res DrainResult
	slot := s.drainSlot(repo)
	if err := slot.Acquire(ctx, 1); err != nil {
		return res, err
	}
	defer slot.Release(1)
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
	if err := s.verifyPacked(ctx, repo, shas, objs); err != nil {
		return 0, err
	}
	if err := s.small.SmallRetire(ctx, repo.String(), refs); err != nil {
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
	results := make([]writeResult, len(ops))
	var writes errgroup.Group
	writes.SetLimit(drainWrites)
	if len(shas) > 0 {
		writes.Go(func() error {
			pack.skipped, pack.err = s.drainPack(ctx, repo, shas, objs, admit)
			if pack.err != nil {
				failed.Store(true)
			}
			return nil
		})
	}
	for i, op := range ops {
		writes.Go(func() error {
			if !admit() {
				results[i].skipped = true
				return nil
			}
			if results[i].err = s.PutOpLive(ctx, op.ws, op.kind, op.id, op.data, live); results[i].err != nil {
				failed.Store(true)
			}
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
	if !skipped {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errDrainStopped
}

func (s *Service) drainPack(ctx context.Context, repo Repo, shas []gitpack.SHA, objs map[gitpack.SHA]gitpack.Object, admit func() bool) (skipped bool, err error) {
	if !admit() {
		return true, nil
	}
	have, err := s.packOnlyHas(ctx, repo, shas)
	if err != nil {
		return false, err
	}
	var missing []gitpack.Object
	for i, sha := range shas {
		if !have[i] {
			missing = append(missing, objs[sha])
		}
	}
	if len(missing) == 0 {
		return false, nil
	}
	if !admit() {
		return true, nil
	}
	_, err = s.storeObjects(ctx, repo, missing)
	return false, err
}
