package store

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

const drainBatch = 32

type DrainLimits struct{ Bodies, Bytes int }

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
	var res DrainResult
	p, err := s.Pending(ctx, repo)
	if err != nil || p == 0 {
		res.Empty = err == nil
		return res, err
	}
	slot := s.drainSlot(repo)
	if err := slot.Acquire(ctx, 1); err != nil {
		return res, err
	}
	defer slot.Release(1)
	for {
		room := min(drainBatch, lim.Bodies-res.Bodies)
		if res.Bytes >= lim.Bytes {
			room = 0
		}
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
		n, err := s.drainBodies(ctx, repo, bodies)
		if err != nil {
			return res, err
		}
		res.Bodies += len(bodies)
		res.Bytes += n
	}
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
				ops = append(ops, inlineOp{b.Workspace, OpKind(it.Kind), it.ID, raw})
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
	if len(shas) > 0 {
		have, err := s.packOnlyHas(ctx, repo, shas)
		if err != nil {
			return 0, err
		}
		var missing []gitpack.Object
		for i, sha := range shas {
			if !have[i] {
				missing = append(missing, objs[sha])
			}
		}
		if len(missing) > 0 {
			if _, err := s.storeObjects(ctx, repo, missing); err != nil {
				return 0, err
			}
		}
	}
	for _, op := range ops {
		if err := s.PutOp(ctx, op.ws, op.kind, op.id, op.data); err != nil {
			return 0, err
		}
	}
	if len(shas) > 0 {
		have, err := s.packOnlyHas(ctx, repo, shas)
		if err != nil {
			return 0, err
		}
		if slices.Contains(have, false) {
			return 0, fmt.Errorf("store: a drained object is not in a pack: %w", ErrBusy)
		}
	}
	if err := s.small.SmallRetire(ctx, repo.String(), refs); err != nil {
		return 0, err
	}
	return total, nil
}
