package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/singleflight"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/treeindex"
)

const (
	treeEntryCost      = 300
	treeIndexFirstRead = 1 << 20
	treeBuilders       = 2
	treeBuildFirst     = 4 << 20
	treeBuildMost      = max(8*treeindex.MaxTreeBytes, treeindex.MaxEntries*treeEntryCost)
)

func treeKey(repo Repo, tree gitpack.SHA) (string, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/trees/%s.%d", prefix, tree, treeindex.Version), nil
}

// readTreeIndex reads the kept index of a tree. It answers nil bytes when there is none, and drops an object whose
// header is not the one of the tree. ensure reserves memory before the part of a large object that follows the first
// read.
func (s *Service) readTreeIndex(ctx context.Context, key string, tree gitpack.SHA, ensure func(int64) error) ([]byte, error) {
	b, err := s.readWalk(ctx, key, 0, treeIndexFirstRead)
	if err != nil {
		return nil, ctx.Err()
	}
	if b == nil {
		return nil, nil
	}
	_, total, root, herr := treeindex.Head(b)
	if herr != nil || root != tree || total > treeindex.MaxObject || total < int64(len(b)) {
		if !errors.Is(herr, treeindex.ErrVersion) {
			s.dropWalk(ctx, key)
		}
		return nil, nil
	}
	if total > int64(len(b)) {
		if err := ensure(3 * total); err != nil {
			return nil, err
		}
		rest, err := s.readWalk(ctx, key, int64(len(b)), total-int64(len(b)))
		if err != nil || rest == nil {
			return nil, ctx.Err()
		}
		b = append(b, rest...)
	}
	return b, nil
}

// ownReservation reserves from the service budget without waiting and grows to what it is asked for, and fails with
// errWalkMemory when the budget has no more: a build that waits while it holds memory, as requests that wait for one
// build do, could not finish.
func (s *Service) ownReservation() (ensure func(int64) error, release func()) {
	var reserved int64
	ensure = func(n int64) error {
		if n > reserved {
			if !s.budget.TryAcquire(n - reserved) {
				return errWalkMemory
			}
			reserved = n
		}
		return nil
	}
	return ensure, func() { s.budget.Release(reserved) }
}

// TreeIndex returns the index of the tree, kept or built now. A build charges its memory to the reservation of the
// request through ensure, so it waits for memory as the request does, and only while it holds no build slot (see
// buildTreeIndexIn). idle releases that reservation: the request calls it before it waits for a build that another
// request runs, so that no request holds memory while it waits for another one. A request whose own build fails returns
// that failure; a request whose shared build of another request fails builds again itself, at most twice. A tree that
// the repository lacks, one with more than treeindex.MaxEntries entries or MaxTreeBytes of tree objects, and a failed
// check of the index it builds answer ErrNotFound: the caller reads the trees in bulk. ensure raises the reservation of
// the request to at least the bytes that it is given.
func (s *Service) TreeIndex(ctx context.Context, repo Repo, tree gitpack.SHA, ensure func(int64) error, idle func()) (out []byte, err error) {
	ctx, end := StartSpan(ctx, "vcs.tree_index")
	source := "kept"
	defer func() { end(err, attribute.String("source", source), attribute.Int("bytes", len(out))) }()
	key, err := treeKey(repo, tree)
	if err != nil {
		return nil, err
	}
	if b, err := s.readTreeIndex(ctx, key, tree, ensure); err != nil || b != nil {
		return b, err
	}
	source = "built_on_request"
	var mu sync.Mutex
	gone := false
	defer func() {
		mu.Lock()
		gone = true
		mu.Unlock()
	}()
	own := func(n int64) error {
		mu.Lock()
		defer mu.Unlock()
		if gone {
			return context.Canceled
		}
		return ensure(n)
	}
	var built any
	for attempt := 0; ; attempt++ {
		if idle != nil {
			idle()
		}
		var ran atomic.Bool
		ch := s.treeBuilds.DoChan(key, func() (any, error) {
			ran.Store(true)
			return s.buildTreeIndexIn(ctx, repo, tree, own)
		})
		var res singleflight.Result
		select {
		case res = <-ch:
		case <-ctx.Done():
			if !ran.Load() {
				return nil, ctx.Err()
			}
			res = <-ch
		}
		if !ran.Load() {
			source = "coalesced"
		}
		built, err = res.Val, res.Err
		if err == nil || ran.Load() || errors.Is(err, ErrNotFound) || ctx.Err() != nil || attempt == 2 {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	b := built.([]byte)
	if err := ensure(int64(len(b))); err != nil {
		return nil, err
	}
	s.rememberTree(repo, key, b)
	return b, nil
}

var errTreeMemory = errors.New("store: a tree index build needs more memory")

// buildTreeIndexIn builds the index in one of the build slots. The slots are those of all callers, and ensure can wait
// for the memory of one caller, so the build never calls it in a slot: it takes the memory first, and a build that
// needs more ends, gives its slot back with all that it read, and starts again with twice the memory. A build that
// kept its trees through that wait would hold memory that nothing counts.
func (s *Service) buildTreeIndexIn(ctx context.Context, repo Repo, tree gitpack.SHA, ensure func(int64) error) ([]byte, error) {
	for held := int64(treeBuildFirst); ; held = min(2*held, treeBuildMost) {
		if err := ensure(held); err != nil {
			return nil, err
		}
		b, err := s.buildTreeIndexWith(ctx, repo, tree, held)
		if !errors.Is(err, errTreeMemory) || held == treeBuildMost {
			return b, err
		}
	}
}

func (s *Service) buildTreeIndexWith(ctx context.Context, repo Repo, tree gitpack.SHA, held int64) ([]byte, error) {
	if err := s.treeBuild.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer s.treeBuild.Release(1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.buildTreeIndex(ctx, repo, tree, func(n int64) error {
		if n > held {
			return errTreeMemory
		}
		return nil
	})
}

func (s *Service) rememberTree(repo Repo, key string, b []byte) {
	cost := 2 * int64(len(b))
	if cost > MemoryBudget || !s.keeping.TryAcquire(1) {
		return
	}
	if !s.budget.TryAcquire(cost) {
		s.keeping.Release(1)
		return
	}
	s.keepers.Add(1)
	go func() {
		defer s.keepers.Done()
		defer s.keeping.Release(1)
		defer s.budget.Release(cost)
		if s.createFenced(repo, key, b, "tree index") {
			ctx, cancel := context.WithTimeout(s.preCtx, blockTimeout)
			defer cancel()
			s.pruneAfterKeep(ctx, repo, "trees")
		}
	}()
}

// treeGrow reserves for a bulk read of trees and ends it once the trees hold more than s.maxTreeBytes, so that the
// index of a tree with very long names is not built.
func (s *Service) treeGrow(ensure func(int64) error) func(int64) error {
	return func(treeBytes int64) error {
		if treeBytes > s.maxTreeBytes {
			return ErrBulkStop
		}
		return ensure(8 * treeBytes)
	}
}

// indexTreeBytes is the size of the tree object of t.
func indexTreeBytes(t treeindex.Tree) int64 {
	n := int64(0)
	for _, e := range t.Entries {
		n += int64(len(e.Name)) + 29
	}
	return n
}

func fromStore(ts []Tree) []treeindex.Tree {
	out := make([]treeindex.Tree, len(ts))
	for i, t := range ts {
		es := make([]treeindex.Entry, len(t.Entries))
		for j, e := range t.Entries {
			es[j] = treeindex.Entry{Name: e.Name, Mode: e.Mode, ID: e.SHA, Size: e.Size}
		}
		out[i] = treeindex.Tree{ID: t.SHA, Entries: es}
	}
	return out
}

// checked encodes the trees and replays the check that a reader makes, so that a bug of the writer is not kept.
func (s *Service) checked(tree gitpack.SHA, ts []treeindex.Tree) ([]byte, error) {
	b, err := treeindex.Encode(tree, ts, s.clk.Now())
	if err != nil {
		return nil, ErrNotFound
	}
	ix, err := treeindex.Open(b)
	if err == nil {
		_, err = ix.Trees(tree, nil)
	}
	if err != nil {
		s.logger.Warn("a tree index failed its own check", "error", err.Error())
		return nil, ErrNotFound
	}
	return b, nil
}

func (s *Service) buildTreeIndex(ctx context.Context, repo Repo, tree gitpack.SHA, ensure func(int64) error) ([]byte, error) {
	ts, err := s.TreeBulk(ctx, repo, tree, treeindex.MaxEntries+1, s.treeGrow(ensure))
	if err != nil {
		return nil, err
	}
	entries := 0
	for _, t := range ts {
		entries += len(t.Entries)
	}
	if entries > treeindex.MaxEntries {
		return nil, ErrNotFound
	}
	if err := ensure(int64(entries) * treeEntryCost); err != nil {
		return nil, err
	}
	return s.checked(tree, fromStore(ts))
}

// deriveTreeIndex builds the index of the tree of a commit from the kept index of the tree of its only parent. Only the
// directories that differ from the parent are read; every other directory comes from the parent. It reports nil
// bytes when the commit has no such parent.
func (s *Service) deriveTreeIndex(ctx context.Context, repo Repo, info CommitInfo, ensure func(int64) error) ([]byte, error) {
	if len(info.Parents) != 1 {
		return nil, nil
	}
	pinfo, err := s.Commit(ctx, repo, info.Parents[0], func(size int64) error { return ensure(3 * size) })
	if err != nil || pinfo.Tree == info.Tree {
		return nil, nil
	}
	pkey, err := treeKey(repo, pinfo.Tree)
	if err != nil {
		return nil, err
	}
	pb, err := s.readTreeIndex(ctx, pkey, pinfo.Tree, ensure)
	if err != nil || pb == nil {
		return nil, err
	}
	ix, err := treeindex.Open(pb)
	if err != nil {
		return nil, nil
	}
	if err := ensure(int64(ix.NumEntries())*treeEntryCost + 3*int64(len(pb))); err != nil {
		return nil, err
	}
	nents := int64(ix.NumEntries())
	var refused error
	old, err := ix.Trees(pinfo.Tree, func(names int64) error {
		refused = ensure(max(8*(names+29*nents), nents*treeEntryCost) + 3*int64(len(pb)))
		return refused
	})
	switch {
	case refused != nil:
		return nil, refused
	case errors.Is(err, treeindex.ErrTooBig):
		return nil, ErrNotFound
	case err != nil:
		return nil, nil
	}
	known := make(map[gitpack.SHA]treeindex.Tree, len(old))
	for _, t := range old {
		known[t.ID] = t
	}
	seen := map[gitpack.SHA]bool{}
	var treeBytes, entries int64
	for _, t := range old {
		treeBytes += indexTreeBytes(t)
		entries += int64(len(t.Entries))
	}
	grown := func() error {
		if treeBytes > s.maxTreeBytes || entries > treeindex.MaxEntries {
			return ErrNotFound
		}
		return ensure(max(8*treeBytes, entries*treeEntryCost) + 3*int64(len(pb)))
	}
	if err := grown(); err != nil {
		return nil, err
	}
	var out []treeindex.Tree
	var visit func(id gitpack.SHA) error
	visit = func(id gitpack.SHA) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		t, ok := known[id]
		if !ok {
			got, err := s.TreeBulk(ctx, repo, id, 1, s.treeGrow(ensure))
			if err != nil || len(got) == 0 {
				return err
			}
			t = fromStore(got[:1])[0]
			treeBytes += indexTreeBytes(t)
			entries += int64(len(t.Entries))
			if err := grown(); err != nil {
				return err
			}
			known[id] = t
		}
		out = append(out, t)
		for _, e := range t.Entries {
			if e.IsDir() {
				if err := visit(e.ID); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := visit(info.Tree); err != nil {
		return nil, err
	}
	return s.checked(info.Tree, out)
}

// precomputeTree keeps the index of the tree of the commit of the job.
func (s *Service) precomputeTree(job walkJob) (kept bool) {
	ctx, cancel := context.WithTimeout(s.preCtx, walkPrecomputeFor)
	defer cancel()
	ensure, release := s.ownReservation()
	defer release()
	if ensure(walkPrecomputeMem) != nil {
		return false
	}
	info, err := s.Commit(ctx, job.repo, job.tip, func(size int64) error { return ensure(3 * size) })
	if err == nil {
		var key string
		if key, err = treeKey(job.repo, info.Tree); err == nil {
			var head []byte
			if head, err = s.readWalk(ctx, key, 0, treeindex.HeaderLen); err == nil && head != nil {
				if _, _, root, herr := treeindex.Head(head); herr == nil && root == info.Tree {
					s.pruneAfterKeep(ctx, job.repo, "trees")
					return true
				}
			}
			var b []byte
			if b, err = s.deriveTreeIndex(ctx, job.repo, info, ensure); err == nil && b == nil {
				b, err = s.buildTreeIndex(ctx, job.repo, info.Tree, ensure)
			}
			if err == nil {
				if err = ensure(3 * int64(len(b))); err == nil {
					if s.createFenced(job.repo, key, b, "tree index") {
						s.pruneAfterKeep(ctx, job.repo, "trees")
						kept = true
					}
				}
			}
		}
	}
	if err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, errWalkMemory) && ctx.Err() == nil {
		s.logger.Warn("a tree index was not computed", "error", err.Error())
	}
	return kept
}

// KeptTreeIndex returns the kept index of tree, or ErrNotFound when none is kept. It never builds one, so a caller that
// holds memory can read it without waiting for the memory of a build.
func (s *Service) KeptTreeIndex(ctx context.Context, repo Repo, tree gitpack.SHA, ensure func(int64) error) ([]byte, error) {
	key, err := treeKey(repo, tree)
	if err != nil {
		return nil, err
	}
	b, err := s.readTreeIndex(ctx, key, tree, ensure)
	if err == nil && b == nil {
		return nil, ErrNotFound
	}
	return b, err
}
