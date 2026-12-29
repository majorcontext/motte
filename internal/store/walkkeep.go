package store

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/treeindex"
)

// The inputs of the walk that a client asks for by default, and the only ones that the service computes before a
// request: other inputs are kept by the request that makes them.
const (
	WalkDefaultLimit = 1000
	WalkDefaultBytes = 4 << 20
)

var errWalkMemory = errors.New("store: no memory for a precomputed commit walk")

const (
	walkQueueMax      = 1024
	walkPrecomputers  = 2
	walkPrecomputeFor = 2 * time.Minute
	walkPrecomputeMem = 1 << 20
	walkPruneEvery    = 16
	walkSeenMax       = 4096
	walkStopGrace     = 5 * time.Second
)

type walkJob struct {
	repo Repo
	ref  string
	tip  gitpack.SHA
	gen  int64
}

// KeepWalk asks for the default walk of tip, the new value of ref of repo at generation gen, to be computed and kept in the background.
// A request for a ref that a job already holds replaces its tip, and a request with a generation older than one that the service has seen for the ref is refused, so a burst of moves leaves one job with the newest
// tip, and a ref has one job running at a time, so the walk of a tip finds the kept walk of its parent. The queue is bounded: a request that finds it full is dropped, which costs the first reader a walk and nothing
// else. It never blocks and never fails.
func (s *Service) KeepWalk(repo Repo, ref string, gen int64, tip gitpack.SHA) {
	key := repo.String() + "\x00" + ref
	s.preMu.Lock()
	defer s.preMu.Unlock()
	if s.preClosed {
		return
	}
	if gen < s.preSeen[key] {
		return
	}
	if len(s.preSeen) >= walkSeenMax {
		clear(s.preSeen)
	}
	s.preSeen[key] = gen
	if cur, queued := s.prePending[key]; queued {
		if gen >= cur.gen {
			s.prePending[key] = walkJob{repo, ref, tip, gen}
		}
		return
	}
	if len(s.prePending) >= walkQueueMax {
		return
	}
	s.prePending[key] = walkJob{repo, ref, tip, gen}
	s.preOrder = append(s.preOrder, key)
	if s.preRunning < walkPrecomputers {
		s.preRunning++
		s.keepers.Add(1)
		go s.precomputeWalks()
	}
}

func (s *Service) precomputeWalks() {
	defer s.keepers.Done()
	for {
		s.preMu.Lock()
		i := slices.IndexFunc(s.preOrder, func(key string) bool { return !s.preBusy[key] })
		if i < 0 {
			s.preRunning--
			s.preMu.Unlock()
			return
		}
		key := s.preOrder[i]
		s.preOrder = slices.Delete(s.preOrder, i, i+1)
		job := s.prePending[key]
		delete(s.prePending, key)
		s.preBusy[key] = true
		s.preMu.Unlock()
		s.precomputeWalk(job)
		if s.precomputeTree(job) && s.kept != nil {
			s.kept(s.preCtx, job.repo, job.ref, job.gen, job.tip)
		}
		s.compactTailFor(job)
		s.preMu.Lock()
		delete(s.preBusy, key)
		s.preMu.Unlock()
	}
}

// precomputeWalk keeps the default walk of the tip. When the tip has one parent whose default walk is kept, the walk is
// the tip followed by the walk of the parent, cut by the same loop that a full walk runs, so it is the answer that a
// full walk gives. Any other tip gets one full walk.
func (s *Service) precomputeWalk(job walkJob) {
	key, err := walkKey(job.repo, job.tip, WalkDefaultLimit, WalkDefaultBytes)
	if err != nil {
		return
	}
	if _, ok := s.wcache.get(walkCacheKey{key}); ok {
		return
	}
	reserved := int64(walkPrecomputeMem)
	if !s.budget.TryAcquire(reserved) {
		return
	}
	defer func() { s.budget.Release(reserved) }()
	grow := func(held, footprint int64) error {
		if need := 3*footprint + 5*held; need > reserved {
			if !s.budget.TryAcquire(need - reserved) {
				return errWalkMemory
			}
			reserved = need
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(s.preCtx, walkPrecomputeFor)
	defer cancel()
	s.wmu.Lock()
	gen := s.wgen
	s.wmu.Unlock()
	a, ok, err := s.deriveWalk(ctx, gen, job, WalkDefaultLimit, WalkDefaultBytes, grow)
	if err == nil && !ok {
		var complete bool
		a, complete, err = s.walkCommits(ctx, job.repo, job.tip, WalkDefaultLimit, WalkDefaultBytes, grow, &walkSource{})
		ok = complete
	}
	if err == nil && ok {
		err = grow(walkBytes(a.commits)+int64(len(a.boundary)), 0)
	}
	if err != nil {
		if !errors.Is(err, ErrNotFound) && !errors.Is(err, errWalkMemory) && ctx.Err() == nil {
			s.logger.Warn("a commit walk was not computed", "error", err.Error())
		}
		return
	}
	if ok {
		s.keepWalk(job.repo, key, a, gen)
		s.pruneAfterKeep(ctx, job.repo, "walks")
	}
}

// pruneAfterKeep prunes on the first kept walk of a repository in the process, which also covers walks that an earlier
// process left, and then on every walkPruneEvery of them, as maintenance is off by default.
func (s *Service) pruneAfterKeep(ctx context.Context, repo Repo, kind string) {
	name := repo.String() + "\x00" + kind
	s.preMu.Lock()
	n, seen := s.preKept[name]
	if !seen && len(s.preKept) >= walkSeenMax {
		clear(s.preKept)
	}
	s.preKept[name] = (n + 1) % walkPruneEvery
	due := !seen || s.preKept[name] == 0
	s.preMu.Unlock()
	if due {
		s.pruneKept(ctx, repo, kind, kindHeader[kind].len, kindHeader[kind].at, false)
	}
}

// deriveWalk builds the walk of the tip from the kept walk of its only parent. It reports false when it cannot.
func (s *Service) deriveWalk(ctx context.Context, gen uint64, job walkJob, limit int, maxBytes int64, grow func(held, footprint int64) error) (walkAnswer, bool, error) {
	v, err := s.view(ctx, job.repo)
	if err != nil {
		return walkAnswer{}, false, err
	}
	var before func(int64) error
	if grow != nil {
		before = func(footprint int64) error { return grow(0, footprint) }
	}
	t, data, err := v.getSized(ctx, job.tip, before)
	if err != nil {
		return walkAnswer{}, false, err
	}
	info, err := parseCommitInfo(t, data)
	if err != nil || len(info.Parents) != 1 {
		return walkAnswer{}, false, err
	}
	parent := info.Parents[0]
	pkey, err := walkKey(job.repo, parent, limit, maxBytes)
	if err != nil {
		return walkAnswer{}, false, err
	}
	pa, ok, err := s.recallWalk(ctx, gen, pkey, parent, limit, maxBytes, grow)
	if err != nil || !ok {
		return walkAnswer{}, false, err
	}
	known := make(map[gitpack.SHA][]byte, len(pa.commits)+2)
	known[job.tip] = data
	for _, c := range pa.commits {
		known[c.SHA] = c.Data
	}
	if len(pa.boundary) != 0 {
		known[gitpack.Hash(gitpack.Commit, pa.boundary)] = pa.boundary
	}
	a, complete, err := runWalk(job.tip, limit, maxBytes, func(id gitpack.SHA, _ int64, _ *frontier) (gitpack.Type, []byte, error) {
		d, have := known[id]
		if !have {
			return 0, nil, ErrNotFound
		}
		return gitpack.Commit, d, nil
	})
	return a, complete && err == nil, err
}

// WaitKept waits until the walks that the service keeps in the background, and the walks that it precomputes, are stored.
func (s *Service) WaitKept() { s.keepers.Wait() }

// StopKept makes KeepWalk refuse new work, drops the queued computations and cancels the running ones after a grace time, so a service
// that shuts down waits for the computations that are about to end and not for the queue. A call that is cut off in the middle
// of a metadata write can leave the store busy, which the grace time avoids. A walk that a request keeps is not affected.
func (s *Service) StopKept() {
	s.preMu.Lock()
	s.preClosed = true
	s.prePending = map[string]walkJob{}
	s.preOrder = nil
	s.preMu.Unlock()
	s.clk.AfterFunc(walkStopGrace, s.preStop)
}

var kindHeader = map[string]struct {
	len int
	at  func([]byte) (time.Time, bool)
}{
	"walks": {walkHeader, func(b []byte) (time.Time, bool) { at, _, ok := walkHead(b); return at, ok }},
	"trees": {treeindex.HeaderLen, treeHead},
}

func (s *Service) compactTailFor(job walkJob) {
	ctx, cancel := context.WithTimeout(s.preCtx, walkPrecomputeFor)
	defer cancel()
	s.compactTail(ctx, job.repo)
}
