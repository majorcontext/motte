package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/searchmeta"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/treeindex"
	"github.com/majorcontext/motte/search"
	"github.com/majorcontext/motte/search/trigram"
)

const (
	searchJobBytes     = 128 << 20
	searchCollectFiles = 128
	searchRunLimit     = 32 << 20
	searchUploadBuffer = 16 << 20
	searchCollectFor   = time.Minute
)

var (
	errSearchJobMemory = errors.New("server: the search job needs more than its reservation")
	errTreeNotKept     = errors.New("server: the tree index of the search job is not kept")
)

func (s *Server) indexSearch(ctx context.Context, repo store.Repo, ref string, gen int64, tip gitpack.SHA) {
	began, start, done := s.tips.begin(), s.clock.Now(), false
	outcome, written, ran := "skipped", int64(0), false
	if s.searches != nil {
		s.searches.started.Inc()
	}
	defer func() {
		took := s.clock.Since(start)
		s.tips.end(searchTipKey(repo, ref, gen), repo.String(), began, took, done)
		s.searches.jobEnded(outcome, took, written, ran)
	}()
	release, ok := s.objects.TryReserve(searchJobBytes)
	if !ok {
		return
	}
	defer release()
	if !s.maintaining.Load() {
		defer func() {
			cctx, cancel := clock.WithTimeout(ctx, s.clock, searchCollectFor)
			defer cancel()
			_, _ = s.objects.CollectRetired(cctx, repo, searchCollectFiles)
		}()
	}
	scratch, err := s.scratch.job()
	if err != nil {
		s.logger.WarnContext(ctx, "search index job skipped", "repo", repo.String(), "ref", ref, "error", logSafe(err))
		return
	}
	defer scratch.remove()
	jctx, cancel := clock.WithTimeout(ctx, s.clock, trigram.DefaultDeadline)
	defer cancel()
	err = s.runSearchJob(jctx, repo, ref, gen, tip, scratch)
	written, ran, done = scratch.written.Load(), true, err == nil
	if done {
		outcome = "done"
		s.logger.InfoContext(ctx, "search index job done", "repo", repo.String(), "ref", ref, "seconds", s.clock.Since(start).Seconds(), "scratch_bytes", written)
		return
	}
	outcome = "failed"
	level := slog.LevelWarn
	if ctx.Err() != nil {
		level = slog.LevelDebug
	}
	s.logger.Log(ctx, level, "search index job failed", "repo", repo.String(), "ref", ref, "seconds", s.clock.Since(start).Seconds(), "scratch_bytes", written, "error", logSafe(err))
}

func (s *Server) runSearchJob(ctx context.Context, repo store.Repo, ref string, gen int64, tip gitpack.SHA, scratch *jobScratch) error {
	b, err := s.objects.RepoBucket(repo)
	if err != nil {
		return err
	}
	info, err := s.objects.Commit(ctx, repo, tip, nil)
	if err != nil {
		return err
	}
	held := &searchCharge{limit: searchJobBytes}
	b = chargedUploads{Store: b, charge: held.charge, fence: func(ctx context.Context, key string) error { return s.objects.FenceSearch(ctx, repo, key) }}
	pub := &searchmeta.Publisher{Meta: s.index, Repo: repo.String(), Clock: s.clock}
	trees := searchTrees{s: s, repo: repo, charge: held.charge}
	plain := trigram.TreeDiff(trees)
	job := &trigram.Job{
		Build: trigram.Builder{
			Store:    b,
			Blobs:    chargedBlobs{blobs: searchBlobs{s: s, repo: repo}, charge: held.charge},
			Scratch:  scratch.writer,
			Charge:   held.charge,
			RunLimit: s.searchRunLimit,
		},
		Pub:  pub,
		Ref:  ref,
		Tree: trees,
		Diff: func(ctx context.Context, from, to string, limit int, charge func(int64) error) ([]trigram.Change, error) {
			changes, err := plain(ctx, from, to, limit, charge)
			if errors.Is(err, errTreeNotKept) {
				return nil, trigram.ErrTooManyChanges
			}
			return changes, err
		},
		NewKey: func() string { return store.SearchPrefix + "layers/" + randomID() + ".mtsx" },
		Now:    func() time.Time { return s.clock.Now() },
	}
	key := searchRefKey(repo, ref)
	observed, damaged := s.tips.damagedAt(key)
	if !damaged {
		_, err = job.Update(ctx, info.Tree.String(), gen)
		return err
	}
	out, err := job.Repair(ctx, info.Tree.String(), gen, observed)
	if err != nil {
		return err
	}
	if out.Published || out.Superseded {
		s.tips.resolve(key, observed.Generation)
	}
	if out.Superseded {
		_, err = job.Update(ctx, info.Tree.String(), gen)
	}
	return err
}

// chargedUploads charges the buffer of each upload, and checks after each upload that the repository still exists, so
// that a layer that lands after a repository delete is removed and not left behind.
type chargedUploads struct {
	bucket.Store
	charge func(int64) error
	fence  func(ctx context.Context, key string) error
}

func (b chargedUploads) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if err := b.charge(searchUploadBuffer); err != nil {
		return false, err
	}
	defer func() { _ = b.charge(-searchUploadBuffer) }()
	created, err := b.Store.CreateFrom(ctx, key, r)
	if err == nil && created && b.fence != nil {
		err = b.fence(ctx, key)
	}
	return created, err
}

func (b chargedUploads) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if err := b.charge(searchUploadBuffer); err != nil {
		return false, err
	}
	defer func() { _ = b.charge(-searchUploadBuffer) }()
	created, err := b.Store.Create(ctx, key, data)
	if err == nil && created && b.fence != nil {
		err = b.fence(ctx, key)
	}
	return created, err
}

type chargedBlobs struct {
	blobs  search.Blobs
	charge func(int64) error
}

func (b chargedBlobs) Blobs(ctx context.Context, ids []string, fn func(int, []byte) error) error {
	if err := b.charge(searchBlobBound); err != nil {
		return err
	}
	defer func() { _ = b.charge(-searchBlobBound) }()
	return b.blobs.Blobs(ctx, ids, fn)
}

func randomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type searchCharge struct {
	mu    sync.Mutex
	limit int64
	held  int64
}

func (c *searchCharge) charge(n int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held+n > c.limit {
		return errSearchJobMemory
	}
	c.held = max(c.held+n, 0)
	return nil
}

type searchTrees struct {
	s      *Server
	repo   store.Repo
	charge func(int64) error
}

func (t searchTrees) Files(ctx context.Context, tree string) (search.Stream, error) {
	root, err := gitpack.ParseSHA(tree)
	if err != nil {
		return nil, err
	}
	var held int64
	take := func(n int64) error {
		if n <= held {
			return nil
		}
		if err := t.charge(n - held); err != nil {
			return err
		}
		held = n
		return nil
	}
	if err := take(searchWindowCost); err != nil {
		return nil, err
	}
	raw, err := t.s.objects.KeptTreeIndex(ctx, t.repo, root, func(n int64) error { return take(searchWindowCost + n) })
	if errors.Is(err, store.ErrNotFound) {
		err = errTreeNotKept
	}
	if err != nil {
		_ = t.charge(-held)
		return nil, err
	}
	ix, err := treeindex.Open(raw)
	if err != nil {
		_ = t.charge(-held)
		return nil, err
	}
	entries := int64(ix.NumEntries())
	trees, err := ix.Trees(root, func(names int64) error {
		return take(searchWindowCost + int64(len(raw)) + 2*names + entries*searchEntryCost)
	})
	if err != nil {
		_ = t.charge(-held)
		return nil, err
	}
	return &chargedPaths{searchPaths: newSearchPaths(trees, root), give: func() { _ = t.charge(-held) }}, nil
}

type chargedPaths struct {
	*searchPaths
	once sync.Once
	give func()
}

func (p *chargedPaths) Close() {
	p.searchPaths.Close()
	p.once.Do(p.give)
}
