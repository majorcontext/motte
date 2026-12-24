package store

import (
	"context"
	"errors"
	"slices"
	"strings"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/meta"
)

// PurgeRepoKeys deletes at most limit keys under the prefix of repo that sort after the key after, and returns the
// last key that it listed with the count. A count below limit means the scan reached its end.
func (s *Service) PurgeRepoKeys(ctx context.Context, repo Repo, after string, limit int) (last string, n int, err error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return after, 0, err
	}
	return s.purgeKeys(ctx, prefix+"/", after, limit)
}

// PurgeOpKeys is PurgeRepoKeys for the op log keys of workspace ws.
func (s *Service) PurgeOpKeys(ctx context.Context, ws, after string, limit int) (last string, n int, err error) {
	if !wsID.MatchString(ws) {
		return after, 0, ErrInvalid
	}
	return s.purgeKeys(ctx, "ops/"+ws+"/", after, limit)
}

func (s *Service) purgeKeys(ctx context.Context, prefix, after string, limit int) (string, int, error) {
	if limit <= 0 {
		return after, 0, ErrInvalid
	}
	keys, err := s.st.List(ctx, prefix, after, limit)
	if err != nil || len(keys) == 0 {
		return after, 0, err
	}
	var g errgroup.Group
	g.SetLimit(readWorkers)
	for _, key := range keys {
		g.Go(func() error { return s.deleteKey(ctx, key) })
	}
	if err := g.Wait(); err != nil {
		return after, 0, err
	}
	return keys[len(keys)-1], len(keys), nil
}

// deleteKey removes the object under key. A key that is gone or was stored again is not an error: a later scan lists
// what remains.
func (s *Service) deleteKey(ctx context.Context, key string) error {
	_, err := s.removeKey(ctx, key)
	return err
}

func (s *Service) removeKey(ctx context.Context, key string) (bool, error) {
	v, err := s.st.Version(ctx, key)
	if errors.Is(err, bucket.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := s.st.Delete(ctx, key, v); errors.Is(err, bucket.ErrChanged) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, nil
}

// discard deletes the keys that a failed writer stored, below the prefix of repo, when err is ErrRepoDeleted, and
// drops the caches of repo. It returns err.
func (s *Service) discard(ctx context.Context, repo Repo, err error, keys ...string) error {
	if !errors.Is(err, meta.ErrRepoDeleted) {
		return err
	}
	if prefix, perr := repoPrefix(repo); perr == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
		defer cancel()
		for _, k := range keys {
			if k != "" {
				_ = s.deleteKey(ctx, prefix+"/"+k)
			}
		}
	}
	s.Forget(repo, nil)
	return err
}

func entryKeys(e midx.Entry) []string {
	keys := []string{e.Key, e.Graph, e.Sizes}
	for _, p := range e.Packs {
		keys = append(keys, p.FileKey(), p.IdxKey())
	}
	return keys
}

// PutOpLive is PutOp that calls live after the object is stored, and deletes the object when live fails with
// ErrRepoDeleted. The caller passes the workspace fence check as live.
func (s *Service) PutOpLive(ctx context.Context, ws string, kind OpKind, id string, data []byte, live func(context.Context) error) error {
	key, err := opKey(ws, kind, id)
	if err != nil {
		return err
	}
	if len(data) > MaxOpBytes {
		return ErrTooLarge
	}
	created, err := s.st.Create(ctx, key, data)
	if err != nil || live == nil {
		return err
	}
	if err := live(ctx); err != nil {
		if created && errors.Is(err, meta.ErrRepoDeleted) {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
			defer cancel()
			_ = s.deleteKey(dctx, key)
			s.opcache.removeIf(func(k any) bool { return k == key }, nil)
		}
		return err
	}
	return nil
}

// Forget drops the cache entries and the counters of repo and of the op logs of workspaces.
func (s *Service) Forget(repo Repo, workspaces []string) {
	name := repo.String()
	s.maint.Delete(name)
	s.manifestQueues.Delete(name)
	s.tailAgain.Delete(name)
	s.forgetShrink(repo)
	s.stats.mu.Lock()
	delete(s.stats.layers, name)
	delete(s.stats.native, name)
	delete(s.stats.oldestDue, name)
	delete(s.stats.reported, name)
	if p, err := repoPrefix(repo); err == nil {
		s.nst.repos.Delete(p)
		s.converting.Delete(p)
		s.nself.Delete(p)
		delete(s.stats.keptCycle, p+"/walks")
		delete(s.stats.keptCycle, p+"/trees")
		s.mu.Lock()
		for _, dir := range []string{"/walks", "/trees"} {
			if s.pruning[p+dir] {
				s.pruneGen[p+dir]++
			}
		}
		delete(s.pruned, p+"/walks")
		delete(s.pruned, p+"/trees")
		delete(s.pruneNext, p+"/walks")
		delete(s.pruneNext, p+"/trees")
		s.mu.Unlock()
	}
	s.stats.mu.Unlock()
	if p, err := repoPrefix(repo); err == nil {
		s.forgetPrefix(p)
	}
	if len(workspaces) == 0 {
		return
	}
	ops := make([]string, len(workspaces))
	for i, ws := range workspaces {
		ops[i] = "ops/" + ws + "/"
	}
	s.opcache.removeIf(func(k any) bool {
		key, _ := k.(string)
		return slices.ContainsFunc(ops, func(p string) bool { return strings.HasPrefix(key, p) })
	}, nil)
}

func (s *Service) forgetPrefix(p string) {
	under := func(k string) bool {
		return strings.HasPrefix(k, p+"/") || strings.HasPrefix(k, "sz|"+p+"/") || strings.HasPrefix(k, "cg|"+p+"/")
	}
	s.hcache.removeIf(func(k any) bool { key, _ := k.(string); return under(key) }, nil)
	s.scache.removeIf(func(k any) bool { b, ok := k.(blockKey); return ok && under(b.layer) }, nil)
	s.icache.removeIf(func(k any) bool {
		switch k := k.(type) {
		case string:
			return under(k)
		case blockKey:
			return under(k.layer)
		}
		return false
	}, nil)
	s.ocache.removeIf(func(k any) bool { o, ok := k.(objKey); return ok && o.prefix == p }, nil)
	s.rcache.dropPrefix(p + "/")
	s.forgetWalks(p)
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < len(s.order); {
		k := s.order[i]
		if !strings.HasPrefix(k, p+"|") {
			i++
			continue
		}
		e := s.open[k]
		s.openBytes -= e.charged
		if e.meta {
			s.metaBytes -= e.charged
		}
		e.cached = false
		delete(s.open, k)
		s.order = slices.Delete(s.order, i, i+1)
	}
}

func (c *rangeCache) dropPrefix(prefix string) {
	c.c.removeIf(func(k any) bool { return strings.HasPrefix(k.(rangeKey).pack, prefix) }, func() { c.epoch.Add(1) })
}

// WithRepoLock runs f while it holds the maintenance lock of repo in this process.
func (s *Service) WithRepoLock(ctx context.Context, repo Repo, f func() error) error {
	return s.locked(ctx, repo, f)
}
