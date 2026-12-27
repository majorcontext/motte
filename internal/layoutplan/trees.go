package layoutplan

import (
	"context"
	"errors"
	"sync"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

var ErrTooLarge = errors.New("the repository has more files than the plan holds")

const (
	modeDir  = 0o40000
	modeLink = 0o160000
	// maxEntries bounds the entries of all trees that a plan holds.
	maxEntries = 4 << 20
	// headEntries bounds the entries of the tree of the commit.
	headEntries = 1 << 19
	// headBytes bounds the trees of the commit as stored, whose names the bulk read holds until it ends.
	headBytes = 256 << 20
)

// item is one entry of a tree: a directory or a file.
type item struct {
	sha  gitpack.SHA
	dir  bool
	size int64
}

// trees holds each tree that the plan read once, without the names.
type trees struct {
	svc  *store.Service
	repo store.Repo

	mu   sync.Mutex
	at   map[gitpack.SHA][]item
	held int
	// limit bounds held.
	limit int
}

func (t *trees) add(ts []store.Tree) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tr := range ts {
		if _, ok := t.at[tr.SHA]; ok {
			continue
		}
		items := make([]item, 0, len(tr.Entries))
		for _, e := range tr.Entries {
			if e.Mode != modeLink {
				items = append(items, item{e.SHA, e.Mode == modeDir, e.Size})
			}
		}
		t.at[tr.SHA] = items
		if t.held += len(tr.Entries); t.held > t.limit {
			return ErrTooLarge
		}
	}
	return nil
}

// loadAll reads the tree root and all trees below it in one bulk read.
func (t *trees) loadAll(ctx context.Context, root gitpack.SHA) error {
	ts, err := t.svc.TreeBulk(ctx, t.repo, root, headEntries, func(size int64) error {
		if size > headBytes {
			return ErrTooLarge
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := t.add(ts); err != nil {
		return err
	}
	if len(t.absent([]gitpack.SHA{root})) > 0 {
		return ErrTooLarge
	}
	for _, items := range t.at {
		for _, it := range items {
			if _, ok := t.at[it.sha]; it.dir && !ok {
				return ErrTooLarge
			}
		}
	}
	return nil
}

func (t *trees) absent(shas []gitpack.SHA) (out []gitpack.SHA) {
	seen := map[gitpack.SHA]bool{}
	for _, sha := range shas {
		if _, ok := t.at[sha]; !ok && !seen[sha] {
			seen[sha] = true
			out = append(out, sha)
		}
	}
	return out
}

// load reads the trees at and below root that no earlier load read, one level at a time.
func (t *trees) load(ctx context.Context, root gitpack.SHA) error {
	for level := t.absent([]gitpack.SHA{root}); len(level) > 0; {
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(atOnce)
		for _, sha := range level {
			g.Go(func() error {
				ts, err := t.svc.TreeBulk(gctx, t.repo, sha, 1, func(int64) error { return nil })
				if err != nil {
					return err
				}
				return t.add(ts[:1])
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		var next []gitpack.SHA
		for _, sha := range level {
			for _, it := range t.at[sha] {
				if it.dir {
					next = append(next, it.sha)
				}
			}
		}
		level = t.absent(next)
	}
	return nil
}

// files calls fn with each file below root in path order, and with a file of a directory that has several paths once for
// each path. Few trees can have very many paths.
func (t *trees) files(root gitpack.SHA, fn func(item)) error {
	seen := 0
	var walk func(gitpack.SHA) error
	walk = func(dir gitpack.SHA) error {
		for _, it := range t.at[dir] {
			if seen++; seen > maxEntries {
				return ErrTooLarge
			}
			if !it.dir {
				fn(it)
			} else if err := walk(it.sha); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(root)
}

// small returns the names of the small files below root in path order, each once.
func (t *trees) small(root gitpack.SHA) (out []gitpack.SHA) {
	seen := map[gitpack.SHA]bool{}
	var walk func(gitpack.SHA)
	walk = func(dir gitpack.SHA) {
		for _, it := range t.at[dir] {
			if seen[it.sha] || !it.dir && it.size > smallFile {
				continue
			}
			seen[it.sha] = true
			if it.dir {
				walk(it.sha)
			} else {
				out = append(out, it.sha)
			}
		}
	}
	walk(root)
	return out
}
