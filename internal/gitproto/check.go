package gitproto

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	checkWindow = 256
	checkNames  = 16384
)

// BrokenError names an object that Commit reaches and that Objects lacks, for ErrNotFound, or that is not what its name
// says there, for ErrMalformed. Commit is Object when the walk of the history cannot read it, and the name of Wants when
// that is a tag. A copy of Commit then brings Object.
type BrokenError struct {
	Commit, Object gitpack.SHA
	Err            error
}

func (e *BrokenError) Error() string {
	return fmt.Sprintf("commit %s reaches %s: %v", e.Commit, e.Object, e.Err)
}

func (e *BrokenError) Unwrap() error { return e.Err }

// Check reads what Wants reach, less what Proven reach, and finds what of it Objects lacks. A commit that
// Objects holds says nothing about that: a client can store a commit without its trees.
//
// It reads each commit and each tree, and looks up the name of each file without a read. A file entry can name an
// object of any type, as in a received pack, and the check does not follow it. It does follow the same object where a
// directory names it.
type Check struct {
	Objects Objects
	Wants   []gitpack.SHA
	Proven  []gitpack.SHA
	// Most bounds the names that the sets hold. Zero takes MaxTracked.
	Most int
	// Window is how many commits one step checks. Zero takes the default.
	Window int
}

// Run answers no error when Objects holds all of it. It calls proven after each step with one more commit that Objects
// holds with all that it reaches, so a later Check with these in Proven goes on from there. It answers ErrTooLarge when
// the commits, their parents and the names that one commit adds pass Most.
func (u *Check) Run(ctx context.Context, proven func(gitpack.SHA) error) error {
	c := checker{&collector{objs: u.Objects, ctx: ctx, most: u.Most}}
	wants, err := c.peel(u.Wants)
	if err != nil {
		return err
	}
	held, err := u.Objects.Has(ctx, u.Proven)
	if err != nil {
		return err
	}
	var from []gitpack.SHA
	for i, ok := range held {
		if ok {
			from = append(from, u.Proven[i])
		}
	}
	if from, err = c.peel(from); err != nil {
		return err
	}
	if _, err := c.walkCommits(wants, from); err != nil {
		var lost *lostCommit
		switch {
		case !errors.As(err, &lost):
			return err
		case errors.Is(err, errNotCommit):
			return &BrokenError{Commit: lost.sha, Object: lost.sha, Err: ErrMalformed}
		}
		return &BrokenError{Commit: lost.sha, Object: lost.sha, Err: ErrNotFound}
	}
	left, window := c.oldestFirst(wants...), cmp.Or(u.Window, checkWindow)
	room := (c.bound() - len(c.commits) - c.parentRefs) / 2
	fresh := true
	for len(left) > 0 {
		step := left[:min(window, len(left))]
		if len(c.skip)+len(c.sent) > room {
			fresh = true
		}
		err := c.step(step, fresh)
		if errors.Is(err, ErrTooLarge) && (len(step) > 1 || !fresh) {
			fresh, window = true, max(window/4, 1)
			continue
		}
		if err != nil {
			return err
		}
		// Each commit comes after its parents, so the last one of a step has all that it reaches in the steps until now.
		if err := proven(step[len(step)-1].sha); err != nil {
			return err
		}
		left, fresh = left[len(step):], false
	}
	return nil
}

// checker holds the trees that it followed in skip of the collector and the names of files in sent. They are apart,
// because a name of a file proves nothing of what the same object names as a directory.
type checker struct{ *collector }

// place is an object and the commit that led to it.
type place struct{ sha, by gitpack.SHA }

func (c checker) peel(names []gitpack.SHA) ([]gitpack.SHA, error) {
	out := make([]gitpack.SHA, len(names))
	for i, name := range names {
		commit, _, err := peel(c.ctx, c.objs, name)
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrIncomplete) {
			return nil, &BrokenError{Commit: name, Object: commit, Err: ErrNotFound}
		}
		if err != nil {
			return nil, err
		}
		out[i] = commit
	}
	return out, nil
}

// step checks commits whose parents outside of commits are checked. A fresh one forgets the names of the steps before
// it, so the sets follow a few steps and not the history.
func (c checker) step(commits []*commitNode, fresh bool) error {
	if fresh {
		clear(c.skip)
		clear(c.sent)
	}
	// The trees of the parents are whole, so their names need no look.
	var edges []place
	for _, n := range commits {
		for _, p := range n.parents {
			if pn := c.commits[p]; !slices.Contains(commits, pn) {
				edges = append(edges, place{pn.tree, p})
			}
		}
	}
	if _, err := c.trees(edges); err != nil {
		return err
	}
	names, roots := make([]gitpack.SHA, len(commits)), make([]place, len(commits))
	for i, n := range commits {
		names[i], roots[i] = n.sha, place{n.tree, n.sha}
	}
	next := 0
	if err := c.eachAhead(names, func(sha gitpack.SHA) error {
		want := commits[next]
		next++
		t, data, err := getMeta(c.ctx, c.objs, sha)
		if err != nil {
			return broken(place{sha, sha}, err)
		}
		n, ok := parseCommit(sha, data)
		if t != gitpack.Commit || !ok || n.tree != want.tree || !slices.Equal(n.parents, want.parents) {
			return broken(place{sha, sha}, ErrMalformed)
		}
		return nil
	}); err != nil {
		return err
	}
	files, err := c.trees(roots)
	if err != nil {
		return err
	}
	for part := range slices.Chunk(files, checkNames) {
		names := make([]gitpack.SHA, len(part))
		for i, f := range part {
			names[i] = f.sha
		}
		held, err := c.objs.Has(c.ctx, names)
		if err != nil {
			return err
		}
		if i := slices.Index(held, false); i >= 0 {
			return broken(part[i], ErrNotFound)
		}
	}
	return nil
}

func broken(at place, err error) error {
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrMalformed) {
		return &BrokenError{Commit: at.by, Object: at.sha, Err: err}
	}
	return err
}

// trees reads the trees of roots that it did not read before, and returns the files in them that no earlier tree named.
func (c checker) trees(roots []place) (files []place, err error) {
	visit := func(level []place, p place) []place {
		if _, ok := c.skip[p.sha]; ok {
			return level
		}
		c.skip[p.sha] = struct{}{}
		return append(level, p)
	}
	var level []place
	for _, r := range roots {
		level = visit(level, r)
	}
	for len(level) > 0 {
		names, next, at := make([]gitpack.SHA, len(level)), []place(nil), 0
		for i, p := range level {
			names[i] = p.sha
		}
		if err := c.eachAhead(names, func(sha gitpack.SHA) error {
			by := level[at].by
			at++
			t, data, err := getMeta(c.ctx, c.objs, sha)
			if err == nil && t != gitpack.Tree {
				err = ErrMalformed
			}
			if err == nil {
				err = EachEntry(data, func(mode uint32, child gitpack.SHA) {
					switch _, known := c.sent[child]; {
					case mode == 0o160000 || c.tracked():
					case mode == 0o40000:
						next = visit(next, place{child, by})
					case !known:
						c.sent[child] = struct{}{}
						files = append(files, place{child, by})
					}
				})
			}
			if err != nil {
				return broken(place{sha, by}, err)
			}
			if c.tracked() {
				return c.limit()
			}
			return nil
		}); err != nil {
			return nil, err
		}
		level = next
	}
	return files, nil
}
