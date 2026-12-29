package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

const (
	// maxNameSteps bounds the work of the check of one push. A step is nameStepBytes of an object that the check looks
	// through, once for each path that names it, or one parent of a comparison.
	maxNameSteps  = 1 << 24
	nameStepBytes = 32
	// heldStepBytes are the bytes that a read from the repository holds for one step, each time that it holds others.
	heldStepBytes = 256
	// heldSteps are the steps of each time that a read from the repository holds other bytes, whatever their count.
	heldSteps = 16
	// readNameSteps is what a read from the repository costs beside its bytes.
	readNameSteps = 1024
	// maxNameDepth is the deepest tree of a push that is compared.
	maxNameDepth = 1024
	// maxNameHeld bounds what the comparisons hold beside the objects of the push.
	maxNameHeld = 16 << 20
	// lookBytes, dirBytes and doneBytes are the memory of an entry that needs a look beside its name, of the tree that a
	// parent has there, and of a comparison that is done.
	lookBytes, dirBytes, doneBytes = 256, 32, 128
)

// NameError is a pushed tree entry whose name gitpack.RefusedName refuses.
type NameError struct{ Path string }

func (e *NameError) Error() string { return "store: refused name of a tree entry: " + e.Path }

func (e *NameError) Is(target error) bool { return target == ErrInvalid }

// treeEntry is one entry of a tree. mode has no leading zero, which an old tree can have.
type treeEntry struct {
	mode, name []byte
	sha        gitpack.SHA
	dir        bool
}

// eachEntry calls fn for each entry of a tree until fn returns an error.
func eachEntry(data []byte, fn func(treeEntry) error) error {
	for len(data) > 0 {
		sp, nul := bytes.IndexByte(data, ' '), bytes.IndexByte(data, 0)
		if sp < 0 || nul < sp || len(data) < nul+21 {
			return ErrInvalid
		}
		e := treeEntry{mode: bytes.TrimLeft(data[:sp], "0"), name: data[sp+1 : nul]}
		e.dir = string(e.mode) == "40000"
		copy(e.sha[:], data[nul+1:])
		if err := fn(e); err != nil {
			return err
		}
		data = data[nul+21:]
	}
	return nil
}

// place is a directory of a walk. It links to the directory above, so a path costs memory only in an error.
type place struct {
	up   *place
	name []byte
}

// path is the path of name under p, short enough for a message.
func (p *place) path(name []byte) string {
	dir := ""
	for ; p != nil && p.up != nil && len(dir) <= gitpack.MaxShownPath; p = p.up {
		dir = string(p.name) + "/" + dir
	}
	return gitpack.ShowPath(dir, string(name))
}

// nameCheck compares the trees of a push that hold a refused name with the trees of the parent commits.
type nameCheck struct {
	ctx context.Context
	// read calls held with the bytes that a read holds, before each time that it holds others.
	read func(sha gitpack.SHA, held func(int64) error) (gitpack.Type, []byte, error)
	own  map[gitpack.SHA]gitpack.Object
	// open are the trees of the push that hold a refused name and that the repository does not hold. above are those
	// and the trees of the push that reach one.
	open, above map[gitpack.SHA]bool
	// met are the trees of open that a commit of the push reaches.
	met map[gitpack.SHA]bool
	// roots are the trees of the parent commits that the check read.
	roots map[gitpack.SHA]gitpack.SHA
	// done names each comparison by a digest, because its parents have no limit of their own.
	done  map[[sha256.Size]byte]struct{}
	steps int
	held  int
}

// refusedName returns the first entry of a tree with a refused name, and nil when it has none.
func refusedName(data []byte) *NameError {
	var bad *NameError
	_ = eachEntry(data, func(e treeEntry) error {
		if !gitpack.RefusedName(string(e.name)) {
			return nil
		}
		bad = &NameError{gitpack.ShowPath("", string(e.name))}
		return bad
	})
	return bad
}

// checkNames refuses a push that adds a tree entry with a refused name. An entry is not new when the repository holds
// its tree, or when a parent of the commit has the same entry at the same path. So a commit on top of an old one that
// has such an entry passes while it leaves the entry alone. reserve is called with the most bytes that the comparisons
// hold, before the first one.
func checkNames(ctx context.Context, objs []gitpack.Object, has func([]gitpack.SHA) ([]bool, error), reserve func(int64) error, read func(gitpack.SHA, func(int64) error) (gitpack.Type, []byte, error)) error {
	var found []gitpack.SHA
	for _, o := range objs {
		if o.Type != gitpack.Tree {
			continue
		}
		if refusedName(o.Data) != nil {
			found = append(found, gitpack.Hash(o.Type, o.Data))
		}
	}
	if len(found) == 0 {
		return nil
	}
	held, err := has(found)
	if err != nil {
		return err
	}
	c := &nameCheck{ctx: ctx, read: read, own: make(map[gitpack.SHA]gitpack.Object, len(objs)), open: map[gitpack.SHA]bool{}, above: map[gitpack.SHA]bool{}, met: map[gitpack.SHA]bool{}, roots: map[gitpack.SHA]gitpack.SHA{}, done: map[[sha256.Size]byte]struct{}{}}
	for i, sha := range found {
		if !held[i] {
			c.open[sha] = true
		}
	}
	if len(c.open) == 0 {
		return nil
	}
	if err := reserve(maxNameHeld); err != nil {
		return err
	}
	for _, o := range objs {
		c.own[gitpack.Hash(o.Type, o.Data)] = o
	}
	for _, o := range objs {
		if o.Type == gitpack.Commit {
			if err := c.commit(o.Data); err != nil {
				return err
			}
		}
	}
	for _, sha := range found {
		if c.open[sha] && !c.met[sha] {
			return refusedName(c.own[sha].Data)
		}
	}
	return nil
}

func (c *nameCheck) step(n int) error {
	if c.steps += n; c.steps > maxNameSteps {
		return ErrTooLarge
	}
	return c.ctx.Err()
}

// scan charges a look through data.
func (c *nameCheck) scan(data []byte) error { return c.step(1 + len(data)/nameStepBytes) }

// hold counts n more bytes that the check holds.
func (c *nameCheck) hold(n int) error {
	if c.held += n; c.held > maxNameHeld {
		return ErrTooLarge
	}
	return nil
}

func (c *nameCheck) commit(data []byte) error {
	if err := c.scan(data); err != nil {
		return err
	}
	n, ok := midx.ParseCommit(midx.SHA{}, data)
	if !ok {
		return ErrInvalid
	}
	if reaches, err := c.reaches(gitpack.SHA(n.Tree), 0); err != nil || !reaches {
		return err
	}
	var trees []gitpack.SHA
	seen := map[gitpack.SHA]bool{{}: true}
	for _, p := range n.Parents {
		tree, err := c.root(gitpack.SHA(p))
		if err != nil {
			return err
		}
		if seen[tree] {
			continue
		}
		if err := c.hold(2 * dirBytes); err != nil {
			return err
		}
		seen[tree], trees = true, append(trees, tree)
	}
	err := c.tree(gitpack.SHA(n.Tree), trees, &place{}, 0)
	c.held -= len(trees) * 2 * dirBytes
	return err
}

// root returns the tree of a parent commit, zero when the commit is absent or does not parse.
func (c *nameCheck) root(sha gitpack.SHA) (gitpack.SHA, error) {
	if tree, ok := c.roots[sha]; ok {
		return tree, c.step(1)
	}
	data, err := c.object(sha, gitpack.Commit)
	if err != nil {
		return gitpack.SHA{}, err
	}
	var tree gitpack.SHA
	if n, ok := midx.ParseCommit(midx.SHA(sha), data); ok {
		tree = gitpack.SHA(n.Tree)
	}
	c.roots[sha] = tree
	return tree, nil
}

// object returns an object of the push or of the repository, and no bytes when neither holds it with this type. It
// charges the look through the object, also when the type is another one.
func (c *nameCheck) object(sha gitpack.SHA, want gitpack.Type) ([]byte, error) {
	o, ok := c.own[sha]
	if !ok {
		if err := c.step(readNameSteps); err != nil {
			return nil, err
		}
		t, data, err := c.read(sha, func(held int64) error { return c.step(heldSteps + int(held/heldStepBytes)) })
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		o = gitpack.Object{Type: t, Data: data}
	}
	if err := c.scan(o.Data); err != nil || o.Type != want {
		return nil, err
	}
	return o.Data, nil
}

// reaches fills above for the tree sha of the push.
func (c *nameCheck) reaches(sha gitpack.SHA, depth int) (bool, error) {
	if known, ok := c.above[sha]; ok {
		return known, nil
	}
	o, ok := c.own[sha]
	if !ok || o.Type != gitpack.Tree {
		return false, nil
	}
	if depth > maxNameDepth {
		return false, ErrTooLarge
	}
	if err := c.scan(o.Data); err != nil {
		return false, err
	}
	reaches := c.open[sha]
	err := eachEntry(o.Data, func(e treeEntry) error {
		if !e.dir {
			return nil
		}
		below, err := c.reaches(e.sha, depth+1)
		reaches = reaches || below
		return err
	})
	c.above[sha] = reaches
	return reaches, err
}

// look is an entry that a comparison needs, with what the parents have under its name.
type look struct {
	treeEntry
	same bool
	dirs []gitpack.SHA
}

// tree compares the tree sha at the path at with the trees that the parents have there.
func (c *nameCheck) tree(sha gitpack.SHA, parents []gitpack.SHA, at *place, depth int) error {
	if !c.above[sha] || slices.Contains(parents, sha) {
		return nil
	}
	if depth > maxNameDepth {
		return ErrTooLarge
	}
	if err := c.step(1 + len(parents)); err != nil {
		return err
	}
	digest := sha256.New()
	digest.Write(sha[:])
	for _, p := range parents {
		digest.Write(p[:])
	}
	key := [sha256.Size]byte(digest.Sum(nil))
	if _, ok := c.done[key]; ok {
		return nil
	}
	if err := c.hold(doneBytes); err != nil {
		return err
	}
	c.done[key] = struct{}{}
	if c.open[sha] {
		c.met[sha] = true
	}
	before := c.held
	looks, err := c.looks(sha, parents)
	if err != nil {
		return err
	}
	mine := c.held - before
	for _, l := range looks {
		if l.same {
			continue
		}
		if gitpack.RefusedName(string(l.name)) {
			return &NameError{at.path(l.name)}
		}
		if err := c.tree(l.sha, l.dirs, &place{up: at, name: l.name}, depth+1); err != nil {
			return err
		}
	}
	c.held -= mine
	return nil
}

// looks returns the entries of a tree that have a refused name or reach one, with what each parent has there.
func (c *nameCheck) looks(sha gitpack.SHA, parents []gitpack.SHA) ([]look, error) {
	var looks []look
	byName := map[string]int{}
	own := c.own[sha].Data
	if err := c.scan(own); err != nil {
		return nil, err
	}
	err := eachEntry(own, func(e treeEntry) error {
		if !(c.open[sha] && gitpack.RefusedName(string(e.name))) && !(e.dir && c.above[e.sha]) {
			return nil
		}
		byName[string(e.name)] = len(looks)
		looks = append(looks, look{treeEntry: e})
		return c.hold(lookBytes + len(e.name))
	})
	if err != nil {
		return nil, err
	}
	for _, p := range parents {
		data, err := c.object(p, gitpack.Tree)
		if err != nil {
			return nil, err
		}
		err = eachEntry(data, func(e treeEntry) error {
			i, ok := byName[string(e.name)]
			if !ok {
				return nil
			}
			l := &looks[i]
			l.same = l.same || e.sha == l.sha && bytes.Equal(e.mode, l.mode)
			if l.same || !e.dir {
				return nil
			}
			if err := c.step(1 + len(l.dirs)); err != nil || slices.Contains(l.dirs, e.sha) {
				return err
			}
			l.dirs = append(l.dirs, e.sha)
			return c.hold(dirBytes)
		})
		if err != nil {
			return nil, err
		}
	}
	return looks, nil
}
