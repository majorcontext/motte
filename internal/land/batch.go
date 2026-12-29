package land

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/linemerge"
)

// The limits of a Batch whose Options leave them zero.
const (
	// DefaultMaxObjectBytes is the largest object that a land may make.
	DefaultMaxObjectBytes = gitpack.MaxObjectBytes
	// DefaultMaxChangedPaths is the most distinct leaves that one land may change.
	DefaultMaxChangedPaths = 100000
	// DefaultMaxSteps holds a land of MaxCommits commits that each change a few directories of thousands of entries.
	DefaultMaxSteps = 1 << 26
)

// Options sets the limits of a Batch. A zero field takes its default.
type Options struct {
	// MaxChangedPaths is the most distinct leaves that one land may change.
	MaxChangedPaths int
	// MaxObjectBytes is the largest object that a land may make.
	MaxObjectBytes int
	// MaxSteps is the most steps of one land: one for each entry of a tree that it compares and for each 64 bytes of
	// names, once for each path that names the tree, and some for each directory, each deep path, each tree that it
	// reads and the bytes of each line merge.
	MaxSteps int
	// RefuseNames refuses a range that adds or changes an entry with a refused name (gitpack.RefusedName).
	RefuseNames bool
}

const (
	// MaxCommits is the longest range that one land takes.
	MaxCommits = 1000
	// MaxLoggedPaths is the most paths that a log row keeps. A land that changes more is logged as overflow.
	MaxLoggedPaths = 1000
	// MaxLoggedBytes is the most bytes of paths that a log row keeps. A longer list is logged as overflow too.
	MaxLoggedBytes = 128 << 10
	// MaxRewriteBytes is the most new object data that one land may write.
	MaxRewriteBytes = 32 << 20
	// MaxConflictPaths is the most paths that a conflict names.
	MaxConflictPaths = 1000
	// MaxPathBytes is the longest path that a land changes.
	MaxPathBytes = 4096

	maxDepth = 512
	// dirSteps is what a directory costs beside its entries.
	dirSteps = 8
	// readSteps is what a read of a tree from the source costs.
	readSteps = 256
	// nameBytes and mergeBytes are the bytes of names and of line merges that cost one step.
	nameBytes, mergeBytes = 64, 16
	// heldBytes are the bytes that a read holds for one step.
	heldBytes = 256
	// heldSteps are the steps of each time that a read holds other bytes, whatever their count.
	heldSteps = 16
	// dirsPerPath times the most changed paths is the most directories above the changed paths of a land.
	dirsPerPath = 4
	// maxPathBytes bounds the changed paths of a land together.
	maxPathBytes = 32 << 20
	// maxChainBytes bounds the commits of a range together.
	maxChainBytes = MaxRewriteBytes
	// maxTreeCache is the tree data that a batch keeps parsed before it forgets it.
	maxTreeCache = 16 << 20
	// maxOpenBytes bounds the entries of the directories that a walk is in. It holds the two sides of any one directory.
	maxOpenBytes = 96 << 20
	// entryBytes is the memory of a parsed entry beside its name.
	entryBytes = 64
	// headerBytes is the memory of a parsed header beside its text.
	headerBytes = 32
	// changeBytes is the memory of a change and of its places in the sets of a land beside its path.
	changeBytes = 512
)

// Source reads stored objects. before gets the bytes that the read holds, before each time that it holds others: once for
// an object that is stored whole, and for a delta also its base and its parts. A call can be lower than an earlier one.
type Source interface {
	Get(ctx context.Context, sha gitpack.SHA, before func(size int64) error) (gitpack.Type, []byte, error)
}

// History emits every path that the stored lands changed from base up to the tip at the start of the batch. It
// reports ok false, and emits nothing, when the stored lands cannot answer. The caller then diffs trees. An error of emit ends the call and is returned.
type History func(ctx context.Context, base gitpack.SHA, emit func(path string) error) (ok bool, err error)

// Landed is one land of a batch. Paths holds the changed leaves, and is nil with Overflow set when there are more
// than MaxLoggedPaths or MaxLoggedBytes.
type Landed struct {
	Old, New    gitpack.SHA
	FastForward bool
	Noop        bool
	Commits     []Mapped
	Paths       []string
	Overflow    bool
}

// Mapped is a commit of the range and the commit that replaced it.
type Mapped struct{ Old, New gitpack.SHA }

// ConflictError is a change that touches a path that also changed since its base.
type ConflictError struct{ Paths []string }

func (e *ConflictError) Error() string { return "land: conflict on " + strings.Join(e.Paths, ", ") }

// StaleError is a land whose tree is not the tree that the caller expected. Tree is the tree that the land would make.
type StaleError struct{ Tree gitpack.SHA }

func (e *StaleError) Error() string { return "land: the land would make tree " + e.Tree.String() }

// Batch lands changes one after the other on a running tip, and holds the objects that it makes until the caller
// stores them. A later land of the batch sees the earlier ones. A Batch is for one goroutine.
type Batch struct {
	src   Source
	grow  func(retained int64) error
	hist  History
	start gitpack.SHA
	tip   gitpack.SHA
	done  []Landed

	objs     []gitpack.Object
	byID     map[gitpack.SHA]int
	bytes    int
	mark     int
	markSize int
	loaded   int64
	trees    map[gitpack.SHA][]Entry
	produced map[gitpack.SHA][]Entry
	diffs    map[gitpack.SHA]diffResult
	// cached and cachedBytes count the paths of diffs.
	cached, cachedBytes int
	tooBig              bool
	merging             map[string]struct{}
	maxPaths            int
	maxObj              int
	maxSteps            int

	steps, spent          int
	depth, openBytes      int
	treeBytes, chainBytes int
	// treeLoaded is the part of loaded that trees holds.
	treeLoaded int64
	// checkNames makes a diff refuse an added or changed entry with a refused name.
	checkNames, refuseNames bool
}

// written refuses a land that made more than MaxRewriteBytes.
func (b *Batch) written() error {
	if b.bytes-b.markSize > MaxRewriteBytes {
		return ErrTooLarge
	}
	return nil
}

// diffResult is the paths that differ between a base and the start tip.
type diffResult struct {
	paths []string
	bytes int
}

func orDefault(n, def int) int {
	if n > 0 {
		return n
	}
	return def
}

// NewBatch starts a batch on tip. grow is told how many bytes the batch holds before each read, and may refuse. hist
// answers the stored lands since a base.
func NewBatch(src Source, grow func(retained int64) error, tip gitpack.SHA, hist History, opts Options) *Batch {
	return &Batch{refuseNames: opts.RefuseNames, maxPaths: orDefault(opts.MaxChangedPaths, DefaultMaxChangedPaths), maxObj: orDefault(opts.MaxObjectBytes, DefaultMaxObjectBytes), maxSteps: orDefault(opts.MaxSteps, DefaultMaxSteps), src: src, grow: grow, hist: hist, start: tip, tip: tip, byID: map[gitpack.SHA]int{},
		trees: map[gitpack.SHA][]Entry{}, produced: map[gitpack.SHA][]Entry{}, diffs: map[gitpack.SHA]diffResult{}}
}

// Tip is the tip after the lands so far.
func (b *Batch) Tip() gitpack.SHA { return b.tip }

// Objects returns the objects that the lands made, in the order made.
func (b *Batch) Objects() []gitpack.Object { return b.objs }

// Bytes is the size of the objects that the lands made.
func (b *Batch) Bytes() int { return b.bytes }

// Steps is the steps of the lands so far, with those that failed (see Options.MaxSteps).
func (b *Batch) Steps() int { return b.spent + b.steps }

func (b *Batch) put(t gitpack.Type, data []byte) gitpack.SHA {
	sha := gitpack.Hash(t, data)
	if _, ok := b.byID[sha]; !ok {
		b.byID[sha] = len(b.objs)
		b.objs = append(b.objs, gitpack.Object{Type: t, Data: data})
		b.bytes += len(data)
	}
	if len(data) > b.maxObj {
		b.tooBig = true
	}
	return sha
}

func (b *Batch) get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	if i, ok := b.byID[sha]; ok {
		return b.objs[i].Type, b.objs[i].Data, b.step(len(b.objs[i].Data) / nameBytes)
	}
	return b.read(ctx, sha, math.MaxInt64)
}

// read reads an object from the source. The bytes that the read holds cost steps each time that it holds others, so every
// link of a chain of deltas counts, and their peak counts as memory. A read that would hold more than most ends with
// linemerge.ErrTooLarge.
func (b *Batch) read(ctx context.Context, sha gitpack.SHA, most int64) (gitpack.Type, []byte, error) {
	var peak int64
	keep := func(bytes int64) error {
		more := max(bytes-peak, 0)
		peak += more
		return b.charge(more)
	}
	hold := func(bytes int64) error {
		if bytes > most {
			return linemerge.ErrTooLarge
		}
		if err := b.step(heldSteps + int(bytes/heldBytes)); err != nil {
			return err
		}
		return keep(bytes)
	}
	t, data, err := b.src.Get(ctx, sha, hold)
	if err == nil {
		err = cmp.Or(b.step(len(data)/nameBytes), keep(int64(len(data))))
	}
	// The land keeps the object, and not what the read held beside it.
	b.loaded += int64(len(data)) - peak
	return t, data, err
}

// charge counts size bytes that the land holds and tells grow the total.
func (b *Batch) charge(size int64) error {
	b.loaded += size
	return b.grow(int64(b.bytes) + b.loaded + int64(b.openBytes) + int64(b.cachedBytes))
}

func (b *Batch) commit(ctx context.Context, sha gitpack.SHA) (Commit, error) {
	t, data, err := b.get(ctx, sha)
	if err != nil {
		return Commit{}, fmt.Errorf("commit %s: %w", sha, err)
	}
	if t != gitpack.Commit {
		return Commit{}, Invalid(sha.String() + " is not a commit")
	}
	c, err := ParseCommit(data)
	if err != nil {
		return Commit{}, err
	}
	c.size = len(data) + headerBytes*len(c.extra)
	return c, b.charge(int64(c.size - len(data)))
}

type link struct {
	sha gitpack.SHA
	c   Commit
}

// walk returns the commits after base up to head, oldest first. Each has one parent.
func (b *Batch) walk(ctx context.Context, base, head gitpack.SHA) ([]link, error) {
	var rev []link
	for cur := head; cur != base; {
		if len(rev) == MaxCommits {
			return nil, Invalid(fmt.Sprintf("the range has more than %d commits", MaxCommits))
		}
		c, err := b.commit(ctx, cur)
		if err != nil {
			return nil, err
		}
		switch len(c.Parents) {
		case 1:
		case 0:
			return nil, Invalid("base is not an ancestor of head")
		default:
			return nil, Invalid("commit " + cur.String() + " is a merge")
		}
		if b.chainBytes += c.size; b.chainBytes > maxChainBytes {
			return nil, ErrTooLarge
		}
		rev = append(rev, link{cur, c})
		cur = c.Parents[0]
	}
	slices.Reverse(rev)
	return rev, nil
}

// Land lands base..head on the running tip. A head that descends from the tip moves the ref to head as it is. Any
// other range is rebuilt on the tip with the commit time when. It returns a *ConflictError when a path of the range
// also changed since base, and Invalid or ErrTooLarge when the range cannot land. A failed land leaves no trace.
func (b *Batch) Land(ctx context.Context, base, head gitpack.SHA, when time.Time) (Landed, error) {
	return b.LandExpecting(ctx, base, head, when, nil)
}

// LandExpecting is Land that also returns a *StaleError, and moves nothing, when expect is set and the tree of the
// commit that head becomes differs from it. The check follows the conflict check.
func (b *Batch) LandExpecting(ctx context.Context, base, head gitpack.SHA, when time.Time, expect *gitpack.SHA) (Landed, error) {
	b.trees, b.produced = b.produced, map[gitpack.SHA][]Entry{}
	b.loaded, b.tooBig = 0, false
	b.spent, b.steps, b.treeBytes, b.treeLoaded, b.chainBytes = b.spent+b.steps, 0, 0, 0, 0
	b.mark, b.markSize = len(b.objs), b.bytes
	l, err := b.land(ctx, base, head, when, expect)
	if err == nil && b.tooBig {
		err = ErrTooLarge
	}
	if err != nil {
		for _, o := range b.objs[b.mark:] {
			delete(b.byID, gitpack.Hash(o.Type, o.Data))
		}
		b.objs, b.bytes = b.objs[:b.mark], b.markSize
		return Landed{}, err
	}
	if !l.Noop {
		b.done = append(b.done, l)
		b.tip = l.New
	}
	return l, nil
}

func (b *Batch) land(ctx context.Context, base, head gitpack.SHA, when time.Time, expect *gitpack.SHA) (Landed, error) {
	if base == head {
		return Landed{}, Invalid("base and head are the same commit")
	}
	baseCommit, err := b.commit(ctx, base)
	if err != nil {
		return Landed{}, err
	}
	chain, err := b.walk(ctx, base, head)
	if err != nil {
		return Landed{}, err
	}
	if head == b.tip {
		tip, err := b.commit(ctx, head)
		if err != nil {
			return Landed{}, err
		}
		return Landed{Old: head, New: head, Noop: true}, stale(expect, tip.Tree)
	}
	held := slices.IndexFunc(chain, func(l link) bool { return l.sha == b.tip })
	for _, l := range chain[held+1:] {
		if l.c.conflict {
			return Landed{}, conflicted(l.sha)
		}
	}
	if b.tip == base || held >= 0 {
		return b.fastForward(ctx, head, baseCommit, chain, expect)
	}
	return b.rebase(ctx, base, baseCommit, chain, when, expect)
}

func conflicted(sha gitpack.SHA) error {
	return Invalid("commit " + sha.String() + " has a conflict that is not resolved")
}

// Check refuses commits that a ref takes without a land, by the rules of a land for a conflict that is not resolved
// and, with RefuseNames, for names. Each commit of chain has the one before it as its only parent, and the first one has
// base. One call has the limits of one land.
func (b *Batch) Check(ctx context.Context, base gitpack.SHA, chain []gitpack.SHA) error {
	b.steps = 0
	b.checkNames = b.refuseNames
	defer func() { b.checkNames = false }()
	var before gitpack.SHA
	if b.checkNames {
		var err error
		if before, err = b.checked(ctx, base, false); err != nil {
			return err
		}
	}
	for _, sha := range chain {
		tree, err := b.checked(ctx, sha, true)
		if err != nil {
			return err
		}
		if b.checkNames {
			if err := b.diff(ctx, before, tree, "", func(Change) error { return nil }); err != nil {
				return err
			}
		}
		before = tree
	}
	return nil
}

// checked returns the tree of a commit that the batch does not keep.
func (b *Batch) checked(ctx context.Context, sha gitpack.SHA, refuse bool) (gitpack.SHA, error) {
	kept := b.loaded
	t, data, err := b.get(ctx, sha)
	b.loaded = kept
	if err != nil {
		return gitpack.SHA{}, fmt.Errorf("commit %s: %w", sha, err)
	}
	tree, _, _, ok := gitpack.CommitHead(data)
	if t != gitpack.Commit || !ok {
		return gitpack.SHA{}, Invalid(sha.String() + " is not a commit")
	}
	if refuse && gitpack.HasConflict(data) {
		return gitpack.SHA{}, conflicted(sha)
	}
	return tree, nil
}

func stale(expect *gitpack.SHA, tree gitpack.SHA) error {
	if expect != nil && *expect != tree {
		return &StaleError{Tree: tree}
	}
	return nil
}

func (b *Batch) fastForward(ctx context.Context, head gitpack.SHA, baseCommit Commit, chain []link, expect *gitpack.SHA) (Landed, error) {
	if _, err := b.scan(ctx, baseCommit, chain); err != nil {
		return Landed{}, err
	}
	if err := stale(expect, chain[len(chain)-1].c.Tree); err != nil {
		return Landed{}, err
	}
	tip, err := b.commit(ctx, b.tip)
	if err != nil {
		return Landed{}, err
	}
	paths, err := b.collect(ctx, tip.Tree, chain[len(chain)-1].c.Tree, true)
	if err != nil {
		return Landed{}, err
	}
	l := Landed{Old: b.tip, New: head, FastForward: true}
	l.setPaths(paths)
	return l, nil
}

func (l *Landed) setPaths(paths []string) {
	bytes := 0
	for _, p := range paths {
		bytes += len(p)
	}
	if len(paths) > MaxLoggedPaths || bytes > MaxLoggedBytes {
		l.Overflow = true
		return
	}
	l.Paths = paths
}

// collect returns the sorted leaf paths that differ between two trees.
func (b *Batch) collect(ctx context.Context, a, c gitpack.SHA, strict bool) ([]string, error) {
	set := newPathSet(strict, b.maxPaths)
	err := b.diff(ctx, a, c, "", func(ch Change) error { return set.add(ch.Path) })
	return set.sorted(), err
}

// pathSet counts the distinct changed paths. A strict set refuses a path that is not UTF-8, because a log row keeps it.
type pathSet struct {
	seen   map[string]struct{}
	strict bool
	max    int
	bytes  int
	dirs   map[string]struct{}
}

func newPathSet(strict bool, max int) *pathSet {
	return &pathSet{seen: map[string]struct{}{}, strict: strict, max: max, dirs: map[string]struct{}{}}
}

func (p *pathSet) add(path string) error {
	if p.strict && !utf8.ValidString(path) {
		return Invalid("a changed path is not valid UTF-8")
	}
	if _, ok := p.seen[path]; !ok {
		if len(p.seen) == p.max {
			return ErrTooLarge
		}
		if p.bytes += len(path); p.bytes > maxPathBytes {
			return ErrTooLarge
		}
		p.seen[path] = struct{}{}
		for i := strings.LastIndexByte(path, '/'); i >= 0; i = strings.LastIndexByte(path[:i], '/') {
			if _, ok := p.dirs[path[:i]]; ok {
				break
			}
			p.dirs[path[:i]] = struct{}{}
		}
		if len(p.dirs) > max(dirsPerPath*p.max, maxDepth) {
			return ErrTooLarge
		}
	}
	return nil
}

func (p *pathSet) cost() int64 { return int64(p.bytes) + changeBytes*int64(len(p.seen)+len(p.dirs)) }

func (p *pathSet) sorted() []string {
	out := make([]string, 0, len(p.seen))
	for path := range p.seen {
		out = append(out, path)
	}
	slices.Sort(out)
	return out
}

// scan diffs each commit of the range against its parent, and checks the changed paths of every commit, so a path
// that one commit adds and a later one removes still counts.
func (b *Batch) scan(ctx context.Context, baseCommit Commit, chain []link) (*pathSet, error) {
	set := newPathSet(true, b.maxPaths)
	b.checkNames = b.refuseNames
	defer func() { b.checkNames = false }()
	parent := baseCommit.Tree
	for _, l := range chain {
		err := b.diff(ctx, parent, l.c.Tree, "", func(ch Change) error { return set.add(ch.Path) })
		if err != nil {
			return nil, err
		}
		parent = l.c.Tree
	}
	return set, b.charge(set.cost())
}

func (b *Batch) rebase(ctx context.Context, base gitpack.SHA, baseCommit Commit, chain []link, when time.Time, expect *gitpack.SHA) (Landed, error) {
	set, err := b.scan(ctx, baseCommit, chain)
	if err != nil {
		return Landed{}, err
	}
	paths := set.sorted()
	tipCommit, err := b.commit(ctx, b.tip)
	if err != nil {
		return Landed{}, err
	}
	hits, err := b.conflicts(ctx, base, baseCommit.Tree, tipCommit.Tree, set)
	if err != nil {
		return Landed{}, err
	}
	if !b.canMerge(hits, set) {
		return Landed{}, &ConflictError{Paths: hits[:min(len(hits), MaxConflictPaths)]}
	}
	root, prev, parent := tipCommit.Tree, b.tip, baseCommit.Tree
	out := Landed{Old: b.tip}
	for _, l := range chain {
		// The changes of one commit at a time, read again, because those of the whole range have no useful bound.
		var changes []Change
		err := b.diff(ctx, parent, l.c.Tree, "", func(ch Change) error {
			if !b.mergeable(ch) {
				return errNoMerge
			}
			changes = append(changes, ch)
			return nil
		})
		if err == nil {
			parent = l.c.Tree
			root, err = b.apply(ctx, root, changes)
		}
		if err != nil {
			if errors.Is(err, errNoMerge) {
				err = &ConflictError{Paths: hits[:min(len(hits), MaxConflictPaths)]}
			}
			return Landed{}, err
		}
		data, err := l.c.Rebuild(prev, root, when)
		if err != nil {
			return Landed{}, err
		}
		prev = b.put(gitpack.Commit, data)
		out.Commits = append(out.Commits, Mapped{Old: l.sha, New: prev})
		if err := b.written(); err != nil {
			return Landed{}, err
		}
	}
	if b.tooBig {
		return Landed{}, ErrTooLarge
	}
	if err := stale(expect, root); err != nil {
		return Landed{}, err
	}
	out.New = prev
	out.setPaths(paths)
	return out, nil
}

// conflicts returns the paths of the net tree diff between the base tree and the tip tree that clash with the paths of
// the change. The land log only narrows the work: when it names no clashing path, the diff is not read. A path that
// the log names and that the tree diff does not, such as a path that one land added and a later land removed, is not
// a conflict. The diff streams and keeps only the paths that clash. A diff of more leaves than a land may change is
// refused with ErrTooLarge, never answered from the log.
func (b *Batch) conflicts(ctx context.Context, base, baseTree, tipTree gitpack.SHA, paths *pathSet) ([]string, error) {
	c := newClash(paths, 0)
	err := b.since(ctx, base, func(p string) error {
		if err := b.changed(ctx, p); err != nil {
			return err
		}
		c.add(p)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(c.hit) == 0 {
		return nil, nil
	}
	n, leaves := newClash(paths, maxPathBytes), 0
	err = b.diff(ctx, baseTree, tipTree, "", func(ch Change) error {
		if leaves++; leaves > b.maxPaths {
			return ErrTooLarge
		}
		n.add(ch.Path)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if n.bytes > maxPathBytes {
		return nil, ErrTooLarge
	}
	return n.result(), nil
}

// since emits every path that changed between base and the running tip. The stored lands answer for the part before
// the batch when they cover base, and else a diff of the trees does, kept for the next land of the batch with the same
// base. The lands of this batch add their own paths. A path may come twice.
func (b *Batch) since(ctx context.Context, base gitpack.SHA, emit func(string) error) error {
	if base == b.tip {
		return nil
	}
	from := -1
	for i := len(b.done) - 1; i >= 0 && from < 0; i-- {
		switch base {
		case b.done[i].New:
			from = i + 1
		case b.done[i].Old:
			from = i
		}
	}
	if from < 0 {
		from = 0
		ok, err := b.before(ctx, base, emit)
		if err != nil {
			return err
		}
		if !ok {
			return b.diffTips(ctx, base, emit)
		}
	}
	for _, l := range b.done[from:] {
		if l.Overflow {
			return b.diffTips(ctx, base, emit)
		}
		for _, p := range l.Paths {
			if err := emit(p); err != nil {
				return err
			}
		}
	}
	return nil
}

// before emits the paths that changed between base and the tip at the start of the batch. It reports false when it
// cannot, and then emits nothing.
func (b *Batch) before(ctx context.Context, base gitpack.SHA, emit func(string) error) (bool, error) {
	if base == b.start {
		return true, nil
	}
	if b.hist != nil {
		if ok, err := b.hist(ctx, base, emit); ok || err != nil {
			return ok, err
		}
	}
	d, seen := b.diffs[base]
	if !seen {
		from, err := b.commit(ctx, base)
		if err != nil {
			return false, err
		}
		to, err := b.commit(ctx, b.start)
		if err != nil {
			return false, err
		}
		paths, err := b.collect(ctx, from.Tree, to.Tree, false)
		if err != nil {
			return false, err
		}
		d = diffResult{paths: paths}
		for _, p := range paths {
			d.bytes += len(p)
		}
		if b.cached+len(d.paths) > b.maxPaths || b.cachedBytes+d.bytes > maxPathBytes {
			clear(b.diffs)
			b.cached, b.cachedBytes = 0, 0
		}
		b.diffs[base] = d
		b.cached += len(d.paths)
		b.cachedBytes += d.bytes
	}
	for _, p := range d.paths {
		if err := emit(p); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (b *Batch) diffTips(ctx context.Context, base gitpack.SHA, emit func(string) error) error {
	from, err := b.commit(ctx, base)
	if err != nil {
		return err
	}
	to, err := b.commit(ctx, b.tip)
	if err != nil {
		return err
	}
	leaves := 0
	return b.diff(ctx, from.Tree, to.Tree, "", func(ch Change) error {
		if leaves++; leaves > b.maxPaths {
			return ErrTooLarge
		}
		return emit(ch.Path)
	})
}

// TreeOf returns the root tree of a commit.
func (b *Batch) TreeOf(ctx context.Context, sha gitpack.SHA) (gitpack.SHA, error) {
	c, err := b.commit(ctx, sha)
	return c.Tree, err
}
