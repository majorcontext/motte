package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	HistoryMaxCommits = 1000
	// HistoryBlobMax is the largest blob that a history pack holds; a larger one is named with its size.
	HistoryBlobMax = 1 << 20
	// historyPackBytes bounds the object bytes of one pack of an answer, so the pack, with its zlib overhead, stays
	// under the 32 MiB of a pack frame.
	historyPackBytes = 30 << 20
)

// HistoryLarge is a blob of a history window over HistoryBlobMax.
type HistoryLarge struct {
	SHA  gitpack.SHA
	Size int64
}

// History is the plan of a history pack: the window, newest first, and the objects of each pack of the answer.
type History struct {
	Commits    []gitpack.SHA
	SinceFound bool
	Complete   bool
	Packs      [][]gitpack.SHA
	Large      []HistoryLarge
	// Bytes is the object bytes of the packs, and Largest the largest object of them.
	Bytes, Largest int64
	packBytes      []int64
	cut            bool
	alone          int64
}

type historyPlan struct {
	v      *view
	rd     *Reader
	cap    int64
	held   int64
	trees  map[gitpack.SHA]Tree
	owner  map[gitpack.SHA]int
	blobs  map[gitpack.SHA]bool
	order  []gitpack.SHA
	sizes  map[gitpack.SHA]int64
	commit map[gitpack.SHA]CommitInfo
	done   map[pairKey]int
	pairs  int
	alone  int64
}

// errHistoryPlanFull ends the read of a plan that would pass its memory cap.
var errHistoryPlanFull = errors.New("store: the history plan is full")

// ErrHistoryTooLarge is a history pack whose newest commit alone passes the bounds of a build. It is also an ErrBusy,
// so a node reads the objects one at a time.
var ErrHistoryTooLarge = fmt.Errorf("%w: the newest commit passes the bounds of a history build", ErrBusy)

const (
	// historyEntryBytes is the charge of an object that a plan tracks: its entries in the owner, size and blob maps
	// and the order, the tree pair that brought it, and its place in the size lookup.
	historyEntryBytes = 256
	// historyNameBytes is the charge of an entry of the parent tree of a change while the plan matches the entries by
	// name.
	historyNameBytes = 128
	// historyPairBytes is the charge of a tree pair that a plan queues: its place in the level, in the map of the
	// pairs of the level and in the map of the pairs that the plan diffed.
	historyPairBytes = 192
)

const (
	// historyChunk is the number of commits whose diffs a plan reads together, one tree level of them all at a time, so
	// a window of n commits makes about n/historyChunk times the depth of its trees rounds of reads, not n times.
	historyChunk = 256
	// historyWalkLimit and historyWalkBytes are the inputs of the default commit walk, so a plan reuses a kept walk.
	historyWalkLimit = 1000
	historyWalkBytes = 4 << 20
)

// planHistory plans the history pack of the first-parent chain of tip: at most n commits, ending before since when the
// chain reaches it. Each commit brings the trees and blobs that it adds, and the trees and blobs of the parent side of
// each change. The plan charges 3 times each tree that it holds, twice the commit data that it reads and
// historyEntryBytes for each object that it tracks, and takes no chunk of commits that would bring the charge past
// the plan cap. When the first chunk does not fit, it plans again with a first chunk of half the commits. It takes no
// commit whose objects would bring the answer past one of its caps; of the first commit, it names the blobs that do not
// fit as large instead. A newest commit that does not fit otherwise fails the plan with ErrHistoryTooLarge.
func (s *Service) planHistory(ctx context.Context, repo Repo, tip gitpack.SHA, n int, since *gitpack.SHA, caps historyCaps) (History, error) {
	if n < 1 || n > HistoryMaxCommits {
		return History{}, ErrInvalid
	}
	v, err := s.view(ctx, repo)
	if err != nil {
		return History{}, err
	}
	if statsFrom(ctx) == nil {
		ctx, _ = WithStats(ctx)
	}
	for first := historyChunk; ; first /= 2 {
		p := &historyPlan{v: v, rd: newReader(v), cap: caps.plan, trees: map[gitpack.SHA]Tree{}, owner: map[gitpack.SHA]int{}, blobs: map[gitpack.SHA]bool{}, sizes: map[gitpack.SHA]int64{}, commit: map[gitpack.SHA]CommitInfo{}}
		h, err := p.plan(ctx, s, repo, tip, n, since, first, caps)
		if !errors.Is(err, errHistoryPlanFull) {
			return h, err
		}
		if first == 1 {
			return History{}, ErrHistoryTooLarge
		}
	}
}

func (p *historyPlan) plan(ctx context.Context, s *Service, repo Repo, tip gitpack.SHA, n int, since *gitpack.SHA, first int, caps historyCaps) (History, error) {
	h, err := p.window(ctx, s, repo, tip, n, since)
	if err != nil {
		return History{}, err
	}
	taken := len(h.Commits)
	for from, size := 0, first; from < len(h.Commits); from, size = from+size, historyChunk {
		chunk := h.Commits[from:min(from+size, len(h.Commits))]
		mark := len(p.order)
		err := p.diffChunk(ctx, from, chunk)
		if errors.Is(err, errHistoryPlanFull) && from > 0 {
			for _, sha := range p.order[mark:] {
				delete(p.owner, sha)
			}
			p.order, taken, h.cut = p.order[:mark], from, true
			break
		}
		if err != nil {
			return History{}, err
		}
	}
	h.Commits = h.Commits[:taken]
	if err := p.blobSizes(ctx); err != nil {
		return History{}, err
	}
	keep, spilled, err := p.fit(len(h.Commits), caps)
	if err != nil {
		return History{}, err
	}
	if keep < len(h.Commits) {
		h.Commits, h.cut = h.Commits[:keep], true
	}
	var packBytes int64
	var pack []gitpack.SHA
	for _, o := range p.order {
		if p.owner[o] >= keep {
			continue
		}
		size, small := p.size(o)
		if !small || spilled[o] {
			h.Large = append(h.Large, HistoryLarge{SHA: o, Size: size})
			continue
		}
		h.Bytes += size
		h.Largest = max(h.Largest, size)
		if len(pack) > 0 && packBytes+size > historyPackBytes {
			h.Packs, h.packBytes, pack, packBytes = append(h.Packs, pack), append(h.packBytes, packBytes), nil, 0
		}
		pack, packBytes = append(pack, o), packBytes+size
	}
	if len(pack) > 0 {
		h.Packs, h.packBytes = append(h.Packs, pack), append(h.packBytes, packBytes)
	}
	slices.SortFunc(h.Large, func(a, b HistoryLarge) int { return bytes.Compare(a.SHA[:], b.SHA[:]) })
	h.Complete, h.alone = !h.cut, p.alone
	return h, nil
}

type answerCost struct {
	bytes, largest int64
	objects, large int
}

func (c answerCost) with(d answerCost) answerCost {
	return answerCost{c.bytes + d.bytes, max(c.largest, d.largest), c.objects + d.objects, c.large + d.large}
}

// historyCaps are the bounds of a plan: the charge of the plan, the object bytes of the packs, the memory of the
// answer, and the encoded size of the large frame.
type historyCaps struct {
	plan, answer, hold, large int64
}

// historyLargeEntry is the most bytes that one blob takes in the JSON of the large frame.
const historyLargeEntry = 80

func (caps historyCaps) fits(c answerCost) bool {
	return c.bytes <= caps.answer && int64(c.large)*historyLargeEntry <= caps.large && historyHold(c.bytes, c.largest, c.objects, c.large) <= caps.hold
}

// fit gives the number of the commits of the window whose objects stay within the caps, and the blobs of the first
// commit that do not fit in the packs and so go to the large frame.
func (p *historyPlan) fit(commits int, caps historyCaps) (int, map[gitpack.SHA]bool, error) {
	if commits == 0 {
		return 0, nil, nil
	}
	costs := make([]answerCost, commits)
	var firstBlobs []gitpack.SHA
	for _, o := range p.order {
		i := p.owner[o]
		size, small := p.size(o)
		switch {
		case i >= commits:
		case !small:
			costs[i].large++
		case i == 0 && p.blobs[o]:
			firstBlobs = append(firstBlobs, o)
		default:
			costs[i] = costs[i].with(answerCost{size, size, 1, 0})
		}
	}
	total := costs[0]
	if !caps.fits(total) {
		return 0, nil, ErrHistoryTooLarge
	}
	spilled := map[gitpack.SHA]bool{}
	for _, o := range firstBlobs {
		size, _ := p.size(o)
		if next := total.with(answerCost{size, size, 1, 0}); len(spilled) == 0 && caps.fits(next) {
			total = next
			continue
		}
		if total = total.with(answerCost{large: 1}); !caps.fits(total) {
			return 0, nil, ErrHistoryTooLarge
		}
		spilled[o] = true
	}
	for i := 1; i < commits; i++ {
		next := total.with(costs[i])
		if len(spilled) > 0 || !caps.fits(next) {
			return i, spilled, nil
		}
		total = next
	}
	return commits, spilled, nil
}

// window follows the first parents of tip, from the commits of the default commit walk of tip and then one commit at a
// time when the chain leaves that walk.
func (p *historyPlan) window(ctx context.Context, s *Service, repo Repo, tip gitpack.SHA, n int, since *gitpack.SHA) (History, error) {
	walk, err := s.CommitWalk(ctx, repo, tip, historyWalkLimit, historyWalkBytes, func(held, footprint int64) error { return p.fits(2*held + historyReadTimes*footprint) })
	if err == nil {
		err = p.charge(2*walkBytes(walk) + int64(len(walk))*historyEntryBytes)
	}
	if errors.Is(err, errHistoryPlanFull) {
		walk, err = nil, nil
	}
	if err != nil {
		return History{}, err
	}
	for _, c := range walk {
		info, err := parseCommitInfo(gitpack.Commit, c.Data)
		if err != nil {
			return History{}, err
		}
		p.commit[c.SHA], p.sizes[c.SHA] = info, int64(len(c.Data))
	}
	var h History
	cur := tip
	for len(h.Commits) < n {
		info, err := p.readCommit(ctx, cur)
		if errors.Is(err, ErrNotFound) && len(h.Commits) > 0 {
			break
		}
		if errors.Is(err, errHistoryPlanFull) {
			if len(h.Commits) == 0 {
				return History{}, ErrHistoryTooLarge
			}
			h.cut = true
			break
		}
		if err != nil {
			return History{}, err
		}
		if since != nil && cur == *since {
			h.SinceFound = true
			break
		}
		h.Commits = append(h.Commits, cur)
		if len(info.Parents) == 0 {
			break
		}
		cur = info.Parents[0]
	}
	return h, nil
}

// diffChunk adds the commits of chunk, the first of which has the index from in the window, and the trees and blobs of
// their changes against their first parents, one tree level of all the commits at a time. An object belongs to the
// newest commit that brings it.
func (p *historyPlan) diffChunk(ctx context.Context, from int, chunk []gitpack.SHA) error {
	var parents []gitpack.SHA
	for _, c := range chunk {
		if ps := p.commit[c].Parents; len(ps) > 0 {
			if _, ok := p.commit[ps[0]]; !ok {
				parents = append(parents, ps[0])
			}
		}
	}
	for _, sha := range parents {
		if _, err := p.readCommit(ctx, sha); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	var level []treePair
	seen := map[pairKey]int{}
	for i, c := range chunk {
		if err := p.add(c, from+i); err != nil {
			return err
		}
		pair := treePair{c: p.commit[c].Tree, owner: from + i}
		if ps := p.commit[c].Parents; len(ps) > 0 {
			pair.p = p.commit[ps[0]].Tree
		}
		var err error
		if level, err = p.queue(level, seen, pair); err != nil {
			return err
		}
	}
	for len(level) > 0 {
		names := int64(2*len(level)) * historyLevelNameBytes
		if err := p.charge(names); err != nil {
			return err
		}
		shas := make([]gitpack.SHA, 0, 2*len(level))
		for _, pr := range level {
			shas = append(shas, pr.c, pr.p)
		}
		err := p.readTrees(ctx, shas)
		p.held -= names
		if err != nil {
			return err
		}
		var next []treePair
		seen = map[pairKey]int{}
		for _, pr := range level {
			p.pairs++
			if pr.c == pr.p {
				continue
			}
			for _, side := range []gitpack.SHA{pr.c, pr.p} {
				if side != (gitpack.SHA{}) {
					if err := p.add(side, pr.owner); err != nil {
						return err
					}
				}
			}
			names := int64(len(p.trees[pr.p].Entries)) * historyNameBytes
			if err := p.charge(names); err != nil {
				return err
			}
			byName := map[string]Entry{}
			for _, e := range p.trees[pr.p].Entries {
				byName[e.Name] = e
			}
			for _, ce := range p.trees[pr.c].Entries {
				pe, ok := byName[ce.Name]
				delete(byName, ce.Name)
				if ok && pe.SHA == ce.SHA && pe.Mode == ce.Mode {
					continue
				}
				if next, err = p.change(next, seen, pr.owner, ce, pe, ok); err != nil {
					return err
				}
			}
			for _, pe := range p.trees[pr.p].Entries {
				if _, gone := byName[pe.Name]; gone {
					if next, err = p.change(next, seen, pr.owner, Entry{}, pe, true); err != nil {
						return err
					}
				}
			}
			p.held -= names
		}
		level = next
	}
	return nil
}

func (p *historyPlan) charge(n int64) error {
	if p.held+n > p.cap {
		return errHistoryPlanFull
	}
	p.held += n
	return nil
}

func (p *historyPlan) readCommit(ctx context.Context, sha gitpack.SHA) (CommitInfo, error) {
	if info, ok := p.commit[sha]; ok {
		return info, nil
	}
	if tree, parents, _, ok, err := p.rd.GraphCommit(ctx, sha); err != nil {
		return CommitInfo{}, err
	} else if ok {
		if err := p.charge(historyEntryBytes); err != nil {
			return CommitInfo{}, err
		}
		info := CommitInfo{Tree: tree, Parents: parents}
		p.commit[sha] = info
		return info, nil
	}
	t, d, err := p.v.getBounded(ctx, sha, p.readFits, true)
	if err != nil {
		return CommitInfo{}, err
	}
	if err := p.charge(2*int64(len(d)) + historyEntryBytes); err != nil {
		return CommitInfo{}, err
	}
	info, err := parseCommitInfo(t, d)
	if err != nil {
		return CommitInfo{}, err
	}
	p.commit[sha], p.sizes[sha] = info, int64(len(d))
	return info, nil
}

// fits refuses a read that would hold n bytes while it runs and pass the cap of the plan.
func (p *historyPlan) fits(n int64) error {
	if p.held+n > p.cap {
		return errHistoryPlanFull
	}
	return nil
}

// readFits refuses a read that would hold more than the cap of the plan: a read calls it with the bytes that it holds,
// the base, the inflated delta and the result of a link at once, and the plan counts historyReadTimes of them.
func (p *historyPlan) readFits(footprint int64) error { return p.fits(historyReadTimes * footprint) }

// historyReadTimes is the memory of a read for each byte of its footprint, as a request counts it.
const historyReadTimes = 3

// add records sha for the commit at index owner of the window, or for a newer commit that already brought it.
func (p *historyPlan) add(sha gitpack.SHA, owner int) error {
	if o, ok := p.owner[sha]; ok {
		p.owner[sha] = min(o, owner)
		return nil
	}
	if err := p.charge(historyEntryBytes); err != nil {
		return err
	}
	p.owner[sha] = owner
	p.order = append(p.order, sha)
	return nil
}

func (p *historyPlan) size(sha gitpack.SHA) (int64, bool) {
	if !p.blobs[sha] {
		return p.sizes[sha], true
	}
	size := p.sizes[sha]
	return size, size <= HistoryBlobMax
}

// readTrees reads the trees of shas that the plan lacks, after a prefetch of a slice of them at a time.
func (p *historyPlan) readTrees(ctx context.Context, shas []gitpack.SHA) error {
	need := make([]gitpack.SHA, 0, len(shas))
	queued := make(map[gitpack.SHA]bool, len(shas))
	for _, sha := range shas {
		if _, ok := p.trees[sha]; !ok && sha != (gitpack.SHA{}) && !queued[sha] {
			queued[sha] = true
			need = append(need, sha)
		}
	}
	if len(need) < 2 {
		return p.readTreeSlice(ctx, need, false)
	}
	for len(need) > 0 {
		batch := need[:min(len(need), historyPlaceTrees)]
		need = need[len(batch):]
		work := int64(len(batch)) * historyPlaceNameBytes
		if err := p.charge(work); err != nil {
			return err
		}
		err := p.rd.prefetchSlices(ctx, batch, historySliceTrees, func(slice []gitpack.SHA) error {
			return p.readTreeSlice(ctx, slice, true)
		})
		p.held -= work
		if err != nil {
			return err
		}
	}
	return nil
}

// historySliceTrees bounds the trees of one prefetch, so that the read-ahead still holds a slice when the plan reads it.
const historySliceTrees = 128

// historyLevelNameBytes is the charge of one name of a level while the plan reads its trees. It covers the name in
// the list of the level, in the list of the names that the plan lacks and in the map that removes repeats.
const historyLevelNameBytes = 128

// historyPlaceTrees bounds the names of one placement, so the charge of a batch stays small beside the cap of the plan.
const historyPlaceTrees = 4096

// historyPlaceNameBytes is the charge of one name of a placement batch. It covers a placed value of 200 bytes,
// doubled while its slice grows, two copies of the name and a native lookup of 150 bytes.
const historyPlaceNameBytes = 768

func (p *historyPlan) readTreeSlice(ctx context.Context, need []gitpack.SHA, prefetched bool) error {
	st := statsFrom(ctx)
	for _, sha := range need {
		before := st.DemandReads.Load() + st.MissReads.Load() + st.BaseReads.Load()
		t, d, err := p.v.getBounded(ctx, sha, p.readFits, true)
		if prefetched && st.DemandReads.Load()+st.MissReads.Load()+st.BaseReads.Load() > before {
			p.alone++
		}
		if err != nil {
			return err
		}
		if t != gitpack.Tree {
			return ErrInvalid
		}
		if err := p.charge(3 * int64(len(d))); err != nil {
			return err
		}
		tree, err := parseEntries(ctx, sha, d)
		if err != nil {
			return err
		}
		p.trees[sha], p.sizes[sha] = tree, int64(len(d))
	}
	return nil
}

type treePair struct {
	c, p  gitpack.SHA
	owner int
}

func (p *historyPlan) change(next []treePair, seen map[pairKey]int, owner int, ce, pe Entry, hasParent bool) ([]treePair, error) {
	pair := treePair{owner: owner}
	for _, side := range []struct {
		e   Entry
		dst *gitpack.SHA
		ok  bool
	}{{ce, &pair.c, ce.Name != ""}, {pe, &pair.p, hasParent}} {
		switch {
		case !side.ok:
		case side.e.Mode == 0o40000:
			*side.dst = side.e.SHA
		case isBlobEntry(side.e):
			if err := p.add(side.e.SHA, owner); err != nil {
				return next, err
			}
			p.blobs[side.e.SHA] = true
		}
	}
	if pair.c != (gitpack.SHA{}) || pair.p != (gitpack.SHA{}) {
		return p.queue(next, seen, pair)
	}
	return next, nil
}

type pairKey struct{ c, p gitpack.SHA }

// queue adds pair to the next tree level once. A pair that the plan already queued for the same or a newer commit adds
// nothing, because each path to a shared subtree would diff it again, which grows with the number of paths and not with
// the objects. A pair that a newer commit reaches is diffed again, so its objects belong to the newest commit that
// brings them.
func (p *historyPlan) queue(next []treePair, seen map[pairKey]int, pair treePair) ([]treePair, error) {
	k := pairKey{pair.c, pair.p}
	if i, ok := seen[k]; ok {
		next[i].owner = min(next[i].owner, pair.owner)
		p.done[k] = next[i].owner
		return next, nil
	}
	if o, ok := p.done[k]; ok && o <= pair.owner {
		return next, nil
	}
	if err := p.charge(historyPairBytes); err != nil {
		return next, err
	}
	if p.done == nil {
		p.done = map[pairKey]int{}
	}
	p.done[k] = pair.owner
	seen[k] = len(next)
	return append(next, pair), nil
}

// blobSizes reads the size of each blob of the plan, and of each commit that it took from a commit graph, which gives
// no length, from the size files and the pack headers.
func (p *historyPlan) blobSizes(ctx context.Context) error {
	t := Tree{}
	for _, sha := range p.order {
		if _, commit := p.commit[sha]; p.blobs[sha] || commit && p.sizes[sha] == 0 {
			t.Entries = append(t.Entries, Entry{Mode: 0o100644, SHA: sha})
		}
	}
	trees := []Tree{t}
	if err := p.v.fillSizes(ctx, p.rd, trees); err != nil {
		return err
	}
	for _, e := range trees[0].Entries {
		p.sizes[e.SHA] = e.Size
	}
	return nil
}
