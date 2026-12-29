package store

import (
	"context"
	"errors"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

// walkSourceMin is the smallest limit of a walk that looks for a kept walk to take commits from: a kept walk is one
// read of up to 1 MiB, so it does not pay for a few commits.
const walkSourceMin = 100

const (
	// walkSourceTime ends each of the two searches for a kept walk. Together they leave half of the default time budget
	// of a client call to the walk of the packs.
	walkSourceTime = 500 * time.Millisecond
	// walkSourceTips is the most tips that a walk tries, and walkSourceObject the largest kept object that it reads for
	// its commits.
	walkSourceTips   = 4
	walkSourceObject = WalkDefaultBytes + 1<<20
)

// Near tells a walk where kept walks can be that share its history.
type Near struct {
	// Tips gives commits of the repository, of which the walk loads the kept default walk of the first that has one.
	Tips func(ctx context.Context) []gitpack.SHA
	// Room asks for the memory that grow of CommitWalkNear reserves for the same arguments, without a wait. A walk that
	// gets none drops its kept walks and reads the packs, so it never waits for memory that only a kept walk needs.
	Room func(held, footprint int64) bool
}

var errNoRoom = errors.New("store: no free memory for a kept walk")

// walkSource holds the commits of kept walks of the same repository, so that a walk reads from the packs only the
// commits that no kept walk has. It answers by name, for a name that the walk has reached, so a walk never gives a
// commit that it did not reach. Each commit was checked against its name when its kept walk was read.
type walkSource struct {
	s     *Service
	repo  Repo
	gen   uint64
	near  *Near
	known map[gitpack.SHA][]byte
	// joint is the first commit of the walk that the source had. Its own kept walk goes further back than that of a
	// newer tip, so the source reads it when the walk passes the end of what it knows.
	joint         gitpack.SHA
	joined, ended bool
	// bytes is what the loaded walks hold, and charge what the read ahead of the walk holds beside them.
	bytes, charge int64
	given         int
}

// load adds the kept default walk of tip. A walk that is not kept, cannot be read, is larger than the byte bound of a
// walk or does not fit in the free memory adds nothing, and the packs answer.
func (w *walkSource) load(ctx context.Context, held int64, tip gitpack.SHA) bool {
	key, err := walkKey(w.repo, tip, WalkDefaultLimit, WalkDefaultBytes)
	if err != nil {
		return false
	}
	room := func(_, footprint int64) error {
		if footprint > walkSourceObject || !w.fits(held, footprint) {
			return errNoRoom
		}
		return nil
	}
	a, ok, err := w.s.recallWalk(ctx, w.gen, key, tip, WalkDefaultLimit, WalkDefaultBytes, room)
	size := walkBytes(a.commits)
	if err != nil || !ok || size > WalkDefaultBytes || !w.fits(held, size) {
		return false
	}
	w.bytes += size
	for _, c := range a.commits {
		w.known[c.SHA] = c.Data
	}
	return true
}

func (w *walkSource) fits(held, footprint int64) bool {
	return w.near.Room == nil || w.near.Room(held, w.bytes+w.charge+footprint)
}

// find loads the kept walk of the first tip that has one.
func (w *walkSource) find(ctx context.Context, held int64) {
	ctx, done := w.limited(ctx)
	defer done()
	tips := w.near.Tips(ctx)
	for _, tip := range tips[:min(len(tips), walkSourceTips)] {
		if w.load(ctx, held, tip) {
			return
		}
	}
}

func (w *walkSource) limited(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	t := w.s.clk.AfterFunc(walkSourceTime, cancel)
	return ctx, func() { t.Stop(); cancel() }
}

// keep reports whether the memory for the loaded walks and for a read of footprint bytes is free. If not, it drops the
// walks.
func (w *walkSource) keep(held, footprint int64) bool {
	if w.bytes == 0 || w.fits(held, footprint) {
		return w.bytes > 0
	}
	clear(w.known)
	w.bytes, w.ended = 0, true
	return false
}

// commit returns a copy of the commit id, so that the answer does not hold the buffer of a kept walk, or nil when no
// kept walk gives it.
func (w *walkSource) commit(ctx context.Context, held int64, id gitpack.SHA) []byte {
	if w.known[id] == nil && w.joined && !w.ended {
		w.ended = true
		lctx, done := w.limited(ctx)
		w.load(lctx, held, w.joint)
		done()
	}
	d := w.known[id]
	if d == nil {
		return nil
	}
	if !w.joined {
		w.joined, w.joint = true, id
	}
	w.given++
	return exact(d)
}
