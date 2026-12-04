package fskit

import (
	"sort"
	"sync"
	"syscall"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

// maxListings is the number of readdir listings that the server keeps.
const maxListings = 64

// maxBudget caps the budget of a readdir request, so an answer stays far below the frame limit.
const maxBudget = 1 << 20

type listKey struct {
	h        merged.Handle
	verifier uint64
}

type listing struct{ entries []merged.DirEntry }

// dirState holds the change counter of each directory and the kept listings, oldest first.
type dirState struct {
	mu    sync.Mutex
	gen   map[uint64]uint64
	lists map[listKey]*listing
	order []listKey
}

func newDirState() dirState {
	return dirState{gen: map[uint64]uint64{}, lists: map[listKey]*listing{}}
}

// changed counts one change of the entries of the directory with file ID id.
func (d *dirState) changed(ids ...uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		d.gen[id]++
	}
}

// verifier is never 0, which a client sends to start a pass.
func (d *dirState) verifier(id uint64) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.gen[id] + 1
}

func (d *dirState) keep(k listKey, l *listing) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.lists[k]; ok {
		d.remove(k)
	}
	d.lists[k] = l
	d.order = append(d.order, k)
	for len(d.order) > maxListings {
		delete(d.lists, d.order[0])
		d.order = d.order[1:]
	}
}

func (d *dirState) listing(k listKey) *listing {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lists[k]
}

func (d *dirState) dropListings(h merged.Handle) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k := range d.lists {
		if k.h == h {
			d.remove(k)
		}
	}
}

// remove deletes a kept listing. The caller holds mu.
func (d *dirState) remove(k listKey) {
	delete(d.lists, k)
	for i, o := range d.order {
		if o == k {
			d.order = append(d.order[:i], d.order[i+1:]...)
			return
		}
	}
}

// readdir serves one page. A cookie of 0 builds and keeps a new listing; a later cookie continues the listing
// that the verifier names, even when the directory changed since.
func (c *conn) readdir(req fskitwire.Request) any {
	d, err := c.own(req.Node)
	switch {
	case err != nil:
		return failure(req.ID, err)
	case d.typ != fskitwire.TypeDir:
		return failure(req.ID, syscall.ENOTDIR)
	case req.Budget < 1:
		return fail(req.ID, fskitwire.EINVAL, "readdir needs a budget")
	}
	h := merged.Handle(req.Node)
	verifier := req.Verifier
	var l *listing
	if req.Cookie == 0 {
		verifier = c.s.dirs.verifier(d.id)
		es, err := c.s.fs.ReadDir(c.ctx, h)
		if err != nil {
			return failure(req.ID, err)
		}
		sort.Slice(es, func(i, j int) bool { return es[i].Name < es[j].Name })
		l = &listing{entries: es}
		c.s.dirs.keep(listKey{h, verifier}, l)
	} else if l = c.s.dirs.listing(listKey{h, verifier}); l == nil || req.Cookie > uint64(len(l.entries)) {
		return fail(req.ID, fskitwire.EBADCOOKIE, "no listing holds the cookie")
	}
	ans := fskitwire.ReadDirAnswer{ID: req.ID, Verifier: verifier, Entries: []fskitwire.DirEntry{}}
	attrs, budget := len(req.Want) > 0, min(req.Budget, maxBudget)
	pos := req.Cookie
	for ; pos < uint64(len(l.entries)); pos++ {
		e := l.entries[pos]
		cost := fskitwire.EntryCost(len(e.Name), attrs)
		if cost > budget && len(ans.Entries) > 0 {
			break
		}
		budget -= cost
		out := fskitwire.DirEntry{Name: []byte(e.Name), Type: typeOf(e.Kind), Ino: e.FileID, Cookie: pos + 1}
		if attrs {
			a := wireAttr(e.Attr, d.id).Only(req.Want)
			out.Attr = &a
		}
		ans.Entries = append(ans.Entries, out)
	}
	ans.EOF = pos == uint64(len(l.entries))
	return ans
}
