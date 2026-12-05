package fskit

import (
	"sort"
	"sync"
	"syscall"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

const maxListings = 64

// maxBudget caps the budget of a readdir request, so an answer stays far below the frame limit.
const maxBudget = 1 << 20

type listKey struct {
	c        *conn
	h        merged.Handle
	verifier uint64
}

type listing struct{ entries []merged.DirEntry }

type listings struct {
	mu    sync.Mutex
	lists map[listKey]*listing
	order []listKey
}

func newListings() listings { return listings{lists: map[listKey]*listing{}} }

func (d *listings) keep(k listKey, l *listing) {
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

func (d *listings) listing(k listKey) *listing {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lists[k]
}

func (d *listings) drop(c *conn, h merged.Handle) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k := range d.lists {
		if k.c == c && (h == 0 || k.h == h) {
			d.remove(k)
		}
	}
}

func (d *listings) remove(k listKey) {
	delete(d.lists, k)
	for i, o := range d.order {
		if o == k {
			d.order = append(d.order[:i], d.order[i+1:]...)
			return
		}
	}
}

// readdir serves one page. A cookie of 0 builds and keeps a new listing, and its verifier is the store sequence of
// the read plus 1, so 0 never names a listing; a later cookie continues the listing that the verifier names.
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
		es, seq, err := c.s.fs.ReadDirSeq(c.ctx, h)
		if err != nil {
			return failure(req.ID, err)
		}
		sort.Slice(es, func(i, j int) bool { return es[i].Name < es[j].Name })
		l, verifier = &listing{entries: es}, seq+1
		if err := c.publish(listKey{c, h, verifier}, l); err != nil {
			return failure(req.ID, err)
		}
	} else {
		l, err = c.continued(listKey{c, h, verifier})
		switch {
		case err != nil:
			return failure(req.ID, err)
		case l == nil || req.Cookie > uint64(len(l.entries)):
			return fail(req.ID, fskitwire.EBADCOOKIE, "no listing holds the cookie")
		}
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
