package gitproto

import (
	"bytes"
	"cmp"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	// CopyPackBytes bounds the object bytes of one pack of a copy. One object alone can be gitpack.MaxObjectBytes, which
	// is the same bound.
	CopyPackBytes = gitpack.MaxObjectBytes
	// CopyPackObjects bounds the objects of one pack of a copy.
	CopyPackObjects = 16384
	// CopyFrameBytes bounds one pack of a copy: its object bytes deflated, and the headers of the pack and its entries.
	CopyFrameBytes    = CopyPackBytes + CopyPackBytes/64 + 32*(CopyPackObjects+2)
	copyWindowObjects = 8192
	copyWindowCommits = 1024
	// copyLarge bounds the names of one large frame.
	copyLarge = 16384
	// CopyChain bounds the names of the chain of a copy.
	CopyChain = 20000
	// CopyTags bounds the tags between the want of a copy and its commit.
	CopyTags = 16
)

// ErrIncomplete means that Objects holds the want of a copy and lacks an object that the want reaches.
var ErrIncomplete = errors.New("gitproto: the repository lacks an object that the commit reaches")

// CopySink takes the parts of a copy in order: the chain once, then for each window its packs, with the large blobs
// before the first pack that holds a tree of the window, and the end of the window.
type CopySink interface {
	Chain(commits []gitpack.SHA) error
	Pack(pack []byte) error
	Large(blobs []gitpack.SHA) error
	// Window ends a window at tip. The client then holds tip and all that it reaches.
	Window(tip gitpack.SHA, commits int, complete bool) error
}

// Copy sends the commit Want and what it reaches, less what Have reaches, so that each object comes
// after all that it names. A client can check each pack by itself, stop at any point and keep what it has.
type Copy struct {
	Objects Objects
	// Track is called with the number of objects that the sets hold, before they grow past the last number.
	Track func(objects int) error
	Want  gitpack.SHA
	Have  []gitpack.SHA
	// BlobsOnly answers ErrMalformed for a file entry that names no blob. The copy does not walk what such an object
	// names, so a client that does not check the parts itself would take an incomplete commit for a whole one.
	BlobsOnly bool
	// Most bounds the objects that the sets hold. Zero takes MaxTracked.
	Most int
	// WindowObjects and WindowCommits end a window at the next commit of the first-parent chain. Zero takes the default.
	WindowObjects, WindowCommits int
}

// Serve sends the copy to sink. It answers ErrNotFound when Objects lacks Want or Want names no commit, and
// ErrIncomplete or ErrMalformed when Objects lacks or cannot read an object that Want reaches. A have that Objects lacks, or that is no commit, counts for nothing. When the sets of the walk are
// half full it ends after a window that is not complete, and the client asks again with what it then holds.
func (u *Copy) Serve(ctx context.Context, sink CopySink) error {
	held, err := u.Objects.Has(ctx, u.Have)
	if err != nil {
		return err
	}
	var have []gitpack.SHA
	for i, ok := range held {
		if ok {
			have = append(have, u.Have[i])
		}
	}
	want, tags, err := peel(ctx, u.Objects, u.Want)
	if err != nil {
		return err
	}
	err = u.send(ctx, sink, want, tags, have)
	switch {
	case errors.Is(err, ErrNotFound):
		return ErrIncomplete
	case errors.Is(err, errNotCommit):
		return ErrMalformed
	}
	return err
}

func (u *Copy) send(ctx context.Context, sink CopySink, want gitpack.SHA, tags, have []gitpack.SHA) error {
	c := &collector{objs: u.Objects, ctx: ctx, track: u.Track, most: u.Most}
	picked, err := c.walkCommits([]gitpack.SHA{want}, have)
	if err != nil {
		return err
	}
	var edges []gitpack.SHA
	for _, n := range picked {
		for _, p := range n.parents {
			if pn := c.commits[p]; !n.unint && pn.unint {
				edges = append(edges, pn.tree)
			}
		}
	}
	if err := c.walkTrees(edges, c.skip, nil); err != nil {
		return err
	}
	order, chain := c.oldestFirst(want), c.chain(want)
	if err := sink.Chain(sample(chain, CopyChain)); err != nil {
		return err
	}
	main := make(map[gitpack.SHA]bool, len(chain))
	for _, sha := range chain {
		main[sha] = true
	}
	w := &copyWriter{c: c, sink: sink, blobsOnly: u.BlobsOnly}
	var commits []gitpack.SHA
	for i, n := range order {
		if w.trees, err = c.childFirst(n.tree, w.trees); err != nil {
			return err
		}
		w.blobs, c.out = append(w.blobs, c.out...), c.out[:0]
		commits = append(commits, n.sha)
		if i+1 == len(order) {
			break
		}
		if !main[n.sha] || len(w.blobs)+len(w.trees) < cmp.Or(u.WindowObjects, copyWindowObjects) && len(commits) < cmp.Or(u.WindowCommits, copyWindowCommits) {
			continue
		}
		full := len(c.skip)+len(c.sent)+len(c.commits)+c.parentRefs > c.bound()/2
		if err := w.window(commits, n.sha, false); err != nil || full {
			return err
		}
		commits = commits[:0]
	}
	return w.window(append(commits, tags...), u.Want, true)
}

// peel follows the tags of name to its commit. It returns the tags, each after the object that it names, and with an
// error the object that it stopped at.
func peel(ctx context.Context, objs Objects, name gitpack.SHA) (want gitpack.SHA, tags []gitpack.SHA, err error) {
	for want = name; ; {
		t, data, err := getMeta(ctx, objs, want)
		if errors.Is(err, ErrNotFound) && len(tags) > 0 {
			err = ErrIncomplete
		}
		if err != nil {
			return want, nil, err
		}
		if t == gitpack.Commit {
			slices.Reverse(tags)
			return want, tags, nil
		}
		target, ok := TagTarget(data)
		if t != gitpack.Tag || !ok || len(tags) == CopyTags {
			return want, nil, ErrNotFound
		}
		tags, want = append(tags, want), target
	}
}

// chain returns the first-parent chain of want that no have reaches, newest first.
func (c *collector) chain(want gitpack.SHA) (chain []gitpack.SHA) {
	for n := c.commits[want]; n != nil && !n.unint; {
		chain = append(chain, n.sha)
		if len(n.parents) == 0 {
			break
		}
		n = c.commits[n.parents[0]]
	}
	return chain
}

// oldestFirst returns the commits of the walk that no have reaches, each after its parents. With one want, the commits
// before a commit of its chain are the ones that the commit reaches.
func (c *collector) oldestFirst(wants ...gitpack.SHA) (order []*commitNode) {
	type step struct {
		n    *commitNode
		next int
	}
	seen := map[*commitNode]bool{}
	var stack []step
	push := func(sha gitpack.SHA) {
		if n := c.commits[sha]; n != nil && !n.unint && !seen[n] {
			seen[n] = true
			stack = append(stack, step{n: n})
		}
	}
	for _, want := range wants {
		push(want)
		for len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.next < len(top.n.parents) {
				top.next++
				push(top.n.parents[top.next-1])
				continue
			}
			order = append(order, top.n)
			stack = stack[:len(stack)-1]
		}
	}
	return order
}

// childFirst appends to trees the trees that root reaches and no walk before it recorded, each after the trees in it,
// and adds their blobs to out.
func (c *collector) childFirst(root gitpack.SHA, trees []gitpack.SHA) ([]gitpack.SHA, error) {
	at := map[gitpack.SHA]int{}
	var names []gitpack.SHA
	visit := func(sha gitpack.SHA) {
		_, held := c.skip[sha]
		_, sent := c.sent[sha]
		if !held && !sent {
			c.sent[sha] = struct{}{}
			at[sha], names = len(names), append(names, sha)
		}
	}
	visit(root)
	var kids [][]int
	links := 0
	defer func() { c.parentRefs -= links }()
	for len(kids) < len(names) {
		err := c.eachAhead(slices.Clone(names[len(kids):]), func(sha gitpack.SHA) error {
			t, data, err := getMeta(c.ctx, c.objs, sha)
			if err != nil {
				return err
			}
			if t != gitpack.Tree {
				return ErrMalformed
			}
			var in []int
			err = EachEntry(data, func(mode uint32, child gitpack.SHA) {
				if c.tracked() || mode == 0o160000 {
					return
				}
				if mode != 0o40000 {
					c.add(child)
					return
				}
				visit(child)
				if i, ok := at[child]; ok {
					in, links, c.parentRefs = append(in, i), links+1, c.parentRefs+1
				}
			})
			kids = append(kids, in)
			if err == nil && c.tracked() {
				err = c.limit()
			}
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	if len(names) == 0 {
		return trees, nil
	}
	seen := make([]bool, len(names))
	seen[0] = true
	for stack := []int{0}; len(stack) > 0; {
		top := stack[len(stack)-1]
		if len(kids[top]) == 0 {
			trees, stack = append(trees, names[top]), stack[:len(stack)-1]
			continue
		}
		next := kids[top][0]
		if kids[top] = kids[top][1:]; !seen[next] {
			seen[next] = true
			stack = append(stack, next)
		}
	}
	return trees, nil
}

// sample returns at most n of names, at even distances from the first.
func sample(names []gitpack.SHA, n int) []gitpack.SHA {
	step := (len(names) + n - 1) / n
	if step <= 1 {
		return names
	}
	out := make([]gitpack.SHA, 0, n)
	for i := 0; i < len(names); i += step {
		out = append(out, names[i])
	}
	return out
}

// copyWriter writes one window at a time: the blobs, the trees and the commits, so that a client which stores the packs
// in order never holds an object without all that it reaches.
type copyWriter struct {
	c    *collector
	sink CopySink
	// blobsOnly is Copy.BlobsOnly.
	blobsOnly bool
	blobs     []gitpack.SHA
	trees     []gitpack.SHA
	large     []gitpack.SHA
	buf       bytes.Buffer
	zw        *zlib.Writer
	count     int
	raw       int64
}

func (w *copyWriter) window(commits []gitpack.SHA, tip gitpack.SHA, complete bool) error {
	if err := w.objects(w.blobs); err != nil {
		return err
	}
	if len(w.large) > 0 {
		if err := w.flush(); err != nil {
			return err
		}
		for part := range slices.Chunk(w.large, copyLarge) {
			if err := w.sink.Large(part); err != nil {
				return err
			}
		}
	}
	w.large = nil
	if err := w.c.eachAhead(w.trees, w.whole); err != nil {
		return err
	}
	w.blobs, w.trees = w.blobs[:0], w.trees[:0]
	for _, sha := range commits {
		if err := w.whole(sha); err != nil {
			return err
		}
	}
	if err := w.flush(); err != nil {
		return err
	}
	if len(w.large) > 0 {
		return ErrTooLarge
	}
	return w.sink.Window(tip, len(commits), complete)
}

func (w *copyWriter) objects(names []gitpack.SHA) error {
	cp, ok := w.c.objs.(Copier)
	if !ok {
		for _, sha := range names {
			if err := w.file(sha); err != nil {
				return err
			}
		}
		return nil
	}
	return cp.Copy(w.c.ctx, names, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		switch {
		case raw == nil:
			return w.file(sha)
		case w.blobsOnly && raw.Type != gitpack.Blob:
			return ErrMalformed
		case raw.Size > gitpack.MaxObjectBytes:
			w.large = append(w.large, sha)
			return nil
		case raw.Whole != nil:
			return w.add(raw.Type, raw.Whole, nil)
		case int64(len(raw.Zlib)) > raw.Size+raw.Size/64+16:
			return w.file(sha)
		}
		return w.entry(raw.Type, raw.Size, func() error { _, err := w.buf.Write(raw.Zlib); return err })
	})
}

func (w *copyWriter) whole(sha gitpack.SHA) error { return w.object(sha, false) }

func (w *copyWriter) file(sha gitpack.SHA) error { return w.object(sha, w.blobsOnly) }

func (w *copyWriter) object(sha gitpack.SHA, blob bool) error {
	t, data, err := w.c.objs.Get(w.c.ctx, sha)
	if err == nil && blob && t != gitpack.Blob {
		return ErrMalformed
	}
	if errors.Is(err, ErrLarge) {
		w.large = append(w.large, sha)
		return nil
	}
	return w.add(t, data, err)
}

func (w *copyWriter) add(t gitpack.Type, data []byte, err error) error {
	if err != nil {
		return err
	}
	return w.entry(t, int64(len(data)), func() error {
		if w.zw == nil {
			if w.zw, err = zlib.NewWriterLevel(&w.buf, zlib.BestSpeed); err != nil {
				return err
			}
		}
		w.zw.Reset(&w.buf)
		if _, err := w.zw.Write(data); err != nil {
			return err
		}
		return w.zw.Close()
	})
}

func (w *copyWriter) entry(t gitpack.Type, size int64, body func() error) error {
	if w.count > 0 && (w.raw+size > CopyPackBytes || w.count == CopyPackObjects) {
		if err := w.flush(); err != nil {
			return err
		}
	}
	if w.count == 0 {
		w.buf.Reset()
		w.buf.WriteString("PACK\x00\x00\x00\x02\x00\x00\x00\x00")
	}
	w.count, w.raw = w.count+1, w.raw+size
	w.buf.Write(entryHeader(byte(t), size))
	return body()
}

func (w *copyWriter) flush() error {
	if w.count == 0 {
		return nil
	}
	pack := w.buf.Bytes()
	binary.BigEndian.PutUint32(pack[8:], uint32(w.count))
	sum := sha1.Sum(pack)
	w.buf.Write(sum[:])
	w.count, w.raw = 0, 0
	if w.buf.Len() > CopyFrameBytes {
		return fmt.Errorf("gitproto: a pack of a copy has %d bytes", w.buf.Len())
	}
	return w.sink.Pack(w.buf.Bytes())
}
