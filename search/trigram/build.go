package trigram

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/majorcontext/motte/mtsx"
	"github.com/majorcontext/motte/search"
)

const MaxTrigrams = 20000

// Files reads the layer files of an index. GetRange returns up to n bytes from off, fewer at the end of the file.
type Files interface {
	Get(ctx context.Context, key string) ([]byte, error)
	GetRange(ctx context.Context, key string, off, n int64) ([]byte, error)
}

// Store also writes a layer file. CreateFrom stores the bytes of r under key only when key is absent, reports whether
// it did, and stores nothing on an error of r or of the write.
type Store interface {
	Files
	CreateFrom(ctx context.Context, key string, r io.Reader) (created bool, err error)
}

type Builder struct {
	Store    Store
	Blobs    search.Blobs
	Scratch  func() mtsx.Scratch
	Charge   func(int64) error
	RunLimit int64
}

func rootOf(tree string) ([20]byte, error) {
	var r [20]byte
	b, err := hex.DecodeString(tree)
	if err != nil || len(b) != 20 {
		return r, errors.New("trigram: tree is no SHA-1")
	}
	copy(r[:], b)
	return r, nil
}

// Write writes under key the layer of tree that holds docs and tombs, each in strictly increasing path order, reading
// the content of each searched document through Blobs. Names counts the distinct paths of both. A layer that no
// state names is the caller's to delete: a writer records key as retired before it writes, so that a failed or
// abandoned write is collected.
func (b *Builder) Write(ctx context.Context, key, tree string, docs search.Stream, tombs []string) (Layer, error) {
	defer docs.Close()
	root, err := rootOf(tree)
	if err != nil {
		return Layer{}, err
	}
	w, err := mtsx.NewWriter(root, b.Scratch(), b.Charge, b.RunLimit)
	if err != nil {
		return Layer{}, err
	}
	names, err := b.feed(ctx, w, docs, tombs)
	if err != nil {
		w.Abort()
		return Layer{}, err
	}
	pr, pw := io.Pipe()
	type done struct {
		id  mtsx.Identity
		err error
	}
	fin := make(chan done, 1)
	go func() {
		id, err := w.Finish(pw)
		pw.CloseWithError(err)
		fin <- done{id, err}
	}()
	created, upErr := b.Store.CreateFrom(ctx, key, pr)
	if upErr == nil && !created {
		upErr = errors.New("trigram: layer key already exists")
	}
	if upErr != nil {
		pr.CloseWithError(upErr)
	} else {
		pr.CloseWithError(io.ErrClosedPipe)
	}
	f := <-fin
	switch {
	case upErr != nil:
		return Layer{}, upErr
	case f.err != nil:
		return Layer{}, f.err
	}
	return Layer{Key: key, ID: f.id, Names: names}, nil
}

func blobID(hexID string) ([20]byte, error) {
	var id [20]byte
	b, err := hex.DecodeString(hexID)
	if err != nil || len(b) != 20 {
		return id, fmt.Errorf("trigram: blob id %q is no SHA-1", hexID)
	}
	copy(id[:], b)
	return id, nil
}

func (b *Builder) charge(n int64) error {
	if b.Charge == nil {
		return nil
	}
	return b.Charge(n)
}

func (b *Builder) doc(w *mtsx.Writer, c search.Candidate, body []byte, read bool) error {
	id, err := blobID(c.Blob)
	if err != nil {
		return err
	}
	d := mtsx.Doc{Path: c.Path, Blob: id, Size: uint64(c.Size)}
	if !read || !search.Searched(body) {
		d.Unsearched = true
		return w.Doc(d, nil)
	}
	cost := int64(len(body)) * 4
	if err := b.charge(cost); err != nil {
		return err
	}
	defer b.charge(-cost)
	tris := search.Trigrams(body)
	if len(tris) > MaxTrigrams {
		d.Refused, tris = true, nil
	}
	return w.Doc(d, tris)
}

func (b *Builder) feed(ctx context.Context, w *mtsx.Writer, docs search.Stream, tombs []string) (int, error) {
	names, t := 0, 0
	for {
		win, err := docs.Next(ctx)
		if err != nil {
			return 0, err
		}
		if len(win) == 0 {
			break
		}
		for _, c := range win {
			for t < len(tombs) && tombs[t] < c.Path {
				t, names = t+1, names+1
			}
			if t < len(tombs) && tombs[t] == c.Path {
				t++
			}
			names++
		}
		if err := b.window(ctx, w, win); err != nil {
			return 0, err
		}
	}
	for _, p := range tombs {
		if err := w.Tomb(p); err != nil {
			return 0, err
		}
	}
	return names + len(tombs) - t, nil
}

func (b *Builder) window(ctx context.Context, w *mtsx.Writer, win []search.Candidate) error {
	cost := int64(len(win)) * 24
	if err := b.charge(cost); err != nil {
		return err
	}
	defer b.charge(-cost)
	ids := make([]string, 0, len(win))
	at := make([]int, 0, len(win))
	for i, c := range win {
		if !c.Unsearched && c.Size <= search.MaxFileBytes {
			ids = append(ids, c.Blob)
			at = append(at, i)
		}
	}
	next, want := 0, 0
	skip := func(upto int) error {
		for ; next < upto; next++ {
			if err := b.doc(w, win[next], nil, false); err != nil {
				return err
			}
		}
		return nil
	}
	if len(ids) > 0 {
		if err := b.Blobs.Blobs(ctx, ids, func(i int, body []byte) error {
			if i != want || i >= len(at) {
				return fmt.Errorf("trigram: blob %d delivered, want %d of %d", i, want, len(at))
			}
			want++
			if err := skip(at[i]); err != nil {
				return err
			}
			next = at[i] + 1
			return b.doc(w, win[at[i]], body, true)
		}); err != nil {
			return err
		}
		if want != len(ids) {
			return fmt.Errorf("trigram: %d of %d blobs delivered", want, len(ids))
		}
	}
	return skip(len(win))
}

// Merge writes under key one delta that holds the paths of deltas, oldest first, each as the newest of them names it,
// with the content read again through Blobs.
func (b *Builder) Merge(ctx context.Context, key, tree string, deltas []Layer) (Layer, error) {
	led := &ledger{charge: b.Charge}
	defer led.release()
	decided := map[string]*search.Candidate{}
	if err := led.take(mtsx.MaxBlock); err != nil {
		return Layer{}, err
	}
	for i := len(deltas) - 1; i >= 0; i-- {
		r, err := open(ctx, b.Store, deltas[i], led, nil)
		if err != nil {
			return Layer{}, err
		}
		decide := func(p string, c *search.Candidate) error {
			if _, ok := decided[p]; ok {
				return nil
			}
			if err := led.take(int64(len(p))*2 + 128); err != nil {
				return err
			}
			decided[p] = c
			return nil
		}
		for b := range r.DocBlocks() {
			docs, err := r.DocBlock(b)
			if err != nil {
				return Layer{}, err
			}
			for _, d := range docs {
				c := candidateOf(d)
				if err := decide(d.Path, &c); err != nil {
					return Layer{}, err
				}
			}
		}
		for b := range r.TombBlocks() {
			paths, err := r.TombBlock(b)
			if err != nil {
				return Layer{}, err
			}
			for _, p := range paths {
				if err := decide(p, nil); err != nil {
					return Layer{}, err
				}
			}
		}
	}
	if err := led.take(int64(len(decided)) * changeCost); err != nil {
		return Layer{}, err
	}
	tombs := make([]string, 0, len(decided))
	for p := range decided {
		tombs = append(tombs, p)
	}
	slices.Sort(tombs)
	docs := make([]search.Candidate, 0, len(tombs))
	for _, p := range tombs {
		if c := decided[p]; c != nil {
			docs = append(docs, *c)
		}
	}
	return b.Write(ctx, key, tree, &sliceStream{rest: docs}, tombs)
}
