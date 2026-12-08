package trigram

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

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

func (b *Builder) write(ctx context.Context, key, tree string, docs search.Stream, tombs []string) (Layer, error) {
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
	docsN := 0
	for {
		win, err := docs.Next(ctx)
		if err != nil {
			return 0, err
		}
		if len(win) == 0 {
			break
		}
		docsN += len(win)
		if err := b.window(ctx, w, win); err != nil {
			return 0, err
		}
	}
	for _, t := range tombs {
		if err := w.Tomb(t); err != nil {
			return 0, err
		}
	}
	return max(docsN, len(tombs)), nil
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
