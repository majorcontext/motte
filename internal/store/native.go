package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"unsafe"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/internal/npack"
	"github.com/majorcontext/motte/meta"
)

const nativePageBytes = 32 << 20

type nativeLayer struct{ p *npack.Pack }

type nativeSource struct {
	b *packReader
}

func (n nativeSource) Size() int64 { return n.b.size }

func (n nativeSource) ReadRange(ctx context.Context, off, size int64) ([]byte, error) {
	if off < 0 || size < 0 || off+size > n.b.size {
		return nil, npack.ErrCorrupt
	}
	if size == 0 {
		return nil, nil
	}
	return n.b.read(ctx, off, off+size)
}

const nativeLoadBytes = 32 << 20

const nativeFixedBytes = int64(npack.OpenRead) + int64(unsafe.Sizeof(npack.Pack{})+unsafe.Sizeof(layerH{}))

type nativeNeed struct{ n int64 }

func (nativeNeed) Error() string { return "store: a native load needs more of its budget" }

func (s *Service) loadNative(ctx context.Context, key string, e midx.Entry) (*layerH, int, func(), error) {
	sum, err := hex.DecodeString(e.TrailerSum)
	if err != nil || len(sum) != 32 || e.Size <= 0 {
		return nil, 0, nil, midx.ErrCorrupt
	}
	src := nativeSource{&packReader{svc: s, st: s.st, key: key, size: e.Size}}
	held := nativeFixedBytes
	for {
		if err := s.nload.Acquire(ctx, held); err != nil {
			return nil, 0, nil, err
		}
		reserve := func(n int64) error {
			n += nativeFixedBytes
			switch {
			case n > s.nloadMax:
				return ErrTooLarge
			case n <= held:
				return nil
			case s.nload.TryAcquire(n - held):
				held = n
				return nil
			}
			return nativeNeed{n}
		}
		p, err := npack.Open(ctx, src, [32]byte(sum), npack.Options{Pages: s.npages, Reserve: reserve})
		release := func() { s.nload.Release(held) }
		var more nativeNeed
		if errors.As(err, &more) {
			release()
			held = more.n
			continue
		}
		if err == nil && p.Count() != e.Objects {
			err = midx.ErrCorrupt
		}
		if err == nil {
			err = p.LoadFilter(ctx)
		}
		if err != nil {
			release()
			return nil, 0, nil, nativeErr(err)
		}
		h := &layerH{key: key, entry: e}
		h.nl.p = p
		h.rd = &h.nl
		return h, p.HeldBytes() + int(unsafe.Sizeof(npack.Pack{})+unsafe.Sizeof(layerH{})), release, nil
	}
}

func nativeErr(err error) error {
	switch {
	case errors.Is(err, npack.ErrCorrupt), errors.Is(err, npack.ErrNotFound):
		return ErrInvalid
	case errors.Is(err, gitpack.ErrTooLarge):
		return ErrTooLarge
	}
	return mapNotFound(err)
}

func (l *nativeLayer) find(ctx context.Context, at layerAt, sha gitpack.SHA) (object, bool, error) {
	e, ok, err := l.p.Lookup(ctx, sha)
	if err != nil || !ok {
		return nil, false, nativeErr(err)
	}
	return &nativeObject{ctx: ctx, at: at, p: l.p, e: e}, true, nil
}

func (l *nativeLayer) stat(ctx context.Context, names []gitpack.SHA) ([]npack.Stat, error) {
	st, err := npack.Layers{l.p}.StatMany(ctx, names)
	return st, nativeErr(err)
}

func (l *nativeLayer) place(ctx context.Context, _ layerAt, names []gitpack.SHA, _ bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error) {
	st, err := l.stat(ctx, names)
	if err != nil {
		return nil, nil, nil, err
	}
	var held []gitpack.SHA
	absent := names[:0]
	for j, sha := range names {
		if st[j].Found {
			held = append(held, sha)
		} else {
			absent = append(absent, sha)
		}
	}
	return out, held, absent, nil
}

func (l *nativeLayer) sizes(ctx context.Context, _ layerAt, names []gitpack.SHA, out map[gitpack.SHA]int64) ([]gitpack.SHA, bool) {
	st, err := l.stat(ctx, names)
	if err != nil {
		return nil, false
	}
	absent := names[:0]
	for j, sha := range names {
		if st[j].Found {
			out[sha] = st[j].Logical
		} else {
			absent = append(absent, sha)
		}
	}
	return absent, true
}

type nativeObject struct {
	ctx context.Context
	at  layerAt
	p   *npack.Pack
	e   npack.Entry
}

func (o *nativeObject) size() (int64, error) { return int64(o.e.Logical), nil }

func (o *nativeObject) footprint() (int64, error) {
	if o.e.Logical > gitpack.MaxObjectBytes {
		return 0, ErrTooLarge
	}
	return int64(o.e.Logical), nil
}

func (o *nativeObject) get(st *Stats) (gitpack.Type, []byte, error) {
	if o.e.Logical > gitpack.MaxObjectBytes {
		return 0, nil, ErrTooLarge
	}
	var d []byte
	var err error
	if o.e.Rep == npack.Concat {
		d, err = o.concat()
	} else {
		d, err = o.p.Body(o.ctx, o.e)
	}
	st.object(len(d), 0)
	if err == nil && gitpack.Hash(o.e.Kind, d) != o.e.OID {
		err = npack.ErrCorrupt
	}
	if err != nil {
		return 0, nil, nativeErr(err)
	}
	return o.e.Kind, d, nil
}

func (o *nativeObject) concat() ([]byte, error) {
	recipe, err := o.p.Record(o.ctx, o.e)
	if err != nil {
		return nil, err
	}
	n := (int64(o.e.Logical) + npack.ChunkSize - 1) / npack.ChunkSize
	if int64(len(recipe)) != 20*n {
		return nil, npack.ErrCorrupt
	}
	out := make([]byte, 0, o.e.Logical)
	for c := range n {
		data, err := o.chunk(gitpack.SHA(recipe[20*c:20*c+20]), min(int64(o.e.Logical)-c*npack.ChunkSize, npack.ChunkSize))
		if err != nil {
			return nil, err
		}
		out = append(out, data...)
	}
	return out, nil
}

func (o *nativeObject) chunk(cid gitpack.SHA, want int64) ([]byte, error) {
	if d, ok, err := chunkIn(o.ctx, o.p, cid, want); ok || err != nil {
		return d, err
	}
	v := o.at.v
	for j := o.at.i - 1; j >= 0; j-- {
		if !v.layers[j].IsNative() {
			continue
		}
		h, err := v.handle(o.ctx, j)
		if err != nil {
			return nil, err
		}
		if d, ok, err := chunkIn(o.ctx, h.nl.p, cid, want); ok || err != nil {
			return d, err
		}
	}
	return nil, npack.ErrNotFound
}

func chunkIn(ctx context.Context, p *npack.Pack, cid gitpack.SHA, want int64) ([]byte, bool, error) {
	e, ok, err := p.Lookup(ctx, cid)
	if err != nil || !ok {
		return nil, false, err
	}
	if e.Kind != gitpack.Blob || e.Rep == npack.Concat || int64(e.Logical) != want {
		return nil, true, npack.ErrCorrupt
	}
	d, err := p.Body(ctx, e)
	if err == nil && gitpack.Hash(gitpack.Blob, d) != cid {
		err = npack.ErrCorrupt
	}
	return d, true, err
}

func (o *nativeObject) stream(context.Context) (gitpack.Type, int64, io.ReadCloser, error) {
	if o.e.Logical > gitpack.MaxObjectBytes {
		return 0, 0, nil, ErrTooLarge
	}
	return 0, 0, nil, errWhole
}

func (s *Service) putNative(ctx context.Context, repo Repo, objs []gitpack.Object, opt npack.WriterOptions) (midx.Entry, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return midx.Entry{}, err
	}
	var buf bytes.Buffer
	w := npack.NewWriter(&buf, opt)
	for _, o := range objs {
		if _, err := w.Add(o.Type, o.Data); err != nil {
			return midx.Entry{}, err
		}
	}
	info, err := w.Close()
	if err != nil {
		return midx.Entry{}, err
	}
	key := uniqueKey("npack/"+hex.EncodeToString(info.SHA256[:])+".npack", writeID())
	if _, err := s.st.Create(ctx, prefix+"/"+key, buf.Bytes()); err != nil {
		return midx.Entry{}, err
	}
	e := midx.Entry{Key: key, Objects: info.Objects, Bytes: info.Length, Size: info.Length, Class: midx.ClassNative,
		FileSum: hex.EncodeToString(info.SHA256[:]), TrailerSum: hex.EncodeToString(info.TrailerSHA256[:])}
	r := &manifestReq{step: stepAdd, f: func(m *midx.Manifest) (bool, error) {
		m.Layers = append(m.Layers, e)
		return true, nil
	}}
	if err := s.queueManifest(ctx, repo, r); err != nil {
		return midx.Entry{}, s.discard(ctx, repo, err, key)
	}
	return e, nil
}

type NativeRepo struct {
	Repo   string
	Layers int
}

type manifestLister interface {
	ManifestRepos(ctx context.Context) ([]string, error)
	Manifest(ctx context.Context, repo string) (meta.Manifest, error)
}

func NativeRepos(ctx context.Context, m manifestLister) ([]NativeRepo, error) {
	repos, err := m.ManifestRepos(ctx)
	if err != nil {
		return nil, err
	}
	var out []NativeRepo
	for _, repo := range repos {
		row, err := m.Manifest(ctx, repo)
		if err != nil {
			return nil, err
		}
		mf, err := midx.DecodeManifest(row.Body)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", repo, err)
		}
		if n := len(slices.DeleteFunc(mf.Layers, func(e midx.Entry) bool { return !e.IsNative() })); n > 0 {
			out = append(out, NativeRepo{repo, n})
		}
	}
	return out, nil
}
