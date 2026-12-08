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
		s.nst.corruptions.Add(1)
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
			s.nst.corruptions.Add(1)
			err = midx.ErrCorrupt
		}
		if err == nil {
			err = p.LoadFilter(ctx)
		}
		if err != nil {
			release()
			return nil, 0, nil, s.nativeErr(err)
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
		return nil, false, at.v.s.nativeErr(err)
	}
	return &nativeObject{ctx: ctx, at: at, p: l.p, e: e}, true, nil
}

func (l *nativeLayer) stat(ctx context.Context, s *Service, names []gitpack.SHA) ([]npack.Stat, error) {
	st, err := npack.Layers{l.p}.StatMany(ctx, names)
	return st, s.nativeErr(err)
}

func (l *nativeLayer) place(ctx context.Context, at layerAt, names []gitpack.SHA, _ bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error) {
	fs, err := npack.Layers{l.p}.EntryMany(ctx, names)
	if err != nil {
		return nil, nil, nil, at.v.s.nativeErr(err)
	}
	var held []gitpack.SHA
	absent := names[:0]
	pk := midx.Pack{Key: at.h.entry.Key, Bytes: at.h.entry.Size}
	for j, sha := range names {
		switch f := fs[j]; {
		case !f.OK:
			absent = append(absent, sha)
		case f.Rep == npack.Raw || f.Rep == npack.Zstd:
			out = append(out, placed{sha: sha, pk: pk, off: int64(f.Offset), nat: true, ne: f.Entry})
		default:
			held = append(held, sha)
		}
	}
	return out, held, absent, nil
}

func (l *nativeLayer) sizes(ctx context.Context, at layerAt, names []gitpack.SHA, out map[gitpack.SHA]int64) ([]gitpack.SHA, bool) {
	st, err := l.stat(ctx, at.v.s, names)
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
	rec := o.at.v.ahead.coverKey(o.at.h.key, int64(o.e.Offset), int64(o.e.Offset+o.e.Stored))
	switch {
	case o.e.Rep == npack.Concat:
		d, err = o.concat()
	case rec != nil:
		o.at.v.s.nst.aheadReads.Add(1)
		d, err = npack.DecodeRecord(o.e, rec)
	default:
		o.at.v.s.nst.bodyReads.Add(1)
		d, err = o.p.Body(o.ctx, o.e)
	}
	st.object(len(d), 0)
	if err == nil && o.e.Rep == npack.Concat && gitpack.Hash(o.e.Kind, d) != o.e.OID {
		err = npack.ErrCorrupt
	}
	if err != nil {
		return 0, nil, o.at.v.s.nativeErr(err)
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

const (
	maxNativeLayers    = 64
	nativeMaxObjects   = 1 << 20
	nativeWriteLoadMax = 8 << 20
)

var errNativeFull = errors.New("store: the repository holds the most native layers")

func (s *Service) putNativeObjects(ctx context.Context, repo Repo, objs []gitpack.Object) ([]gitpack.SHA, bool, error) {
	if s.nwrites == nil || !s.nwrites(repo) {
		return nil, false, nil
	}
	if len(objs) > nativeMaxObjects {
		return s.toGit(repo, fallbackObjects)
	}
	var plan npack.Plan
	for _, o := range objs {
		plan.Add(o.Type, int64(len(o.Data)))
	}
	if plan.WriteBytes() > MemoryBudget {
		return s.toGit(repo, fallbackBudget)
	}
	release, ok := s.TryReserve(plan.WriteBytes())
	if !ok {
		return s.toGit(repo, fallbackBudget)
	}
	defer release()
	buf := bytes.NewBuffer(make([]byte, 0, plan.FileBytes()))
	names, info, err := writeNative(buf, objs, npack.WriterOptions{Plan: &plan})
	if err != nil {
		return nil, false, err
	}
	if nativeLoadNeed(info) > nativeWriteLoadMax {
		return s.toGit(repo, fallbackLoad)
	}
	if _, err := s.publishNative(ctx, repo, buf.Bytes(), info); errors.Is(err, errNativeFull) {
		return s.toGit(repo, fallbackCap)
	} else if err != nil {
		return nil, false, err
	}
	s.nst.writes.Add(1)
	s.nst.writeObjects.Add(int64(len(objs)))
	s.nst.writeBytes.Add(info.Length)
	return names, true, nil
}

func (s *Service) toGit(repo Repo, reason int) ([]gitpack.SHA, bool, error) {
	s.nst.fallbacks[reason].Add(1)
	s.logger.Debug("store: a native write goes to git", "repo", repo.String(), "reason", NativeFallbackReasons[reason])
	return nil, false, nil
}

func nativeLoadNeed(info npack.Info) int64 {
	fences := int64((info.Objects + npack.PageEntries - 1) / npack.PageEntries)
	return nativeFixedBytes + fences*int64(npack.DecodedFenceBytes) + info.FilterLen
}

func writeNative(buf *bytes.Buffer, objs []gitpack.Object, opt npack.WriterOptions) ([]gitpack.SHA, npack.Info, error) {
	w := npack.NewWriter(buf, opt)
	names := make([]gitpack.SHA, len(objs))
	for i, o := range objs {
		oid, err := w.Add(o.Type, o.Data)
		if err != nil {
			return nil, npack.Info{}, err
		}
		names[i] = oid
	}
	info, err := w.Close()
	return names, info, err
}

func (s *Service) putNative(ctx context.Context, repo Repo, objs []gitpack.Object, opt npack.WriterOptions) (midx.Entry, error) {
	var buf bytes.Buffer
	_, info, err := writeNative(&buf, objs, opt)
	if err != nil {
		return midx.Entry{}, err
	}
	return s.publishNative(ctx, repo, buf.Bytes(), info)
}

func (s *Service) publishNative(ctx context.Context, repo Repo, file []byte, info npack.Info) (midx.Entry, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return midx.Entry{}, err
	}
	key := uniqueKey("npack/"+hex.EncodeToString(info.SHA256[:])+".npack", writeID())
	if _, err := s.st.Create(ctx, prefix+"/"+key, file); err != nil {
		return midx.Entry{}, err
	}
	e := midx.Entry{Key: key, Objects: info.Objects, Bytes: info.Length, Size: info.Length, Class: midx.ClassNative, GraphSize: info.GraphLen,
		FileSum: hex.EncodeToString(info.SHA256[:]), TrailerSum: hex.EncodeToString(info.TrailerSHA256[:])}
	r := &manifestReq{step: stepAdd, f: func(m *midx.Manifest) (bool, error) {
		n := 0
		for _, l := range m.Layers {
			if l.IsNative() {
				n++
			}
		}
		if n >= s.ncap {
			return false, errNativeFull
		}
		m.Layers = append(m.Layers, e)
		return true, nil
	}}
	err = s.queueManifest(ctx, repo, r)
	if errors.Is(err, errNativeFull) {
		if rerr := s.index.RetireFiles(ctx, repo.String(), []string{key}, s.clk.Now()); rerr != nil {
			return midx.Entry{}, rerr
		}
		return midx.Entry{}, err
	}
	if err != nil {
		return midx.Entry{}, s.discard(ctx, repo, err, key)
	}
	return e, nil
}

func (s *Service) nativeGraph(ctx context.Context, prefix string, e midx.Entry) (*npack.Graph, error) {
	ck := "cg|" + prefix + "/" + graphID(e)
	if g, ok := s.icache.get(ck); ok {
		s.ihits.Add(1)
		return g.(*npack.Graph), nil
	}
	ch := s.shared(ctx, ck, layerLoadTimeout, func(load context.Context) (any, error) {
		s.imisses.Add(1)
		h, err := s.layer(load, prefix, e)
		if errors.Is(err, ErrInvalid) {
			return nil, midx.ErrCorruptGraph
		}
		if err != nil {
			return nil, err
		}
		off, size := h.nl.p.GraphRegion()
		n := readBudgetFactor * (size + 1)
		switch {
		case size != e.GraphSize || size <= 0:
			s.nst.corruptions.Add(1)
			return nil, midx.ErrCorruptGraph
		case n > s.readBudget:
			return nil, fmt.Errorf("%w: the graph needs more than the read budget", ErrNotFound)
		}
		if err := s.rflight.Acquire(load, n); err != nil {
			return nil, err
		}
		defer s.rflight.Release(n)
		data, err := s.st.GetRange(load, prefix+"/"+e.Key, off, size)
		if err != nil {
			return nil, mapNotFound(err)
		}
		g, err := npack.ParseGraph(data)
		if err != nil || int64(len(data)) != size {
			s.nst.corruptions.Add(1)
			return nil, midx.ErrCorruptGraph
		}
		s.idxBytes.Add(size)
		s.icache.put(ck, g, cap(data)+int(unsafe.Sizeof(npack.Graph{})))
		return g, nil
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		return r.Val.(*npack.Graph), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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
