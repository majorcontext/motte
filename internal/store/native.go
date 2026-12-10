package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"golang.org/x/sync/errgroup"
	"io"
	"slices"
	"strings"
	"unsafe"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/meta"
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
	prefix := strings.TrimSuffix(key, "/"+e.Key)
	sum, err := hex.DecodeString(e.TrailerSum)
	if err != nil || len(sum) != 32 || e.Size <= 0 {
		s.corrupt(prefix)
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
			s.corrupt(prefix)
			err = midx.ErrCorrupt
		}
		if err == nil {
			err = p.LoadFilter(ctx)
		}
		if err != nil {
			release()
			return nil, 0, nil, s.nativeErr(prefix, err)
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

// hasChunk bounds the names of one presence lookup in a native layer, because its answer holds an entry for each name.
const hasChunk = 512

func (l *nativeLayer) absent(ctx context.Context, at layerAt, names []gitpack.SHA) ([]gitpack.SHA, error) {
	var out []gitpack.SHA
	for len(names) > 0 {
		chunk := names[:min(hasChunk, len(names))]
		fs, err := npack.Layers{l.p}.EntryMany(ctx, chunk)
		if err != nil {
			return nil, at.v.s.nativeErr(at.v.prefix, err)
		}
		for j, sha := range chunk {
			if !fs[j].OK {
				out = append(out, sha)
			}
		}
		names = names[len(chunk):]
	}
	return out, nil
}

func (l *nativeLayer) find(ctx context.Context, at layerAt, sha gitpack.SHA) (object, bool, error) {
	e, ok, err := l.p.Lookup(ctx, sha)
	if err != nil || !ok {
		return nil, false, at.v.s.nativeErr(at.v.prefix, err)
	}
	return &nativeObject{ctx: ctx, at: at, p: l.p, e: e}, true, nil
}

func (l *nativeLayer) stat(ctx context.Context, at layerAt, names []gitpack.SHA) ([]npack.Stat, error) {
	st, err := npack.Layers{l.p}.StatMany(ctx, names)
	return st, at.v.s.nativeErr(at.v.prefix, err)
}

func (l *nativeLayer) place(ctx context.Context, at layerAt, names []gitpack.SHA, _ bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error) {
	fs, err := npack.Layers{l.p}.EntryMany(ctx, names)
	if err != nil {
		return nil, nil, nil, at.v.s.nativeErr(at.v.prefix, err)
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
	st, err := l.stat(ctx, at, names)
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

func (o *nativeObject) footprint(bool) (int64, error) {
	if o.e.Logical > gitpack.MaxObjectBytes {
		return 0, ErrTooLarge
	}
	return int64(o.e.Logical), nil
}

func (o *nativeObject) get(st *Stats, _ func(int64) error) (gitpack.Type, []byte, error) {
	if o.e.Logical > gitpack.MaxObjectBytes {
		return 0, nil, ErrTooLarge
	}
	var d []byte
	var err error
	rec := o.at.v.ahead.coverKey(o.at.h.key, int64(o.e.Offset), int64(o.e.Offset+o.e.Stored))
	switch {
	case o.e.Located:
		d, err = o.locatedBody(rec)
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
		return 0, nil, o.at.v.s.nativeErr(o.at.v.prefix, err)
	}
	if o.e.Kind == gitpack.Commit && !o.e.Located {
		o.uncovered()
	}
	return o.e.Kind, d, nil
}

// uncovered counts a commit that the cached graph of its file neither holds nor lists: a walk would skip the file
// for it. It reads nothing.
func (o *nativeObject) uncovered() {
	l := o.at.v.layers[o.at.i]
	if graphID(l) == "" {
		return
	}
	g, ok := o.at.v.s.icache.get("cg|" + o.at.v.prefix + "/" + graphID(l))
	if ok && g.(*npack.Graph).Absent(o.e.OID) {
		o.at.v.s.corrupt(o.at.v.prefix)
	}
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
	out := make([]byte, o.e.Logical)
	missing := make([]int64, n)
	for c := range n {
		missing[c] = c
	}
	missing, err = o.chunksIn(o.p, recipe, out, missing)
	v := o.at.v
	for j := o.at.i - 1; j >= 0 && err == nil && len(missing) > 0; j-- {
		if !v.layers[j].IsNative() {
			continue
		}
		h, herr := v.handle(o.ctx, j)
		if herr != nil {
			return nil, herr
		}
		missing, err = o.chunksIn(h.nl.p, recipe, out, missing)
	}
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, npack.ErrNotFound
	}
	return out, nil
}

const concatReaders = 4

// Each slot has the capacity of its chunk only, so a bad record cannot write into the slot of another worker.
func (o *nativeObject) chunksIn(p *npack.Pack, recipe, out []byte, missing []int64) ([]int64, error) {
	ids := make([]gitpack.SHA, len(missing))
	for i, c := range missing {
		ids[i] = gitpack.SHA(recipe[20*c : 20*c+20])
	}
	found, err := npack.Layers{p}.EntryMany(o.ctx, ids)
	if err != nil {
		return nil, err
	}
	g, ctx := errgroup.WithContext(o.ctx)
	g.SetLimit(concatReaders)
	rest := missing[:0:0]
	for i, c := range missing {
		e := found[i]
		if !e.OK {
			rest = append(rest, c)
			continue
		}
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			from, to := c*npack.ChunkSize, min(int64(len(out)), (c+1)*npack.ChunkSize)
			if e.Kind != gitpack.Blob || e.Rep == npack.Concat || e.OID != ids[i] || int64(e.Logical) != to-from {
				return npack.ErrCorrupt
			}
			rec, err := p.Record(ctx, e.Entry)
			if err != nil {
				return err
			}
			_, err = npack.DecodeRecordInto(e.Entry, rec, out[from:from:to])
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return rest, nil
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
	names, info, err := writeNative(buf, objs, npack.WriterOptions{Plan: &plan}, s.nedit)
	if errors.Is(err, npack.ErrCoverage) {
		s.logger.Error("store: a native file does not account for every commit; the write goes to git", "repo", repo.String())
		return s.toGit(repo, fallbackCoverage)
	}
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
	if p, err := repoPrefix(repo); err == nil {
		s.nrepo(p).writes.Add(1)
	}
	s.nst.writeObjects.Add(int64(len(objs)))
	s.nst.writeBytes.Add(info.Length)
	return names, true, nil
}

func (s *Service) toGit(repo Repo, reason int) ([]gitpack.SHA, bool, error) {
	s.nst.fallbacks[reason].Add(1)
	if p, err := repoPrefix(repo); err == nil {
		s.nrepo(p).fallbacks[reason].Add(1)
	}
	s.logger.Debug("store: a native write goes to git", "repo", repo.String(), "reason", NativeFallbackReasons[reason])
	return nil, false, nil
}

func nativeLoadNeed(info npack.Info) int64 {
	fences := int64((info.Objects + npack.PageEntries - 1) / npack.PageEntries)
	return nativeFixedBytes + fences*int64(npack.DecodedFenceBytes) + info.FilterLen
}

// writeNative checks the file that it wrote before any caller uploads it: a commit that the graph neither holds nor
// lists would make a walk skip the file.
func writeNative(buf *bytes.Buffer, objs []gitpack.Object, opt npack.WriterOptions, edit func([]byte)) ([]gitpack.SHA, npack.Info, error) {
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
	if err != nil {
		return nil, npack.Info{}, err
	}
	if err := checkNative(context.Background(), buf.Bytes(), info, edit); err != nil {
		return nil, npack.Info{}, err
	}
	return names, info, nil
}

func checkNative(ctx context.Context, file []byte, info npack.Info, edit func([]byte)) error {
	if edit != nil {
		edit(file)
	}
	p, err := npack.Open(ctx, npack.Bytes(file), info.TrailerSHA256, npack.Options{})
	if err == nil {
		err = p.CheckGraphCoverage(ctx)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("%w: %w", npack.ErrCoverage, err)
	}
	return nil
}

func (s *Service) putNative(ctx context.Context, repo Repo, objs []gitpack.Object, opt npack.WriterOptions) (midx.Entry, error) {
	var buf bytes.Buffer
	_, info, err := writeNative(&buf, objs, opt, s.nedit)
	if err != nil {
		return midx.Entry{}, err
	}
	return s.publishNative(ctx, repo, buf.Bytes(), info)
}

func nativeEntry(key string, info npack.Info) midx.Entry {
	return midx.Entry{Key: key, Objects: info.Objects, Bytes: info.Length, Size: info.Length, Class: midx.ClassNative, GraphSize: info.GraphLen,
		FileSum: hex.EncodeToString(info.SHA256[:]), TrailerSum: hex.EncodeToString(info.TrailerSHA256[:])}
}

func nativeKey(info npack.Info) string {
	return uniqueKey("npack/"+hex.EncodeToString(info.SHA256[:])+".npack", writeID())
}

func (s *Service) publishNative(ctx context.Context, repo Repo, file []byte, info npack.Info) (midx.Entry, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return midx.Entry{}, err
	}
	key := nativeKey(info)
	if _, err := s.st.Create(ctx, prefix+"/"+key, file); err != nil {
		return midx.Entry{}, err
	}
	e := nativeEntry(key, info)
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
			s.corrupt(prefix)
			return nil, midx.ErrCorruptGraph
		case n > s.readBudget:
			return nil, fmt.Errorf("%w: the graph needs more than the read budget", ErrNotFound)
		}
		release, err := s.admitRead(load, n)
		if err != nil {
			return nil, err
		}
		defer release()
		data, err := s.st.GetRange(load, prefix+"/"+e.Key, off, size)
		if err != nil {
			return nil, mapNotFound(err)
		}
		g, err := h.nl.p.ParseGraph(data)
		if err != nil || int64(len(data)) != size {
			s.corrupt(prefix)
			return nil, midx.ErrCorruptGraph
		}
		if g.LocationsDamaged() || g.OmittedDamaged() {
			s.corrupt(prefix)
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
