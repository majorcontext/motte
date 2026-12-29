package store

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"unsafe"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.opentelemetry.io/otel/attribute"
)

const nativeScanBytes = 64 << 10

var errNativeDamaged = errors.New("store: a native input of a compaction is damaged")

type nativePlace struct {
	e  npack.Entry
	in int
}

type nativeScan struct {
	plan    npack.Plan
	entries int64
}

// charge is the most memory that the build holds at once: the writer, the placement list, one run, one whole
// concatenated object, and the directory and filter of the output that the check decodes.
func (c nativeScan) charge() int64 {
	fences := c.entries/npack.PageEntries + 1
	return c.plan.WriteBytes() + c.entries*int64(unsafe.Sizeof(nativePlace{})) + maxRun + gitpack.MaxObjectBytes +
		fences*int64(npack.DecodedFenceBytes) + 2*c.entries + nativeFixedBytes
}

func (c nativeScan) loadNeed() int64 {
	return nativeFixedBytes + (c.entries/npack.PageEntries+1)*int64(npack.DecodedFenceBytes) + 2*c.entries
}

// compactNative rewrites the newest window of native layers that the geometric rule picks as one native file. A
// window is consecutive in the native layers of the manifest, and a damaged layer is a barrier, never skipped.
func (s *Service) compactNative(ctx context.Context, repo Repo, bud Budget) (bool, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return false, err
	}
	var seq []midx.Entry
	var at []int
	for i, e := range v.layers {
		if e.IsNative() {
			seq, at = append(seq, e), append(at, i)
		}
	}
	barrier := func(e midx.Entry) bool { _, bad := s.ndamaged.Load(v.prefix + "/" + e.Key); return bad }
	for limit, fanIn := len(seq), maxFanIn; ; {
		p, ok := midx.PlanNative(seq[:limit], barrier, bud.Bytes, min(bud.Objects, nativeMaxObjects), fanIn)
		if !ok {
			return false, nil
		}
		run := at[p.Lo:p.Hi]
		sc, err := s.scanNative(ctx, v, run)
		if err != nil {
			return false, err
		}
		if sc.charge() > MemoryBudget || sc.loadNeed() > nativeWriteLoadMax {
			if fanIn = p.Hi - p.Lo - 1; fanIn < 2 {
				limit, fanIn = p.Hi-1, maxFanIn
			}
			continue
		}
		ctx, end := StartRootSpan(ctx, "vcs.maintain.compact", attribute.Int("layers", len(run)), attribute.String("class", midx.ClassNative))
		var did opCount
		err = s.buildNative(ctx, repo, v, run, sc, &did)
		did.end(ctx, end, err, attribute.Int64("bytes_written", did.bytes), attribute.Int64("objects", did.objects))
		if errors.Is(err, errStale) {
			return false, nil
		}
		return err == nil, err
	}
}

func (s *Service) scanNative(ctx context.Context, v *view, run []int) (nativeScan, error) {
	release, err := s.spareFor(ctx, "vcs.maintain.compact", nativeScanBytes)
	if err != nil {
		return nativeScan{}, err
	}
	defer release()
	var sc nativeScan
	err = s.eachNative(ctx, v, run, false, func(_ int, e npack.Entry) error {
		sc.plan.Add(e.Kind, int64(e.Logical))
		sc.entries++
		return nil
	})
	return sc, err
}

// eachNative gives f the entries of the native layers run. A concatenated object over gitpack.MaxObjectBytes is damage,
// except a blob of at most gitpack.MaxLargeObjectBytes when large is true.
func (s *Service) eachNative(ctx context.Context, v *view, run []int, large bool, f func(in int, e npack.Entry) error) error {
	for in, i := range run {
		h, err := v.handle(ctx, i)
		if err != nil {
			return s.nativeDamage(v, i, err)
		}
		for pg := range h.nl.p.Pages() {
			if err := ctx.Err(); err != nil {
				return err
			}
			es, err := h.nl.p.Page(ctx, pg)
			if err != nil {
				return s.nativeDamage(v, i, err)
			}
			for _, e := range es {
				if e.Rep == npack.Concat && e.Logical > gitpack.MaxObjectBytes && (!large || e.Kind != gitpack.Blob || e.Logical > gitpack.MaxLargeObjectBytes) {
					return s.nativeDamage(v, i, npack.ErrCorrupt)
				}
				if err := f(in, e); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// nativeDamage marks the layer as a barrier for later plans of this process when err is damage of its file, or a
// load that can never fit. The load of a layer counts its own damage (ErrInvalid, midx.ErrCorrupt), so only damage
// that the compaction found itself counts here, once for each file.
func (s *Service) nativeDamage(v *view, i int, err error) error {
	counted := errors.Is(err, ErrInvalid) || errors.Is(err, midx.ErrCorrupt) || errors.Is(err, ErrTooLarge) || errors.Is(err, errNotSelfContained)
	if !counted && !errors.Is(err, npack.ErrCorrupt) && !errors.Is(err, npack.ErrNotFound) && !errors.Is(err, errNativeDamaged) {
		return err
	}
	key := v.prefix + "/" + v.layers[i].Key
	if _, seen := s.ndamaged.LoadOrStore(key, true); !seen {
		if !counted {
			s.corrupt(v.prefix)
		}
		s.logger.Error("store: a native layer cannot be compacted; compaction leaves it as it is", "key", key, "err", err)
	}
	return err
}

func (s *Service) buildNative(ctx context.Context, repo Repo, v *view, run []int, sc nativeScan, did *opCount) error {
	did.reserved = sc.charge()
	release, err := s.spare(did.reserved)
	if err != nil {
		return err
	}
	defer release()
	places := make([]nativePlace, 0, sc.entries)
	if err := s.eachNative(ctx, v, run, false, func(in int, e npack.Entry) error {
		places = append(places, nativePlace{e, in})
		return nil
	}); err != nil {
		return err
	}
	slices.SortFunc(places, func(a, b nativePlace) int {
		return cmp.Or(bytes.Compare(a.e.OID[:], b.e.OID[:]), cmp.Compare(b.in, a.in))
	})
	places = slices.CompactFunc(places, func(a, b nativePlace) bool { return a.e.OID == b.e.OID })
	slices.SortFunc(places, func(a, b nativePlace) int {
		return cmp.Or(cmp.Compare(b.in, a.in), cmp.Compare(a.e.Offset, b.e.Offset))
	})
	buf := bytes.NewBuffer(make([]byte, 0, sc.plan.FileBytes()))
	w := npack.NewWriter(buf, npack.WriterOptions{Plan: &sc.plan})
	if err := s.nativeRuns(ctx, v, run, places, func(p nativePlace, rec []byte) error {
		return s.addNative(ctx, v, run[p.in], w, p, rec)
	}); err != nil {
		return err
	}
	info, err := w.Close()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := checkNative(ctx, buf.Bytes(), info, s.nedit); err != nil {
		return err
	}
	if nativeLoadNeed(info) > nativeWriteLoadMax {
		return errors.New("store: a native compaction made a file over the load bound")
	}
	ctx, endWrite := s.writePhase(ctx)
	defer endWrite()
	key := nativeKey(info)
	if _, err := s.st.Create(ctx, v.prefix+"/"+key, buf.Bytes()); err != nil {
		return err
	}
	old := make([]midx.Entry, len(run))
	var retire []string
	for k, i := range run {
		old[k] = v.layers[i]
		retire = append(retire, v.layers[i].Key)
	}
	if err := s.replace(ctx, repo, old, []midx.Entry{nativeEntry(key, info)}, retire); err != nil {
		return s.discard(ctx, repo, err, key)
	}
	did.bytes, did.objects = info.Length, int64(info.Objects)
	s.stats.compactRuns.Add(1)
	s.stats.compactBytes.Add(info.Length)
	s.stats.compactObjects.Add(int64(info.Objects))
	return nil
}

// nativeRuns reads the records of places, which are sorted by input and offset, in runs of at most maxRun bytes, and
// gives each record to f. An error of f marks the input as damaged.
func (s *Service) nativeRuns(ctx context.Context, v *view, run []int, places []nativePlace, f func(p nativePlace, rec []byte) error) error {
	for i := 0; i < len(places); {
		in, start := places[i].in, places[i].e.Offset
		j, end := i, start
		for j < len(places) && places[j].in == in && places[j].e.Offset+places[j].e.Stored-start <= maxRun {
			end = max(end, places[j].e.Offset+places[j].e.Stored)
			j++
		}
		if j == i {
			return s.nativeDamage(v, run[in], npack.ErrCorrupt)
		}
		l := v.layers[run[in]]
		rd := &packReader{svc: s, st: s.st, key: v.prefix + "/" + l.Key, size: l.Bytes}
		d, err := rd.read(ctx, int64(start), int64(end))
		if err != nil {
			return err
		}
		if uint64(len(d)) != end-start {
			return errors.New("store: short read of a native run")
		}
		for _, p := range places[i:j] {
			if err := f(p, d[p.e.Offset-start:p.e.Offset-start+p.e.Stored]); err != nil {
				return s.nativeDamage(v, run[p.in], err)
			}
		}
		i = j
	}
	return nil
}

func (s *Service) addNative(ctx context.Context, v *view, i int, w *npack.Writer, p nativePlace, rec []byte) error {
	if p.e.Rep == npack.Concat {
		h, err := v.handle(ctx, i)
		if err != nil {
			return err
		}
		o := &nativeObject{ctx: ctx, at: layerAt{v, i, h}, p: h.nl.p, e: p.e}
		body, err := o.concat()
		if err != nil {
			return err
		}
		if gitpack.Hash(p.e.Kind, body) != p.e.OID {
			return errNativeDamaged
		}
		_, err = w.AddReader(p.e.Kind, int64(len(body)), bytes.NewReader(body))
		return err
	}
	body, err := npack.DecodeRecord(p.e, rec)
	if err != nil {
		return err
	}
	if gitpack.Hash(p.e.Kind, body) != p.e.OID {
		return errNativeDamaged
	}
	_, err = w.Add(p.e.Kind, body)
	return err
}
