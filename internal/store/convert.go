package store

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.opentelemetry.io/otel/attribute"
)

const (
	convertHigh = 48
	convertLow  = 16
)

var errNotSelfContained = errors.New("store: a native input of a conversion needs a chunk of another file")

type convertScan struct {
	small      int64
	objects    int64
	large      int
	largeBytes int64
}

// convertCharge is the most memory that a conversion of the scans holds at once: the objects of its largest part, and
// the body and the pack that gitpack.Build holds together for them; the placement list of the run, and the records of
// the index and the graph; and one concatenated object.
func convertCharge(scans []convertScan, part int64) int64 {
	var small, objects int64
	for _, c := range scans {
		small, objects = small+c.small, objects+c.objects+int64(c.large)
	}
	return 3*min(small, part) + objects*convertObjectBytes + gitpack.MaxObjectBytes + maxRun + 4<<20
}

// convertPartBytes bounds the small objects of one part of a conversion. A part is built and written before the next
// is read, so the memory of a conversion does not grow with its layers.
const convertPartBytes = 64 << 20

// convertObjectBytes is the memory of one object beside its data: its gitpack.Object, its place, its index and
// layer records and its graph record.
const convertObjectBytes = 256

// convertNative rewrites the oldest native layers as git layers. A native compaction cannot take a file near its byte
// bound again, so only a conversion keeps the count under the cap. A repository converts from convertHigh native
// layers down to convertLow, so it does not convert on each write at the high mark. The run starts after the newest
// damaged layer, because a run that skipped a native layer could leave a recipe above its chunks.
func (s *Service) convertNative(ctx context.Context, repo Repo, bud Budget) (bool, error) {
	if !s.convert {
		return false, nil
	}
	v, err := s.view(ctx, repo)
	if err != nil {
		return false, err
	}
	var at []int
	for i, e := range v.layers {
		if e.IsNative() {
			at = append(at, i)
		}
	}
	if len(at) <= s.convertLow {
		s.converting.Delete(v.prefix)
		return false, nil
	}
	if _, on := s.converting.Load(v.prefix); !on && len(at) < s.convertHigh {
		return false, nil
	}
	s.converting.Store(v.prefix, true)
	keep := at[len(at)-s.convertLow:]
	at = at[:len(at)-s.convertLow]
	start := 0
	for k, i := range at {
		if _, bad := s.ndamaged.Load(v.prefix + "/" + v.layers[i].Key); bad {
			start = k + 1
		}
	}
	if start > 0 {
		s.nst.convertBarriers.Add(1)
		s.logger.Error("store: a conversion starts after a damaged native layer", "key", v.prefix+"/"+v.layers[at[start-1]].Key)
	}
	var run []int
	var scans []convertScan
	var size, objects int64
	for _, i := range at[start:] {
		c, err := s.scanConvert(ctx, v, i)
		if err != nil {
			return false, err
		}
		if len(run) > 0 && (size+c.small+c.largeBytes > bud.Bytes || objects+c.objects+int64(c.large) > int64(bud.Objects)) {
			break
		}
		if convertCharge(append(scans, c), s.convertPart) > MemoryBudget/2 {
			if len(run) == 0 {
				return false, s.nativeDamage(v, i, ErrTooLarge)
			}
			break
		}
		run, scans = append(run, i), append(scans, c)
		size, objects = size+c.small+c.largeBytes, objects+c.objects+int64(c.large)
	}
	if len(run) == 0 {
		return false, nil
	}
	for _, i := range run {
		if err := s.selfContained(ctx, v, i); err != nil {
			return false, s.nativeDamage(v, i, err)
		}
	}
	for _, i := range append(at[start+len(run):], keep...) {
		if err := s.selfContained(ctx, v, i); errors.Is(err, errNotSelfContained) {
			s.nst.convertBarriers.Add(1)
			s.logger.Error("store: a conversion waits: a newer native layer needs the chunks of another file", "key", v.prefix+"/"+v.layers[i].Key)
			return false, nil
		} else if err != nil {
			return false, err
		}
	}
	did := opCount{reserved: convertCharge(scans, s.convertPart)}
	release, err := s.spareFor(ctx, "vcs.maintain.convert", did.reserved)
	if err != nil {
		return false, err
	}
	defer release()
	ctx, end := StartRootSpan(ctx, "vcs.maintain.convert", attribute.Int("layers", len(run)))
	err = s.buildConvert(ctx, repo, v, run, &did)
	did.end(ctx, end, err, attribute.Int64("bytes_written", did.bytes), attribute.Int64("objects", did.objects))
	if errors.Is(err, errStale) {
		return false, nil
	}
	return err == nil, err
}

func (s *Service) scanConvert(ctx context.Context, v *view, i int) (convertScan, error) {
	release, err := s.spareFor(ctx, "vcs.maintain.convert", nativeScanBytes)
	if err != nil {
		return convertScan{}, err
	}
	defer release()
	var c convertScan
	err = s.eachNative(ctx, v, []int{i}, true, func(_ int, e npack.Entry) error {
		if e.Logical > gitpack.MaxObjectBytes {
			c.large++
			c.largeBytes += int64(e.Logical)
		} else {
			c.small += int64(e.Logical)
			c.objects++
		}
		return nil
	})
	return c, err
}

func (s *Service) buildConvert(ctx context.Context, repo Repo, v *view, run []int, did *opCount) error {
	var places, large []nativePlace
	if err := s.eachNative(ctx, v, run, true, func(in int, e npack.Entry) error {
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
		return cmp.Or(cmp.Compare(a.in, b.in), cmp.Compare(a.e.Offset, b.e.Offset))
	})
	var outs []convertOut
	var entries []midx.Entry
	var err error
	endWrite := func() {}
	defer func() { endWrite() }()
	writing := false
	write := func() {
		if !writing {
			writing = true
			ctx, endWrite = s.writePhase(ctx)
		}
	}
	for len(places) > 0 && err == nil {
		n := s.convertPartLen(places)
		var parts []packOut
		parts, err = s.buildPart(ctx, repo, v, run, places[:n], &large)
		places = places[n:]
		var es []midx.Entry
		if err == nil && len(parts) > 0 {
			write()
			es, err = s.writeOuts(ctx, repo, v.prefix, parts, nil)
		}
		entries = append(entries, es...)
		for _, o := range parts[:len(es)] {
			outs = append(outs, convertOut{o.class, o.objects, int64(len(o.pack))})
		}
	}
	if err == nil {
		write()
		var e midx.Entry
		for _, p := range large {
			if e, err = s.convertLarge(ctx, v, run[p.in], p.e); err != nil {
				break
			}
			entries = append(entries, e)
		}
	}
	old := make([]midx.Entry, len(run))
	retire := make([]string, len(run))
	for k, i := range run {
		old[k], retire[k] = v.layers[i], v.layers[i].Key
	}
	if err == nil {
		err = s.replace(ctx, repo, old, entries, retire)
	}
	if err != nil {
		s.nst.convertDiscards.Add(1)
		var keys []string
		for _, e := range entries {
			keys = append(keys, entryKeys(e)...)
		}
		return s.discard(ctx, repo, err, keys...)
	}
	for _, o := range outs {
		did.bytes, did.objects = did.bytes+o.bytes, did.objects+int64(o.objects)
		if o.class == midx.ClassMeta {
			s.nst.convertMeta.Add(o.bytes)
		} else {
			s.nst.convertBlob.Add(o.bytes)
		}
	}
	for _, e := range entries[len(outs):] {
		did.bytes, did.objects = did.bytes+e.Bytes, did.objects+1
		s.nst.convertLarge.Add(e.Bytes)
	}
	s.nst.conversions.Add(1)
	return nil
}

type convertOut struct {
	class   string
	objects int
	bytes   int64
}

func (s *Service) convertPartLen(places []nativePlace) int {
	var n int
	var size int64
	for ; n < len(places); n++ {
		l := int64(places[n].e.Logical)
		if l > gitpack.MaxObjectBytes {
			continue
		}
		if n > 0 && size+l > s.convertPart {
			break
		}
		size += l
	}
	return n
}

func (s *Service) buildPart(ctx context.Context, repo Repo, v *view, run []int, part []nativePlace, large *[]nativePlace) ([]packOut, error) {
	var meta, blobs []gitpack.Object
	if err := s.nativeRuns(ctx, v, run, part, func(p nativePlace, rec []byte) error {
		if p.e.Logical > gitpack.MaxObjectBytes {
			*large = append(*large, p)
			return nil
		}
		body, err := s.convertBody(ctx, v, run[p.in], p.e, rec)
		if err != nil {
			return err
		}
		o := gitpack.Object{Type: p.e.Kind, Data: body}
		if p.e.Kind == gitpack.Blob {
			blobs = append(blobs, o)
		} else {
			meta = append(meta, o)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var outs []packOut
	for _, b := range []struct {
		objs  []gitpack.Object
		class string
	}{{blobs, midx.ClassBlob}, {meta, midx.ClassMeta}} {
		if len(b.objs) == 0 {
			continue
		}
		o, err := s.wholeOut(ctx, repo, b.objs, b.class)
		if err != nil {
			return nil, err
		}
		outs = append(outs, o)
	}
	return outs, ctx.Err()
}

// convertBody returns the object of the record rec of the native layer i. A concatenated object takes its chunks
// from its own file only: a conversion moves the file into git, where a newer recipe cannot find a chunk.
func (s *Service) convertBody(ctx context.Context, v *view, i int, e npack.Entry, rec []byte) ([]byte, error) {
	var body []byte
	var err error
	if e.Rep == npack.Concat {
		body, err = s.ownChunks(ctx, v, i, e)
	} else {
		body, err = npack.DecodeRecord(e, rec)
	}
	if err != nil {
		return nil, err
	}
	if gitpack.Hash(e.Kind, body) != e.OID {
		return nil, errNativeDamaged
	}
	return body, nil
}

func (s *Service) ownChunks(ctx context.Context, v *view, i int, e npack.Entry) ([]byte, error) {
	h, err := v.handle(ctx, i)
	if err != nil {
		return nil, err
	}
	o := &nativeObject{ctx: ctx, at: layerAt{v, i, h}, p: h.nl.p, e: e}
	recipe, err := o.p.Record(ctx, e)
	if err != nil {
		return nil, err
	}
	n := (int64(e.Logical) + npack.ChunkSize - 1) / npack.ChunkSize
	if int64(len(recipe)) != 20*n {
		return nil, npack.ErrCorrupt
	}
	out := make([]byte, e.Logical)
	missing := make([]int64, n)
	for c := range n {
		missing[c] = c
	}
	if missing, err = o.chunksIn(o.p, recipe, out, missing); err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, errNotSelfContained
	}
	return out, nil
}

// recipeChunks returns the chunks of the concatenated object e of p, which must all be in p: a conversion moves p
// into git, where a newer recipe cannot find a chunk.
func recipeChunks(ctx context.Context, p *npack.Pack, e npack.Entry) ([]npack.Found, error) {
	recipe, err := p.Record(ctx, e)
	if err != nil {
		return nil, err
	}
	n := (int64(e.Logical) + npack.ChunkSize - 1) / npack.ChunkSize
	if int64(len(recipe)) != 20*n {
		return nil, npack.ErrCorrupt
	}
	ids := make([]gitpack.SHA, n)
	for c := range n {
		ids[c] = gitpack.SHA(recipe[20*c : 20*c+20])
	}
	found, err := npack.Layers{p}.EntryMany(ctx, ids)
	if err != nil {
		return nil, err
	}
	for c, f := range found {
		if !f.OK {
			return nil, errNotSelfContained
		}
		if f.Kind != gitpack.Blob || f.Rep == npack.Concat || f.OID != ids[c] {
			return nil, npack.ErrCorrupt
		}
	}
	return found, nil
}

// selfContained is errNotSelfContained when a concatenated object of the native layer i needs a chunk of another
// file. The service keeps each answer that passes, because a native file never changes. It keeps them for each
// repository and only for the native layers of the newest view, so a converted or compacted file leaves the set.
func (s *Service) selfContained(ctx context.Context, v *view, i int) error {
	key := v.layers[i].Key
	if m, ok := s.nself.Load(v.prefix); ok {
		if _, ok := m.(map[string]struct{})[key]; ok {
			return nil
		}
	}
	h, err := v.handle(ctx, i)
	if err != nil {
		return err
	}
	if err := s.eachNative(ctx, v, []int{i}, true, func(_ int, e npack.Entry) error {
		if e.Rep != npack.Concat {
			return nil
		}
		_, err := recipeChunks(ctx, h.nl.p, e)
		return err
	}); err != nil {
		return err
	}
	set := map[string]struct{}{key: {}}
	if m, ok := s.nself.Load(v.prefix); ok {
		old := m.(map[string]struct{})
		for _, e := range v.layers {
			if _, ok := old[e.Key]; ok && e.IsNative() {
				set[e.Key] = struct{}{}
			}
		}
	}
	s.nself.Store(v.prefix, set)
	return nil
}

// convertLarge streams the object e of the native layer i one chunk at a time into a pack of its own, as PutBlob
// stores one, so the conversion never holds the object whole.
func (s *Service) convertLarge(ctx context.Context, v *view, i int, e npack.Entry) (midx.Entry, error) {
	h, err := v.handle(ctx, i)
	if err != nil {
		return midx.Entry{}, err
	}
	p := h.nl.p
	if e.Kind != gitpack.Blob || e.Rep != npack.Concat {
		return midx.Entry{}, s.nativeDamage(v, i, npack.ErrCorrupt)
	}
	found, err := recipeChunks(ctx, p, e)
	if err != nil {
		return midx.Entry{}, s.nativeDamage(v, i, err)
	}
	pr, pw := io.Pipe()
	damaged := make(chan error, 1)
	go func() {
		var err, bad error
		for _, f := range found {
			var rec, d []byte
			if rec, err = p.Record(ctx, f.Entry); err == nil {
				if d, err = npack.DecodeRecord(f.Entry, rec); err == nil && gitpack.Hash(gitpack.Blob, d) != f.OID {
					err = npack.ErrCorrupt
				}
			}
			if errors.Is(err, npack.ErrCorrupt) {
				bad = err
			}
			if err == nil {
				_, err = pw.Write(d)
			}
			if err != nil {
				break
			}
		}
		damaged <- bad
		_ = pw.CloseWithError(err)
	}()
	pk, _, zkey, err := s.putSolo(ctx, v.prefix, e.OID, int64(e.Logical), pr)
	_ = pr.CloseWithError(errPackAbandoned)
	if err != nil {
		if bad := <-damaged; bad != nil || errors.Is(err, ErrInvalid) {
			return midx.Entry{}, s.nativeDamage(v, i, npack.ErrCorrupt)
		}
		return midx.Entry{}, err
	}
	l := indexEntry(pk, 1)
	l.Sizes, l.Class = zkey, midx.ClassLarge
	return l, nil
}
