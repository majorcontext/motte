package store

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

// largeRangeBytes is the range that a stream of a blob reads from the bucket at a time.
const largeRangeBytes = 1 << 20

const largeAhead = 4

const LargeAheadBytes = largeAhead * largeRangeBytes

// PutBlob stores the blob sha of size bytes, over gitpack.MaxObjectBytes, which it reads from r, as a pack of its own in a layer of class
// midx.ClassLarge. It holds the buffers of one deflate and of one bucket upload, never the blob. The blob must hash to
// sha and have size bytes, else nothing is stored and the answer is ErrInvalid. A blob that repo holds is not stored
// again. The pack has a name that only sha makes, so two writers of one blob add one layer.
func (s *Service) PutBlob(ctx context.Context, repo Repo, sha gitpack.SHA, size int64, r io.Reader) error {
	if size <= gitpack.MaxObjectBytes {
		return ErrInvalid
	}
	if size > gitpack.MaxLargeObjectBytes {
		return ErrTooLarge
	}
	v, err := s.view(ctx, repo)
	if err != nil {
		return err
	}
	if _, err := v.locate(ctx, sha); err == nil || !errors.Is(err, ErrNotFound) {
		return err
	}
	prefix, err := repoPrefix(repo)
	if err != nil {
		return err
	}
	pk, idx, zkey, err := s.putSolo(ctx, prefix, sha, size, r)
	if err != nil {
		return s.refused(ctx, repo, err)
	}
	added, err := s.addPack(ctx, repo, pk, idx, nil, zkey, nil, midx.ClassLarge)
	if err != nil || added {
		return err
	}
	err = s.index.RetireFiles(ctx, repo.String(), []string{pk.Key, pk.Idx}, s.clk.Now())
	return s.discard(ctx, repo, err, pk.Key, pk.Idx, zkey)
}

// putSolo uploads the pack of the one blob sha of size bytes that r holds, its index and its size file, and returns
// the pack, the index and the key of the size file.
func (s *Service) putSolo(ctx context.Context, prefix string, sha gitpack.SHA, size int64, r io.Reader) (midx.Pack, []byte, string, error) {
	id := sha256.Sum256([]byte("large\x00" + sha.String()))
	pk := midx.Pack{ID: hex.EncodeToString(id[:])}
	wid := writeID()
	pk.Key, pk.Idx = uniqueKey(pk.ID+".pack", wid), uniqueKey(pk.ID+".idx", wid)
	pr, pw := io.Pipe()
	done := make(chan soloPack, 1)
	go func() {
		sp, err := writeSolo(pw, s.names, sha, size, r)
		_ = pw.CloseWithError(err)
		done <- sp
	}()
	created, err := s.st.CreateFrom(ctx, prefix+"/"+pk.Key, pr)
	_ = pr.CloseWithError(errPackAbandoned)
	switch {
	case err != nil:
		// The writer's ErrInvalid reaches here as the read error of the pipe. The writer may still be in a read of r,
		// which only the owner of r can end, so the store does not wait for it.
		return pk, nil, "", err
	case !created:
		return pk, nil, "", fmt.Errorf("store: pack %s is present: %w", pk.Key, ErrInvalid)
	}
	sp := <-done
	pk.Bytes = sp.bytes
	idx := gitpack.BuildIdx([]gitpack.IdxEntry{{Name: sha, CRC: sp.crc, Off: 12}}, sp.sum)
	zfile := midx.BuildSizes([]uint32{midx.EncodeSize(size)})
	zkey := sizeKey(zfile)
	if zkey != "" {
		if err := s.storeSizes(ctx, prefix, zkey, zfile, 1); err != nil {
			return pk, idx, "", err
		}
	}
	if _, err := s.st.Create(ctx, prefix+"/"+pk.Idx, idx); err != nil {
		return pk, idx, zkey, err
	}
	return pk, idx, zkey, nil
}

var errPackAbandoned = errors.New("store: the upload of the pack ended")

// soloPack is what writeSolo learned of the pack that it wrote: what the index needs and its length.
type soloPack struct {
	crc   uint32
	sum   [20]byte
	bytes int64
}

// writeSolo writes a pack of the one whole blob that r holds. It checks the size and the name of the blob before the
// last bytes of the pack, so a reader of the pipe never gets a whole pack of a wrong blob.
func writeSolo(w io.Writer, names gitpack.Names, sha gitpack.SHA, size int64, r io.Reader) (soloPack, error) {
	var sp soloPack
	fail := func(err error) (soloPack, error) { return soloPack{}, err }
	packSum := sha1.New()
	out := &countWriter{w: io.MultiWriter(w, packSum)}
	var head [12]byte
	copy(head[:], "PACK")
	binary.BigEndian.PutUint32(head[4:], 2)
	binary.BigEndian.PutUint32(head[8:], 1)
	if _, err := out.Write(head[:]); err != nil {
		return fail(err)
	}
	crc := crc32.NewIEEE()
	entry := io.MultiWriter(out, crc)
	if _, err := entry.Write(entryHeader(gitpack.Blob, size)); err != nil {
		return fail(err)
	}
	zw, _ := zlib.NewWriterLevel(entry, zlib.BestSpeed)
	name := names.Start(gitpack.Blob, size)
	n, err := io.Copy(io.MultiWriter(zw, name), io.LimitReader(r, size+1))
	switch {
	case err != nil:
		return fail(err)
	case n != size:
		return fail(ErrInvalid)
	}
	switch sum, attacked := name.CollisionResistantSum(nil); {
	case attacked:
		return fail(&gitpack.CollisionError{Name: sha})
	case !bytes.Equal(sum, sha[:]):
		return fail(ErrInvalid)
	}
	if err := zw.Close(); err != nil {
		return fail(err)
	}
	copy(sp.sum[:], packSum.Sum(nil))
	if _, err := out.Write(sp.sum[:]); err != nil {
		return fail(err)
	}
	sp.crc, sp.bytes = crc.Sum32(), out.n
	return sp, nil
}

// entryHeader is the pack entry header of a whole object of type t and size bytes.
func entryHeader(t gitpack.Type, size int64) []byte {
	c := byte(t)<<4 | byte(size&15)
	size >>= 4
	var out []byte
	for size > 0 {
		out = append(out, c|0x80)
		c = byte(size & 0x7f)
		size >>= 7
	}
	return append(out, c)
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// OpenBlob returns the size and a reader of the blob sha. A blob that a pack stores whole streams from the bucket in
// ranges of largeRangeBytes that skip the range cache, so a large blob never pushes out the ranges of other requests;
// a blob that a pack stores as a delta is at most gitpack.MaxObjectBytes and reads as Get does, after a non-nil grow
// is called with its footprint. The reader holds ctx. An object that is not a blob is ErrInvalid.
func (s *Service) OpenBlob(ctx context.Context, repo Repo, sha gitpack.SHA, grow func(size int64) error) (int64, io.ReadCloser, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return 0, nil, err
	}
	return v.openBlob(ctx, sha, grow)
}

// OpenBlob is Service.OpenBlob on the layers that the reader holds.
func (r *Reader) OpenBlob(ctx context.Context, sha gitpack.SHA, grow func(size int64) error) (int64, io.ReadCloser, error) {
	return r.v.openBlob(ctx, sha, grow)
}

func (v *view) openBlob(ctx context.Context, sha gitpack.SHA, grow func(size int64) error) (int64, io.ReadCloser, error) {
	o, err := v.locate(ctx, sha)
	if err != nil {
		return 0, nil, err
	}
	t, size, rc, err := o.stream(ctx)
	if errors.Is(err, errWhole) {
		var d []byte
		switch t, d, err = v.getSized(ctx, sha, grow); {
		case err != nil:
			return 0, nil, err
		case t != gitpack.Blob:
			return 0, nil, ErrInvalid
		}
		return int64(len(d)), io.NopCloser(bytes.NewReader(d)), nil
	}
	switch {
	case err != nil:
		return 0, nil, err
	case t != gitpack.Blob:
		_ = rc.Close()
		return 0, nil, ErrInvalid
	}
	return size, rc, nil
}

// cancelCloser ends the reads that a stream started ahead when the stream closes.
type cancelCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelCloser) Close() error {
	c.cancel()
	return c.ReadCloser.Close()
}

// largeReader reads a pack for one stream: it keeps the last range that it read and reads the next one when a read
// leaves it. When it reads a range, it also starts the largeAhead ranges after it, so the reads of one stream overlap.
// It takes the bytes of each bucket read from the read budget of the service, as a cached read does. One goroutine
// uses it.
type largeReader struct {
	s     *Service
	ctx   context.Context
	key   string
	size  int64
	off   int64
	buf   []byte
	ahead map[int64]*largeRange
	// shared makes the reads go through the range cache, for a file that many requests read at one time.
	shared bool
}

type largeRange struct {
	done chan struct{}
	data []byte
	err  error
}

func (r *largeReader) Size() int64 { return r.size }

func (r *largeReader) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	for n < len(p) {
		at := off + int64(n)
		if at >= r.size {
			return n, io.EOF
		}
		if at < r.off || at >= r.off+int64(len(r.buf)) {
			if err := r.fill(at); err != nil {
				return n, err
			}
		}
		n += copy(p[n:], r.buf[at-r.off:])
	}
	return n, nil
}

func (r *largeReader) fill(at int64) error {
	rg := r.start(at)
	for k := int64(1); k <= largeAhead && at+k*largeRangeBytes < r.size; k++ {
		r.start(at + k*largeRangeBytes)
	}
	select {
	case <-rg.done:
	case <-r.ctx.Done():
		return r.ctx.Err()
	}
	delete(r.ahead, at)
	if rg.err != nil {
		return rg.err
	}
	r.off, r.buf = at, rg.data
	return nil
}

func (r *largeReader) start(at int64) *largeRange {
	if rg, ok := r.ahead[at]; ok {
		return rg
	}
	if r.ahead == nil {
		r.ahead = map[int64]*largeRange{}
	}
	rg := &largeRange{done: make(chan struct{})}
	r.ahead[at] = rg
	go func() {
		defer close(rg.done)
		k := rangeKey{pack: r.key, off: at, end: min(at+largeRangeBytes, r.size)}
		d, err := r.read(k)
		switch {
		case err != nil:
			rg.err = mapNotFound(err)
		case int64(len(d)) != k.end-k.off:
			rg.err = fmt.Errorf("store: short read of pack %s: %w", r.key, ErrInvalid)
		default:
			rg.data = d
		}
	}()
	return rg
}

func (r *largeReader) read(k rangeKey) ([]byte, error) {
	if r.shared {
		return r.s.sharedRange(r.ctx, r.s.st, k)
	}
	release, err := r.s.admitRead(r.ctx, readBudgetFactor*(k.end-k.off))
	if err != nil {
		return nil, err
	}
	defer release()
	return r.s.readRange(r.ctx, r.s.st, k)
}
