package gitproto

import (
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"go.majorcontext.com/motte/internal/gitpack"
)

const prefetchBatch = 256

func entryHeader(typ byte, size int64) []byte {
	c := typ<<4 | byte(size&15)
	size >>= 4
	var hdr []byte
	for size > 0 {
		hdr = append(hdr, c|0x80)
		c = byte(size & 0x7f)
		size >>= 7
	}
	return append(hdr, c)
}

// writePack streams shas as a pack of whole objects, one object in memory at a time. When objs is a Copier, an
// object that it can copy goes out as stored, in the order that it chooses.
func writePack(ctx context.Context, w io.Writer, objs Objects, shas []gitpack.SHA) error {
	h := sha1.New()
	mw := io.MultiWriter(w, h)
	head := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x00")
	binary.BigEndian.PutUint32(head[8:], uint32(len(shas)))
	if _, err := mw.Write(head); err != nil {
		return err
	}
	zw, err := zlib.NewWriterLevel(mw, zlib.BestSpeed)
	if err != nil {
		return err
	}
	deflate := func(t gitpack.Type, data []byte) error {
		if _, err := mw.Write(entryHeader(byte(t), int64(len(data)))); err != nil {
			return err
		}
		zw.Reset(mw)
		if _, err := zw.Write(data); err != nil {
			return err
		}
		return zw.Close()
	}
	whole := func(sha gitpack.SHA) error {
		t, data, err := objs.Get(ctx, sha)
		if st, ok := objs.(Streamer); ok && errors.Is(err, ErrLarge) {
			return streamObject(ctx, mw, zw, st, sha)
		}
		if err != nil {
			return err
		}
		return deflate(t, data)
	}
	if cp, ok := objs.(Copier); ok {
		err = cp.Copy(ctx, shas, func(sha gitpack.SHA, raw *gitpack.Raw) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			switch {
			case raw == nil:
				return whole(sha)
			case raw.Whole != nil:
				if raw.Zlib != nil || raw.Delta || raw.Size != int64(len(raw.Whole)) {
					return fmt.Errorf("gitproto: object %s is a whole object that does not match its entry", sha)
				}
				return deflate(raw.Type, raw.Whole)
			}
			if _, err := mw.Write(entryHeader(byte(raw.Type), raw.Size)); err != nil {
				return err
			}
			_, err := mw.Write(raw.Zlib)
			return err
		})
	} else {
		err = writeAhead(ctx, objs, shas, whole)
	}
	if err != nil {
		return err
	}
	_, err = w.Write(h.Sum(nil))
	return err
}

// writeAhead calls write for each of shas in order, reading the next prefetchBatch objects in advance.
func writeAhead(ctx context.Context, objs Objects, shas []gitpack.SHA, write func(gitpack.SHA) error) error {
	pf, _ := objs.(Prefetcher)
	var cur, nxt chan struct{}
	ahead := func(from int) chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			if pf != nil && from < len(shas) {
				pf.Prefetch(ctx, shas[from:min(from+prefetchBatch, len(shas))])
			}
		}()
		return done
	}
	defer func() {
		for _, ch := range []chan struct{}{cur, nxt} {
			if ch != nil {
				<-ch
			}
		}
	}()
	for i, sha := range shas {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i%prefetchBatch == 0 {
			if cur == nil {
				cur = ahead(i)
			}
			nxt = ahead(i + prefetchBatch)
			<-cur
			cur, nxt = nxt, nil
		}
		if err := write(sha); err != nil {
			return err
		}
	}
	return nil
}

// streamObject writes the pack entry of an object that st reads as a stream, through the deflate buffers of zw only.
func streamObject(ctx context.Context, mw io.Writer, zw *zlib.Writer, st Streamer, sha gitpack.SHA) error {
	t, size, rc, err := st.Stream(ctx, sha)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	if _, err := mw.Write(entryHeader(byte(t), size)); err != nil {
		return err
	}
	zw.Reset(mw)
	n, err := io.Copy(zw, io.LimitReader(rc, size+1))
	if err != nil {
		return err
	}
	if n != size {
		return fmt.Errorf("gitproto: object %s streamed %d bytes, want %d", sha, n, size)
	}
	return zw.Close()
}

// WritePack makes no thin deltas, so the pack holds every base that it needs.
func WritePack(ctx context.Context, w io.Writer, objs Objects, shas []gitpack.SHA) error {
	return writePack(ctx, w, objs, shas)
}
