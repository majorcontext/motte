package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/meta"
)

// layerChunkAge is how long a chunk stays that no layer lists. A builder stores its chunks before their list.
const layerChunkAge = 24 * time.Hour

// layerChunkDrop is the most chunks that one step of collect removes.
const layerChunkDrop = 256

// The bucket can finish a write after this deadline and even after collection.
const layerChunkTime = 10 * time.Minute

// ChunkBody is the body of a chunk of Size bytes. Stop ends a Read that blocks, because PutLayerChunk returns only after
// the last one.
type ChunkBody struct {
	io.Reader
	Size int64
	Stop func()
}

// PutLayerChunk checks the chunk name in body while it uploads it, and returns what keep, which stores the record,
// makes of it. A repository without a manifest has no layer, and maintenance does not visit it, so it gets ErrNotFound.
// It holds the buffers of one decoder and of one bucket upload, never the chunk. A wrong chunk is ErrInvalid. The
// object is recorded as retired, so it goes after the grace unless keep took it, and at once when keep finds that the
// repository is deleted. keep runs also after the end of ctx, so that nobody has to find out later whether it did.
func (s *Service) PutLayerChunk(ctx context.Context, repo Repo, name string, body ChunkBody, keep func(context.Context, meta.LayerChunk) (meta.LayerChunk, error)) (meta.LayerChunk, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return meta.LayerChunk{}, err
	}
	if _, err := s.index.Manifest(ctx, repo.String()); errors.Is(err, meta.ErrNotFound) {
		return meta.LayerChunk{}, ErrNotFound
	} else if err != nil {
		return meta.LayerChunk{}, err
	}
	c := meta.LayerChunk{Name: name, Object: uniqueKey("layerchunks/"+name+".chunk", writeID()), Stored: body.Size}
	upload, end := clock.WithTimeout(ctx, s.clk, layerChunkTime, "layer chunk")
	defer end()
	if err := s.index.RetireFiles(upload, repo.String(), []string{c.Object}, s.clk.Now()); err != nil {
		return meta.LayerChunk{}, err
	}
	if err := upload.Err(); err != nil {
		return meta.LayerChunk{}, err
	}
	pr, pw := io.Pipe()
	digest := sha256.New()
	done := make(chan *layerchunk.Reader, 1)
	go func() {
		// The upload gets the end of the stream only when the whole chunk was right, so a wrong one makes no object.
		cr, err := checkChunk(io.TeeReader(body, io.MultiWriter(pw, digest)), name)
		_ = pw.CloseWithError(err)
		done <- cr
	}()
	created, err := s.st.CreateFrom(upload, prefix+"/"+c.Object, pr)
	_ = pr.CloseWithError(errPackAbandoned)
	if (err != nil || !created) && !errors.Is(err, layerchunk.ErrInvalid) {
		body.Stop()
	}
	cr := <-done
	if err == nil {
		err = upload.Err()
		if created && err != nil {
			return meta.LayerChunk{}, errors.Join(err, s.removeLateChunk(ctx, repo, prefix, c.Object))
		}
	}
	switch {
	case errors.Is(err, layerchunk.ErrInvalid):
		return meta.LayerChunk{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	case err != nil:
		return meta.LayerChunk{}, err
	case !created:
		return meta.LayerChunk{}, fmt.Errorf("store: the object of a layer chunk is present: %w", ErrInvalid)
	}
	c.Plain, c.Blobs, c.Digest = cr.Plain, int64(cr.Blobs), hex.EncodeToString(digest.Sum(nil))
	kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()
	kept, err := keep(kctx, c)
	return kept, s.discard(ctx, repo, err, c.Object)
}

// Only the successful creator can remove this write. No call to keep has started.
func (s *Service) removeLateChunk(ctx context.Context, repo Repo, prefix, object string) error {
	ctx = context.WithoutCancel(ctx)
	del, cancel := context.WithTimeout(ctx, batchTimeout)
	err := s.deleteKey(del, prefix+"/"+object)
	cancel()
	if err == nil {
		return nil
	}
	record, stop := context.WithTimeout(ctx, batchTimeout)
	defer stop()
	retry := s.index.RetireFiles(record, repo.String(), []string{object}, s.clk.Now())
	return errors.Join(err, s.discard(ctx, repo, retry, object))
}

func checkChunk(r io.Reader, name string) (*layerchunk.Reader, error) {
	cr, err := layerchunk.Open(r)
	if err != nil {
		return nil, err
	}
	return cr, cr.Each(name, func(layerchunk.Blob, []byte) error { return nil })
}

// OpenLayerChunk streams the stored bytes of a chunk in ranges, as OpenBlob does, but through the range cache: the nodes
// that start together read the same chunks. The caller closes the reader.
func (s *Service) OpenLayerChunk(ctx context.Context, repo Repo, c meta.LayerChunk) (io.ReadCloser, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	lr := &largeReader{s: s, ctx: ctx, key: prefix + "/" + c.Object, size: c.Stored, shared: true}
	if err := lr.fill(0); err != nil {
		cancel()
		return nil, err
	}
	return cancelCloser{io.NopCloser(io.NewSectionReader(lr, 0, c.Stored)), cancel}, nil
}
