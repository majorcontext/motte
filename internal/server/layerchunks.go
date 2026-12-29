package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// chunkHold is how long a workspace has the claim to build the chunks of a layer. It extends the claim while it builds.
	chunkHold = 5 * time.Minute
	// maxLayerChunks is the most chunks of a layer, which hold 16 GiB of plain bytes.
	maxLayerChunks = 128
	// chunkSlots bounds the chunks that are being decoded, of which one repository has at most half.
	chunkSlots = 2
	// reservePutChunk is reservePutBlob, the window, the blocks and the output of the decoder, and the table of a chunk.
	reservePutChunk = reservePutBlob + 2*layerchunk.MaxWindow + 8<<20
)

var errChunksMissing = errors.New("server: a layer list names a chunk that is not stored")

func chunkViews(cs []meta.LayerChunk) []api.LayerChunk {
	out := make([]api.LayerChunk, len(cs))
	for i, c := range cs {
		out[i] = chunkView(c)
	}
	return out
}

func chunkView(c meta.LayerChunk) api.LayerChunk {
	return api.LayerChunk{Name: c.Name, Digest: c.Digest, Stored: c.Stored, Plain: c.Plain, Blobs: c.Blobs}
}

func (s *Server) claimLayerChunks(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	if !layerKey(key) {
		return store.ErrInvalid
	}
	got, err := s.fenced(c).ClaimLayerChunks(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, key, chunkHold)
	if err != nil {
		return err
	}
	state := api.LayerChunksBusy
	switch got {
	case meta.ChunksYours:
		state = api.LayerChunksBuild
	case meta.ChunksStored:
		state = api.LayerChunksStored
	}
	s.writeJSON(w, http.StatusOK, api.LayerChunkClaim{State: state})
	return nil
}

func (s *Server) putLayerChunks(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	var req api.PutLayerChunksRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, name := range req.Chunks {
		if !layerKey(name) || seen[name] {
			return store.ErrInvalid
		}
		seen[name] = true
	}
	if req.Tree != "" && !lowerHex(req.Tree, 40, 40) {
		return store.ErrInvalid
	}
	if !layerKey(key) || len(seen) == 0 || len(seen) > maxLayerChunks {
		return store.ErrInvalid
	}
	cs, err := s.fenced(c).PutLayerChunkList(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, key, req.Tree, req.Chunks)
	if errors.Is(err, meta.ErrChunkGone) {
		return errChunksMissing
	}
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.LayerChunks{Chunks: chunkViews(cs)})
	return nil
}

func (s *Server) getLayerChunks(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	if !layerKey(key) {
		return store.ErrInvalid
	}
	cs, err := s.index.LayerChunkList(r.Context(), c.claims.Repo, key)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.LayerChunks{Chunks: chunkViews(cs)})
	return nil
}

// chunkPlace waits for a place to store a chunk as long as a request waits for memory: another holder can be a slow sender.
func (s *Server) chunkPlace(ctx context.Context, repo string) (leave func(), err error) {
	wait, cancel := clock.WithTimeout(ctx, s.clock, s.limits.MemoryWait, "chunk place")
	defer cancel()
	if leave, err = s.chunkPuts.enter(wait, repo); err != nil && ctx.Err() == nil {
		return nil, errMemoryBusy
	}
	return leave, err
}

// putLayerChunk stores one chunk from the raw body. Every content is decoded and checked while it streams to the bucket.
func (s *Server) putLayerChunk(w http.ResponseWriter, r *http.Request, c call) error {
	name, size := r.PathValue("name"), r.ContentLength
	switch {
	case !layerKey(name):
		return store.ErrInvalid
	case size < 0:
		return errBody
	case size > layerchunk.MaxStored:
		return store.ErrTooLarge
	}
	if err := bodyDeadline(w, r, 0); err != nil {
		return err
	}
	// net/http reads the rest of a short body before it sends an answer, so an answer without a read needs an end for it.
	refuse := func(err error) error {
		_ = bodyDeadline(w, r, s.limits.BodyTimeout)
		return err
	}
	leave, err := s.chunkPlace(r.Context(), c.claims.Repo)
	if err != nil {
		return refuse(err)
	}
	leave = sync.OnceFunc(leave)
	defer leave()
	body := bodyReader{http.MaxBytesReader(w, r.Body, size)}
	wait := uploadTimeout + time.Duration(size/largePutRate)*time.Second
	stored, err := s.fenced(c).RenewLayerChunk(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, name)
	switch {
	case err == nil:
		leave()
		// The connection stays good for the next request only when the body is read.
		if err := bodyDeadline(w, r, wait); err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, body); err != nil {
			return err
		}
		s.writeJSON(w, http.StatusOK, chunkView(stored))
		return nil
	case !errors.Is(err, meta.ErrNotFound):
		return refuse(err)
	}
	hold, err := s.holdIn(r, laneBulk, reservePutChunk)
	if err != nil {
		return refuse(err)
	}
	defer hold.drop()
	if err := bodyDeadline(w, r, wait); err != nil {
		return err
	}
	stop := func() { _ = http.NewResponseController(w).SetReadDeadline(time.Now()) }
	stored, err = s.objects.PutLayerChunk(r.Context(), c.repo, name, store.ChunkBody{Reader: body, Size: size, Stop: stop}, func(ctx context.Context, made meta.LayerChunk) (meta.LayerChunk, error) {
		return s.fenced(c).PutLayerChunk(ctx, c.claims.WS, c.claims.Epoch, c.claims.Repo, made)
	})
	if errors.Is(err, meta.ErrChunkGone) {
		return errChunksMissing
	}
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, chunkView(stored))
	return nil
}

// getLayerChunk streams the stored bytes of one chunk. A failure after the status aborts the connection.
func (s *Server) getLayerChunk(w http.ResponseWriter, r *http.Request, c call) error {
	name := r.PathValue("name")
	if !layerKey(name) {
		return store.ErrInvalid
	}
	row, err := s.index.LayerChunk(r.Context(), c.claims.Repo, name)
	if err != nil {
		return err
	}
	hold, err := s.holdIn(r, laneBulk, reserveGetBlob)
	if err != nil {
		return err
	}
	defer hold.drop()
	rc, err := s.objects.OpenLayerChunk(bucket.WithBulk(r.Context(), true), c.repo, row)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(row.Stored, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, rc); err != nil {
		panic(http.ErrAbortHandler)
	}
	return nil
}
