// Package gcs backs the bucket seam with Google Cloud Storage.
package gcs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"

	"go.majorcontext.com/motte/internal/bucket"
)

type gcsBucket struct {
	b    *storage.BucketHandle
	pool []*storage.BucketHandle
	next *atomic.Uint64
}

func New(client *storage.Client, name string) bucket.Store {
	g, _ := NewPool([]*storage.Client{client}, name)
	return g
}

// NewPool spreads reads over the clients in turn. Each client needs its own HTTP transport, so each holds its own
// HTTP/2 connections; writes and metadata calls use the first client. It refuses an empty list and a nil client.
func NewPool(clients []*storage.Client, name string) (bucket.Store, error) {
	if len(clients) == 0 {
		return nil, errors.New("gcs: a pool needs at least one client")
	}
	g := &gcsBucket{next: new(atomic.Uint64)}
	for _, c := range clients {
		if c == nil {
			return nil, errors.New("gcs: a pool client is nil")
		}
		g.pool = append(g.pool, c.Bucket(name))
	}
	g.b = g.pool[0]
	return g, nil
}

func (g *gcsBucket) reader() *storage.BucketHandle {
	return g.pool[g.next.Add(1)%uint64(len(g.pool))]
}

func (g *gcsBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	return g.create(ctx, key, bytes.NewReader(data), chunkFor(len(data)))
}

// chunkFor returns the chunk of the writer for an object of n bytes. The writer allocates the whole chunk, 16 MiB by
// default, also for an object of a few bytes. A chunk that is larger than the object sends it in one request.
func chunkFor(n int) int {
	return min((n/googleapi.MinUploadChunkSize+1)*googleapi.MinUploadChunkSize, googleapi.DefaultUploadChunkSize)
}

// CreateFrom sends the body in chunks of the writer, and the precondition makes the last chunk fail when key is
// present. A failed read cancels the upload, so a part of the object never becomes visible.
func (g *gcsBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	return g.create(ctx, key, r, googleapi.DefaultUploadChunkSize)
}

func (g *gcsBucket) create(ctx context.Context, key string, r io.Reader, chunk int) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := g.b.Object(key).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ChunkSize = chunk
	_, err := io.Copy(w, r)
	if err != nil {
		cancel()
		_ = w.Close()
	} else {
		err = w.Close()
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) && gerr.Code == http.StatusPreconditionFailed {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("bucket: write: %w", err)
	}
	return true, nil
}

func (g *gcsBucket) Version(ctx context.Context, key string) (string, error) {
	a, err := g.b.Object(key).Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return "", bucket.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("bucket: version: %w", err)
	}
	return strconv.FormatInt(a.Generation, 10), nil
}

func (g *gcsBucket) Caps() bucket.Caps { return bucket.Caps{ConditionalDelete: true} }

// Delete sends the generation as ifGenerationMatch, and reads the object again on a 412 to tell a changed object from
// a missing one.
func (g *gcsBucket) Delete(ctx context.Context, key, version string) error {
	gen, err := strconv.ParseInt(version, 10, 64)
	if err != nil || gen <= 0 {
		return fmt.Errorf("bucket: delete: invalid version %q", version)
	}
	err = g.b.Object(key).If(storage.Conditions{GenerationMatch: gen}).Delete(ctx)
	var gerr *googleapi.Error
	switch {
	case err == nil, errors.Is(err, storage.ErrObjectNotExist):
		return nil
	case errors.As(err, &gerr) && gerr.Code == http.StatusPreconditionFailed:
		if _, verr := g.Version(ctx, key); errors.Is(verr, bucket.ErrNotFound) {
			return nil
		}
		return bucket.ErrChanged
	}
	return fmt.Errorf("bucket: delete: %w", err)
}

func (g *gcsBucket) Get(ctx context.Context, key string) ([]byte, error) {
	return g.read(ctx, key, 0, -1)
}

func (g *gcsBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return g.read(ctx, key, off, n)
}

func (g *gcsBucket) read(ctx context.Context, key string, off, n int64) ([]byte, error) {
	r, err := g.reader().Object(key).NewRangeReader(ctx, off, n)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, bucket.ErrNotFound
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) && gerr.Code == http.StatusRequestedRangeNotSatisfiable {
		return nil, nil
	}
	if err != nil {
		return nil, readError(err)
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, readError(err)
	}
	return data, nil
}

func readError(err error) error {
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		err = bucket.WithStatus(err, gerr.Code)
	}
	return fmt.Errorf("bucket: read: %w", err)
}

// List asks for the objects from after on, which includes after, so it drops that key.
func (g *gcsBucket) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}
	q := &storage.Query{Prefix: prefix}
	if after > prefix {
		q.StartOffset = after
	}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return nil, fmt.Errorf("bucket: list: %w", err)
	}
	it := g.reader().Objects(ctx, q)
	var keys []string
	for len(keys) < limit {
		a, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("bucket: list: %w", err)
		}
		if a.Name > after {
			keys = append(keys, a.Name)
		}
	}
	return keys, nil
}
