package store

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
)

const (
	// ChunkWorth is the least plain size, tables included, for which chunks are read or built. Batches read less than it in
	// few requests.
	ChunkWorth = 8 << 20
	// chunkStreams is the number of chunks that one prefetch reads at a time.
	chunkStreams = 2
	// A chunk is decoded when the cache lacks at least one part in chunkMissing of its bytes.
	chunkMissing = 4
)

// ChunkSource is a store that serves the chunks of a workspace layer.
type ChunkSource interface {
	// LayerChunks returns the chunks of the layer key, or client.ErrNotFound when it has no list.
	LayerChunks(ctx context.Context, key string) ([]api.LayerChunk, error)
	OpenLayerChunk(ctx context.Context, name string) (io.ReadCloser, error)
}

type ChunkPrefetch struct {
	// Listed is the number of chunks of the layer, and Read those that were decoded; the cache held enough of the others.
	Listed, Read int
	Blobs        int
	// Small is the number of Blobs that PrefetchBlobs counts as held after it.
	Small  int
	Bytes  int64
	Rested time.Duration
}

// errEnough ends the read of a chunk after its table.
var errEnough = errors.New("store: the table of the chunk is enough")

// chunkFlights holds the chunks that this process reads, so that two layers which share a chunk read it one after the
// other, and the second finds the contents held.
var chunkFlights = struct {
	sync.Mutex
	m map[chunkFlight]chan struct{}
}{m: map[chunkFlight]chan struct{}{}}

type chunkFlight struct {
	segs *segStore
	name string
}

// PrefetchChunks stores the contents of at most layerchunk.MaxBlob bytes that the tree root names and the cache lacks,
// from the chunks of the layer key, at most maxBytes of them. It stores nothing that the tree does not name. A layer with
// no list and a store with no chunks are no failure: PrefetchBlobs reads what is missing after it in any case.
func (c *Cache) PrefetchChunks(ctx context.Context, root gitpack.SHA, key string, maxEntries int, maxBytes int64) (ChunkPrefetch, error) {
	var out ChunkPrefetch
	src, ok := c.Store.(ChunkSource)
	if !ok || key == "" || c.segs == nil {
		return out, nil
	}
	ctx, end, err := c.background(ctx)
	if err != nil {
		return out, err
	}
	defer end()
	if err := acquireSlot(ctx, c.blobSlots.lists); err != nil {
		return out, err
	}
	defer releaseSlot(c.blobSlots.lists)
	share := &slotShare{slots: c.blobSlots.runs}
	if err := share.enter(ctx); err != nil {
		return out, err
	}
	want := map[gitpack.SHA]struct{}{}
	var missing, plain int64
	c.walkBlobs(ctx, root, maxEntries, func(e Entry) {
		if e.Size <= layerchunk.MaxBlob && missing+e.Size <= maxBytes && !c.candidateHeld(ctx, e) {
			want[e.SHA] = struct{}{}
			missing += e.Size
			plain += e.Size + chunkEntry
		}
	})
	if plain < ChunkWorth {
		share.leave()
		return out, nil
	}
	todo, err := src.LayerChunks(ctx, key)
	if err != nil {
		share.leave()
		if errors.Is(err, client.ErrNotFound) {
			err = nil
		}
		return out, err
	}
	out.Listed = len(todo)
	var mu sync.Mutex
	var firstErr error
	taken := make(chan struct{})
	allTaken := sync.OnceFunc(func() { close(taken) })
	// next takes a chunk that nothing reads, or else waits for the first one.
	next := func() (string, func(), bool) {
		for {
			mu.Lock()
			if len(todo) == 0 || firstErr != nil {
				allTaken()
				mu.Unlock()
				return "", nil, false
			}
			var wait chan struct{}
			chunkFlights.Lock()
			for i, ch := range todo {
				f := chunkFlight{c.segs, ch.Name}
				if w, busy := chunkFlights.m[f]; busy {
					if wait == nil {
						wait = w
					}
					continue
				}
				done := make(chan struct{})
				chunkFlights.m[f] = done
				chunkFlights.Unlock()
				todo = append(todo[:i:i], todo[i+1:]...)
				mu.Unlock()
				return ch.Name, func() {
					chunkFlights.Lock()
					delete(chunkFlights.m, f)
					chunkFlights.Unlock()
					close(done)
				}, true
			}
			chunkFlights.Unlock()
			mu.Unlock()
			select {
			case <-wait:
			case <-ctx.Done():
				return "", nil, false
			}
		}
	}
	out.Rested = share.run(ctx, chunkStreams, taken, func() (silence time.Duration, more bool) {
		name, release, ok := next()
		if !ok {
			return 0, false
		}
		defer release()
		got, err := c.readChunk(ctx, src, name, want, &silence)
		mu.Lock()
		defer mu.Unlock()
		if err != nil && !errors.Is(err, errEnough) {
			if firstErr == nil {
				firstErr = err
			}
		} else if err == nil {
			out.Read++
		}
		out.Blobs += got.Blobs
		out.Small += got.Small
		out.Bytes += got.Bytes
		return silence, err == nil || errors.Is(err, errEnough)
	})
	if firstErr == nil {
		firstErr = ctx.Err()
	}
	return out, firstErr
}

// silentReader notes the longest wait of one read.
type silentReader struct {
	r   io.Reader
	max *time.Duration
}

func (s silentReader) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := s.r.Read(p)
	*s.max = max(*s.max, time.Since(start))
	return n, err
}

// readChunk stores the contents of the chunk that want names and the cache lacks. The chunk reader checks each against
// its name, so what it stored before a failure stays.
func (c *Cache) readChunk(ctx context.Context, src ChunkSource, name string, want map[gitpack.SHA]struct{}, silence *time.Duration) (got ChunkPrefetch, err error) {
	start := time.Now()
	body, err := src.OpenLayerChunk(ctx, name)
	*silence = time.Since(start)
	if err != nil {
		return got, err
	}
	defer body.Close()
	r, err := layerchunk.Open(silentReader{body, silence})
	if err != nil {
		return got, err
	}
	lacks := func(b layerchunk.Blob) bool {
		_, ok := want[b.SHA]
		return ok && !c.segs.hasBlob(ctx, b.SHA)
	}
	var pending []segBlob
	var size int64
	var small int
	flush := func() error {
		wrote, err := c.segs.putBlobs(ctx, pending)
		tier2Written.Add(wrote)
		if err == nil {
			got.Blobs, got.Small, got.Bytes = got.Blobs+len(pending), got.Small+small, got.Bytes+size
		}
		pending, size, small = nil, 0, 0
		return err
	}
	err = r.EachOf(name, func(all []layerchunk.Blob) error {
		var missing int64
		for _, b := range all {
			if lacks(b) {
				missing += b.Size + chunkEntry
			}
		}
		if missing == 0 || missing*chunkMissing < r.Plain {
			return errEnough
		}
		return nil
	}, func(b layerchunk.Blob, d []byte) error {
		if !lacks(b) {
			return nil
		}
		pending, size = append(pending, segBlob{b.SHA, append([]byte(nil), d...)}), size+b.Size
		if b.Size <= PrefetchBlobMax {
			small++
		}
		if size >= streamGroupBytes {
			return flush()
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		return got, err
	}
	err = errors.Join(err, flush())
	return got, err
}
