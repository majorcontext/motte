package store

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/internal/layerrow"
)

const (
	// chunkPlain is the plain size that a builder fills a chunk to.
	chunkPlain = 64 << 20
	// chunkEntry is the cost of a blob in the table of its chunk.
	chunkEntry = 24
	// A chunk of an older layer is used again when at least chunkReuseNum of chunkReuseDen parts of it are wanted.
	chunkReuseNum, chunkReuseDen = 3, 4
	// chunkSpread is how many times more chunks than needed a list may have before its smallest old ones are packed again.
	chunkSpread = 2
	// chunkFetchMost is the most bytes that one build asks the service for. They go into the node cache, which the node
	// shares.
	chunkFetchMost = 512 << 20
	// maxListChunks is the most chunks that the server takes for one layer.
	maxListChunks = 128
	// A claim lasts 5 minutes on the server. A build extends one that is older than chunkClaimFresh before its next step,
	// so that the rest covers the longest upload, chunkPutTime.
	chunkClaimFresh = time.Minute
	chunkPutTime    = 4 * time.Minute
)

// ChunkSink is a store that takes the chunks of a workspace layer.
type ChunkSink interface {
	ChunkSource
	Layer(ctx context.Context, key string) (layerrow.Row, error)
	LayersByBase(ctx context.Context, base string) ([]layerrow.Row, error)
	// ClaimLayerChunks asks for the right to build, or extends it, and returns a state of api.LayerChunkClaim.
	ClaimLayerChunks(ctx context.Context, key string) (string, error)
	// PutLayerChunk stores the first size bytes of r as the chunk name. It can read r more than once.
	PutLayerChunk(ctx context.Context, name string, size int64, r io.ReaderAt) error
	// PutLayerChunks stores the list when tree is the tree of the layer.
	PutLayerChunks(ctx context.Context, key, tree string, names []string) error
}

// quiet counts the mounts and the prefetches of the process, for work that gives way to them.
type quiet struct {
	// build is the slot of the one build of the process.
	build chan struct{}

	mu sync.Mutex
	n  int
	// idle closes when n returns to zero. All who wait share it, and it is nil while nobody has waited.
	idle chan struct{}
}

func newQuiet() *quiet { return &quiet{build: make(chan struct{}, 1)} }

var nodeQuiet = newQuiet()

// Busy says that a mount or a prefetch began, and its answer that it ended. No chunk is built in between.
func Busy() (done func()) { return nodeQuiet.busy() }

func (q *quiet) busy() func() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.n++
	return sync.OnceFunc(func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.n--; q.n == 0 && q.idle != nil {
			close(q.idle)
			q.idle = nil
		}
	})
}

func (q *quiet) wait(ctx context.Context) error {
	for {
		q.mu.Lock()
		if q.n == 0 {
			q.mu.Unlock()
			return ctx.Err()
		}
		if q.idle == nil {
			q.idle = make(chan struct{})
		}
		idle := q.idle
		q.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type buildKey struct{}

// BuildPin names the reference of a shared store through which one build sends all its calls: a claim is good only for
// the repository of the reference that got it. The store sets Ref at the first call. A build makes one call at a time.
type BuildPin struct{ Ref any }

// WithBuild gives the calls of one build of chunks their pin.
func WithBuild(ctx context.Context) context.Context {
	return context.WithValue(ctx, buildKey{}, &BuildPin{})
}

// PinOf returns the pin of the build that makes the call, or nil outside of a build.
func PinOf(ctx context.Context) *BuildPin {
	p, _ := ctx.Value(buildKey{}).(*BuildPin)
	return p
}

type ChunkBuild struct {
	// State is that of the claim: only api.LayerChunksBuild means that this process built, and it is empty when nothing asked.
	State string
	// Reused is the number of chunks of an older layer in the list, and Built the number of new ones.
	Reused, Built int
	Stored        int64
	// Fetched is the size of the blobs that the cache lacked and the build brought into it.
	Fetched int64
	// asked is the size of the blobs in the requests of the build, those of a repeated one too.
	asked int64
}

// BuildChunks makes the chunks of the layer key, whose tree is root, from the cache when the layer has none. It waits
// until no mount and no prefetch runs in the process before each step of the work. It ends early, with no error, when
// another process builds them or has built them.
func (c *Cache) BuildChunks(ctx context.Context, root gitpack.SHA, key string, maxEntries int) (ChunkBuild, error) {
	var out ChunkBuild
	sink, ok := c.Store.(ChunkSink)
	if !ok || key == "" || c.segs == nil {
		return out, nil
	}
	ctx, end, err := c.background(WithBuild(ctx))
	if err != nil {
		return out, err
	}
	defer end()
	select {
	case c.quiet.build <- struct{}{}:
		defer releaseSlot(c.quiet.build)
	case <-ctx.Done():
		return out, ctx.Err()
	}
	if err := c.quiet.wait(ctx); err != nil {
		return out, err
	}
	var blobs []layerchunk.Blob
	var plain, missing int64
	cut, gaps := c.walkBlobs(ctx, root, maxEntries, func(e Entry) {
		if e.Size <= layerchunk.MaxBlob {
			blobs = append(blobs, layerchunk.Blob{SHA: e.SHA, Size: e.Size})
			plain += e.Size + chunkEntry
			if !c.stillHeld(ctx, e) {
				missing += e.Size
			}
		}
	})
	if cut || gaps || plain < ChunkWorth {
		return out, nil
	}
	if missing > c.buildFetchMost {
		return out, ErrBuildTooLarge
	}
	var claimed time.Time
	turn := func() error {
		for {
			if err := c.quiet.wait(ctx); err != nil {
				return err
			}
			if !claimed.IsZero() && time.Since(claimed) < chunkClaimFresh {
				return nil
			}
			began := time.Now()
			state, err := sink.ClaimLayerChunks(ctx, key)
			if err != nil {
				return err
			}
			if out.State = state; state != api.LayerChunksBuild {
				return errNotOurs
			}
			if claimed = began; time.Since(claimed) >= chunkClaimFresh {
				return errSlowClaim
			}
		}
	}
	// A key of another tree must not take the claim, which would keep the right builder away for its time.
	if err := c.quiet.wait(ctx); err != nil {
		return out, err
	}
	row, err := ownLayer(ctx, sink, root, key)
	if err == nil {
		err = c.buildChunks(ctx, sink, root, row, blobs, turn, &out)
	}
	if errors.Is(err, errNotOurs) || out.State == "" && errors.Is(err, client.ErrNotFound) {
		err = nil
	}
	return out, err
}

// errSlowClaim ends a build whose claim is old when its answer comes: it would only extend the claim again and again, and
// keep other builders away.
var errSlowClaim = errors.New("store: the answer to a claim took too long")

// errNotOurs ends a build whose claim another process has, or whose layer has its chunks.
var errNotOurs = errors.New("store: another process builds the chunks")

// errOtherTree ends a build whose key names another tree: the reference of the build can belong to another repository than
// the mount that knew the key, and a row can go away and come back.
var errOtherTree = errors.New("store: the key of the layer names another tree")

// ErrBuildTooLarge refuses or ends a build that would ask the service for more than chunkFetchMost bytes.
var ErrBuildTooLarge = errors.New("store: the cache lacks too much of the layer for a build")

// ownLayer reads the row of the layer key, which must name the tree root.
func ownLayer(ctx context.Context, sink ChunkSink, root gitpack.SHA, key string) (layerrow.Row, error) {
	row, err := sink.Layer(ctx, key)
	if err == nil && row.Tree != root.String() {
		err = errOtherTree
	}
	return row, err
}

// buildChunks calls turn before each step. turn waits until the process is quiet, and fails when the claim is lost.
func (c *Cache) buildChunks(ctx context.Context, sink ChunkSink, root gitpack.SHA, row layerrow.Row, blobs []layerchunk.Blob, turn func() error, out *ChunkBuild) error {
	if err := turn(); err != nil {
		return err
	}
	old, err := olderChunks(ctx, sink, row, turn)
	if err != nil {
		return err
	}
	kept, packs := planChunks(blobs, old)
	if len(kept)+len(packs) > maxListChunks {
		return nil
	}
	names := make([]string, 0, len(kept)+len(packs))
	for _, ch := range kept {
		names = append(names, ch.name)
	}
	out.Reused = len(kept)
	for _, p := range packs {
		name, n, err := c.putChunk(ctx, sink, p, turn, out)
		if err != nil {
			return err
		}
		out.Built++
		out.Stored += n
		// Two chunks can have one name only when they hold the same blobs, and a plan places each blob once.
		names = append(names, name)
	}
	// The list follows the answer at once, with no turn between them, so that the row has the least time to change.
	if err := turn(); err != nil {
		return err
	}
	if _, err := ownLayer(ctx, sink, root, row.Key); err != nil {
		return err
	}
	return sink.PutLayerChunks(ctx, row.Key, root.String(), names)
}

type oldChunk struct {
	name  string
	plain int64
	blobs []layerchunk.Blob
}

// olderChunks reads the tables of the chunks of the layer with the same base key as row that was used last and has chunks. It
// leaves out a chunk that it cannot read, or one lost chunk would keep every later layer from getting its own.
func olderChunks(ctx context.Context, sink ChunkSink, row layerrow.Row, turn func() error) ([]oldChunk, error) {
	if row.Base == "" {
		return nil, nil
	}
	if err := turn(); err != nil {
		return nil, err
	}
	rows, err := sink.LayersByBase(ctx, row.Base)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if r.Key == row.Key {
			continue
		}
		if err := turn(); err != nil {
			return nil, err
		}
		list, err := sink.LayerChunks(ctx, r.Key)
		if errors.Is(err, client.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var out []oldChunk
		for _, ch := range list {
			if err := turn(); err != nil {
				return nil, err
			}
			o := oldChunk{name: ch.Name, plain: ch.Plain}
			if o.blobs, err = chunkTable(ctx, sink, ch.Name); err == nil {
				out = append(out, o)
			} else if ctx.Err() != nil {
				return nil, err
			}
		}
		return out, nil
	}
	return nil, nil
}

func chunkTable(ctx context.Context, src ChunkSource, name string) ([]layerchunk.Blob, error) {
	body, err := src.OpenLayerChunk(ctx, name)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	r, err := layerchunk.Open(body)
	if err != nil {
		return nil, err
	}
	var out []layerchunk.Blob
	err = r.EachOf(name, func(all []layerchunk.Blob) error { out = all; return errEnough }, nil)
	if !errors.Is(err, errEnough) {
		return nil, err
	}
	return out, nil
}

// planChunks says which old chunks a layer of blobs uses again, and how the other blobs are packed. blobs has no
// duplicate, and the packs keep its order.
func planChunks(blobs []layerchunk.Blob, old []oldChunk) (kept []oldChunk, packs [][]layerchunk.Blob) {
	want := make(map[gitpack.SHA]struct{}, len(blobs))
	for _, b := range blobs {
		want[b.SHA] = struct{}{}
	}
	for _, o := range old {
		var used int64
		for _, b := range o.blobs {
			if _, ok := want[b.SHA]; ok {
				used += b.Size + chunkEntry
			}
		}
		if used*chunkReuseDen < o.plain*chunkReuseNum {
			continue
		}
		for _, b := range o.blobs {
			delete(want, b.SHA)
		}
		kept = append(kept, o)
	}
	most := chunkSpread * len(packBlobs(blobs, nil))
	slices.SortStableFunc(kept, func(a, b oldChunk) int { return int(b.plain - a.plain) })
	for {
		in := map[gitpack.SHA]struct{}{}
		for _, o := range kept {
			for _, b := range o.blobs {
				in[b.SHA] = struct{}{}
			}
		}
		if packs = packBlobs(blobs, in); len(kept) == 0 || len(kept)+len(packs) <= most {
			return kept, packs
		}
		kept = kept[:len(kept)-1]
	}
}

// packBlobs cuts the blobs that skip does not name into chunks, in their order.
func packBlobs(blobs []layerchunk.Blob, skip map[gitpack.SHA]struct{}) (out [][]layerchunk.Blob) {
	var cur []layerchunk.Blob
	var size int64
	for _, b := range blobs {
		if _, ok := skip[b.SHA]; ok {
			continue
		}
		if n := b.Size + chunkEntry; len(cur) == layerchunk.MaxBlobs || len(cur) > 0 && size+n > chunkPlain {
			out, cur, size = append(out, cur), nil, 0
		}
		cur, size = append(cur, b), size+b.Size+chunkEntry
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// putChunk writes the chunk of blobs to a file without a name, because the request needs its size first, and stores it.
func (c *Cache) putChunk(ctx context.Context, sink ChunkSink, blobs []layerchunk.Blob, turn func() error, out *ChunkBuild) (name string, size int64, err error) {
	if name, err = layerchunk.Name(blobs); err != nil {
		return "", 0, err
	}
	if err := c.fetchMissing(ctx, blobs, turn, out); err != nil {
		return "", 0, err
	}
	f, err := createTemp(c.writeRoot(ctx))
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	if err := os.Remove(f.Name()); err != nil {
		return "", 0, err
	}
	buf := make([]byte, layerchunk.MaxBlob)
	err = layerchunk.Write(f, blobs, func(i int) ([]byte, error) {
		if err := turn(); err != nil {
			return nil, err
		}
		b, ok := c.OpenHeld(blobs[i].SHA)
		if !ok {
			return nil, errNotHeld
		}
		defer b.Close()
		if b.N != blobs[i].Size {
			return nil, layerchunk.ErrChanged
		}
		_, err := b.F.ReadAt(buf[:b.N], b.Off)
		if b.N == 0 || errors.Is(err, io.EOF) {
			err = nil
		}
		return buf[:b.N], err
	})
	if err != nil {
		return "", 0, err
	}
	if size, err = f.Seek(0, io.SeekEnd); err != nil {
		return "", 0, err
	}
	if err := turn(); err != nil {
		return "", 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, chunkPutTime)
	defer cancel()
	return name, size, sink.PutLayerChunk(ctx, name, size, f)
}

var errNotHeld = errors.New("store: the cache does not hold a blob of the chunk")

// stillHeld looks at the node cache itself: Cache.have also names the blobs that an eviction removed.
func (c *Cache) stillHeld(ctx context.Context, e Entry) bool {
	return e.Size <= SegmentBlobMax && c.segs.hasBlob(ctx, e.SHA) || c.held(ctx, e)
}

// readable opens the blob, because the index of a cache that follows another process can name an evicted segment.
func (c *Cache) readable(b layerchunk.Blob) bool {
	f, ok := c.OpenHeld(b.SHA)
	if !ok {
		return false
	}
	defer f.Close()
	return f.N == b.Size
}

// fetchMissing reads the blobs that the cache lacks: a prefetch leaves out the larger ones, and the node can have
// evicted others.
func (c *Cache) fetchMissing(ctx context.Context, blobs []layerchunk.Blob, turn func() error, out *ChunkBuild) error {
	var batch []gitpack.SHA
	var sizes []int64
	var size int64
	flush := func() error {
		before := func(n int) error {
			if err := turn(); err != nil {
				return err
			}
			cost := size
			if n == 1 {
				cost = sizes[0]
			}
			if cost > c.buildFetchMost-out.asked {
				return ErrBuildTooLarge
			}
			out.asked += cost
			return nil
		}
		for len(batch) > 0 {
			n, err := c.fetchAsking(ctx, batch, nil, before)
			if err != nil {
				return err
			}
			if n == 0 {
				return errNotHeld
			}
			for _, got := range sizes[:n] {
				out.Fetched += got
				size -= got
			}
			batch, sizes = batch[n:], sizes[n:]
		}
		return nil
	}
	for _, b := range blobs {
		if err := turn(); err != nil {
			return err
		}
		if c.readable(b) {
			continue
		}
		if len(batch) == c.PrefetchN || len(batch) > 0 && size+b.Size > c.PrefetchB {
			if err := flush(); err != nil {
				return err
			}
		}
		batch, sizes, size = append(batch, b.SHA), append(sizes, b.Size), size+b.Size
	}
	return flush()
}
