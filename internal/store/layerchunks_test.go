package store_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

func oneBlobChunk(t *testing.T) (name string, raw []byte) {
	t.Helper()
	data := []byte("one")
	blobs := []layerchunk.Blob{{SHA: gitpack.Hash(gitpack.Blob, data), Size: int64(len(data))}}
	var b bytes.Buffer
	if err := layerchunk.Write(&b, blobs, func(int) ([]byte, error) { return data, nil }); err != nil {
		t.Fatal(err)
	}
	name, err := layerchunk.Name(blobs)
	if err != nil {
		t.Fatal(err)
	}
	return name, b.Bytes()
}

type filledIndex struct{ staleIndex }

func (filledIndex) Manifest(context.Context, string) (meta.Manifest, error) {
	return meta.Manifest{Generation: 1}, nil
}

func TestAChunkOfARepositoryThatWentDuringItsUploadLeavesNoObject(t *testing.T) {
	t.Parallel()
	st := mem.New()
	svc := store.New(st, filledIndex{})
	name, raw := oneBlobChunk(t)
	ctx, cancel := context.WithCancel(t.Context())
	_, err := svc.PutLayerChunk(ctx, repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw))}, func(kctx context.Context, c meta.LayerChunk) (meta.LayerChunk, error) {
		cancel()
		if kctx.Err() != nil {
			t.Error("the store of the record ended with the request")
		}
		return c, meta.ErrRepoDeleted
	})
	if !errors.Is(err, meta.ErrRepoDeleted) {
		t.Errorf("put = %v, want ErrRepoDeleted", err)
	}
	if keys, _ := st.List(t.Context(), "", "", 10); len(keys) != 0 {
		t.Errorf("keys left: %v", keys)
	}
}

type brokenUpload struct{ bucket.Store }

func (brokenUpload) CreateFrom(context.Context, string, io.Reader) (bool, error) {
	return false, errors.New("bucket down")
}

// The caller gives back the memory of the decoder when PutLayerChunk returns.
func TestAChunkWhoseUploadFailsReturnsAfterItsLastRead(t *testing.T) {
	t.Parallel()
	svc := store.New(brokenUpload{mem.New()}, filledIndex{})
	name, _ := oneBlobChunk(t)
	body, sender := io.Pipe()
	stopped := false
	stop := func() { stopped = true; _ = sender.CloseWithError(errors.New("stopped")) }
	if _, err := svc.PutLayerChunk(t.Context(), repo, name, store.ChunkBody{Reader: body, Size: 100, Stop: stop}, nil); err == nil || !stopped {
		t.Errorf("put = %v, body stopped: %v", err, stopped)
	}
}

func TestMaintenanceRemovesAChunkThatNoLayerLists(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(1)
	ctx := t.Context()
	w.clock.Set(time.Now())
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	name, raw := oneBlobChunk(t)
	c, err := w.svc.PutLayerChunk(ctx, repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw))}, func(ctx context.Context, c meta.LayerChunk) (meta.LayerChunk, error) {
		return w.meta.PutLayerChunk(ctx, "ws1", 1, repo.String(), c)
	})
	if err != nil {
		t.Fatal(err)
	}
	open := func() error {
		rc, err := w.svc.OpenLayerChunk(bucket.WithBulk(ctx, true), repo, c)
		if err == nil {
			_, err = io.Copy(io.Discard, rc)
			_ = rc.Close()
		}
		return err
	}
	if err := open(); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		after time.Duration
		kept  bool
	}{{23 * time.Hour, true}, {2 * time.Hour, true}, {grace + time.Minute, false}} {
		w.clock.Advance(step.after)
		if err := w.svc.Maintain(ctx, repo); err != nil {
			t.Fatal(err)
		}
		keys, err := w.mem.List(ctx, "", "", 100)
		if err != nil {
			t.Fatal(err)
		}
		if kept := slices.ContainsFunc(keys, func(k string) bool { return strings.HasSuffix(k, "/"+c.Object) }); kept != step.kept {
			t.Errorf("%v later the object is there: %v, want %v", step.after, kept, step.kept)
		}
	}
	if _, err := w.meta.LayerChunk(ctx, repo.String(), name); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("the record = %v, want ErrNotFound", err)
	}
	if err := open(); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("a read of the removed chunk = %v, want ErrNotFound", err)
	}
}

// A bucket can finish the write after the caller stops it.
type stalledUpload struct {
	bucket.Store
	started chan struct{}
	publish chan struct{}
	key     string
	fail    bool
	deleted bool
}

func (b *stalledUpload) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	raw, err := io.ReadAll(r)
	b.key = key
	close(b.started)
	<-ctx.Done()
	<-b.publish
	if err != nil {
		return false, err
	}
	return b.Store.Create(context.WithoutCancel(ctx), key, raw)
}

func (b *stalledUpload) Delete(ctx context.Context, key, version string) error {
	_, bounded := ctx.Deadline()
	if key != b.key || !bounded || ctx.Err() != nil {
		return errors.New("wrong key or context")
	}
	b.deleted = true
	if b.fail {
		return errors.New("delete failed")
	}
	return b.Store.Delete(ctx, key, version)
}

type beforeForget struct {
	store.PackIndex
	publish func()
}

func (x beforeForget) ForgetRetired(ctx context.Context, repo string, keys []string) error {
	if slices.ContainsFunc(keys, func(key string) bool { return strings.HasSuffix(key, ".chunk") }) {
		x.publish()
	}
	return x.PackIndex.ForgetRetired(ctx, repo, keys)
}

func TestAChunkIsNotStoredWhenItsRetiredRecordCanBeGone(t *testing.T) {
	t.Parallel()
	for label, fail := range map[string]bool{"delete": false, "collect": true, "during collection": true} {
		t.Run(label, func(t *testing.T) {
			w := newWorld(t)
			w.push(1)
			ctx := t.Context()
			if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
				t.Fatal(err)
			}
			b, clk := &stalledUpload{Store: w.mem, started: make(chan struct{}), publish: make(chan struct{}), fail: fail}, w.clock
			svc := store.New(b, w.meta, store.WithClock(clk), store.WithGrace(grace))
			name, raw := oneBlobChunk(t)
			done := make(chan error, 1)
			go func() {
				_, err := svc.PutLayerChunk(t.Context(), repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw)), Stop: func() {}}, func(context.Context, meta.LayerChunk) (meta.LayerChunk, error) {
					t.Error("a chunk was stored after its time")
					return meta.LayerChunk{}, nil
				})
				done <- err
			}()
			<-b.started
			clk.Advance(10 * time.Minute).MustWait(t.Context())
			clk.Advance(grace)
			var result error
			publish := func() { close(b.publish); result = <-done }
			collector := w.svc
			if label == "during collection" {
				collector = store.New(w.mem, beforeForget{w.meta, publish}, store.WithClock(clk), store.WithGrace(grace))
			}
			err := collector.Maintain(ctx, repo)
			kept, putErr := w.svc.PutLayerChunk(ctx, repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw))}, func(ctx context.Context, c meta.LayerChunk) (meta.LayerChunk, error) {
				return w.meta.PutLayerChunk(ctx, "ws1", 1, repo.String(), c)
			})
			if label != "during collection" {
				publish()
			}
			if err != nil {
				t.Error(err)
			}
			if err := result; !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("put = %v, want the end of its time", err)
			}
			if !b.deleted {
				t.Error("no bounded delete of the late object")
			}
			if putErr != nil || strings.HasSuffix(b.key, "/"+kept.Object) {
				t.Fatalf("second upload = %+v, %v, late key %s", kept, putErr, b.key)
			}
			clk.Advance(7 * 24 * time.Hour)
			if err := w.svc.Maintain(t.Context(), repo); err != nil {
				t.Fatal(err)
			}
			if _, err := w.mem.Get(ctx, b.key); !errors.Is(err, bucket.ErrNotFound) {
				t.Errorf("late object after collection: %v", err)
			}
			row, err := w.meta.LayerChunk(ctx, repo.String(), name)
			if err != nil || row.Object != kept.Object {
				t.Fatalf("stored row = %+v, %v", row, err)
			}
			rc, err := w.svc.OpenLayerChunk(ctx, repo, row)
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Close()
			if got, err := io.ReadAll(rc); err != nil || !bytes.Equal(got, raw) {
				t.Errorf("stored object = %x, %v", got, err)
			}
		})
	}
}

type slowRecord struct {
	filledIndex
	stall func()
}

func (x slowRecord) RetireFiles(context.Context, string, []string, time.Time) error {
	x.stall()
	return nil
}

func TestAChunkIsNotUploadedWhenItsRetiredRecordIsOldAlready(t *testing.T) {
	t.Parallel()
	st, clk := mem.New(), quartz.NewMock(t)
	svc := store.New(st, slowRecord{stall: func() { clk.Advance(10 * time.Minute).MustWait(t.Context()) }}, store.WithClock(clk), store.WithGrace(grace))
	name, raw := oneBlobChunk(t)
	_, err := svc.PutLayerChunk(t.Context(), repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw)), Stop: func() {}}, nil)
	if keys, _ := st.List(t.Context(), "", "", 10); !errors.Is(err, context.DeadlineExceeded) || len(keys) != 0 {
		t.Errorf("put = %v with the keys %v, want the end of its time and no object", err, keys)
	}
}

// Many nodes read the same chunks when a burst of them starts, so the bytes from the bucket must not grow with the nodes.
func TestReadersOfOneChunkShareItsBucketReads(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(1)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	name, raw := oneBlobChunk(t)
	c, err := w.svc.PutLayerChunk(t.Context(), repo, name, store.ChunkBody{Reader: bytes.NewReader(raw), Size: int64(len(raw))}, func(ctx context.Context, c meta.LayerChunk) (meta.LayerChunk, error) {
		return w.meta.PutLayerChunk(ctx, "ws1", 1, repo.String(), c)
	})
	if err != nil {
		t.Fatal(err)
	}
	before := w.svc.CacheStats().RangeReads
	for range 3 {
		rc, err := w.svc.OpenLayerChunk(bucket.WithBulk(t.Context(), true), repo, c)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(rc); err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("read %d bytes, %v", len(got), err)
		}
		_ = rc.Close()
	}
	if n := w.svc.CacheStats().RangeReads - before; n != 1 {
		t.Errorf("3 reads of a chunk of one range made %d bucket reads, want 1", n)
	}
}
