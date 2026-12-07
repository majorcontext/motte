package baseline

import (
	"context"
	"io"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
)

const (
	latencyP50     = 20 * time.Millisecond
	latencyP95     = 45 * time.Millisecond
	latencyP99     = 80 * time.Millisecond
	latencyCap     = 400 * time.Millisecond
	latencyBytesPS = 100e6
	latencyMaxGets = 64
)

var (
	zP95 = math.Sqrt2 * math.Erfinv(2*0.95-1)
	zP99 = math.Sqrt2 * math.Erfinv(2*0.99-1)
)

func firstByte(u float64) time.Duration {
	z := math.Sqrt2 * math.Erfinv(2*u-1)
	l50, l95, l99 := math.Log(float64(latencyP50)), math.Log(float64(latencyP95)), math.Log(float64(latencyP99))
	var l float64
	switch {
	case z <= zP95:
		l = l50 + z*(l95-l50)/zP95
	case z <= zP99:
		l = l95 + (z-zP95)*(l99-l95)/(zP99-zP95)
	default:
		l = l99 + (z-zP99)*(l99-l95)/(zP99-zP95)
	}
	return min(time.Duration(math.Exp(l)), latencyCap)
}

type sleeper func(ctx context.Context, d time.Duration) error

func timerSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type latencyBucket struct {
	bucket.Store
	mu    sync.Mutex
	rng   *rand.Rand
	slots chan struct{}
	sleep sleeper
}

func newLatencyBucket(inner bucket.Store, seed uint64, sleep sleeper) *latencyBucket {
	return &latencyBucket{Store: inner, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), slots: make(chan struct{}, latencyMaxGets), sleep: sleep}
}

func (b *latencyBucket) Unwrap() bucket.Store { return b.Store }

func (b *latencyBucket) draw() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return firstByte(b.rng.Float64())
}

func (b *latencyBucket) read(ctx context.Context, fn func() ([]byte, error)) ([]byte, error) {
	select {
	case b.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-b.slots }()
	first := b.draw()
	data, err := fn()
	if err != nil {
		return nil, err
	}
	transfer := time.Duration(float64(len(data)) / latencyBytesPS * float64(time.Second))
	if err := b.sleep(ctx, first+transfer); err != nil {
		return nil, err
	}
	return data, nil
}

func (b *latencyBucket) Get(ctx context.Context, key string) ([]byte, error) {
	return b.read(ctx, func() ([]byte, error) { return b.Store.Get(ctx, key) })
}

func (b *latencyBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.read(ctx, func() ([]byte, error) { return b.Store.GetRange(ctx, key, off, n) })
}

type bucketCounts struct {
	Gets, GetBytes, Puts, PutBytes, Lists, Deletes, Versions int64
}

func (a bucketCounts) sub(b bucketCounts) bucketCounts {
	return bucketCounts{a.Gets - b.Gets, a.GetBytes - b.GetBytes, a.Puts - b.Puts, a.PutBytes - b.PutBytes, a.Lists - b.Lists, a.Deletes - b.Deletes, a.Versions - b.Versions}
}

type countingBucket struct {
	bucket.Store
	gets, getBytes, puts, putBytes, lists, deletes, versions atomic.Int64
}

func (b *countingBucket) Unwrap() bucket.Store { return b.Store }

func (b *countingBucket) snapshot() bucketCounts {
	return bucketCounts{b.gets.Load(), b.getBytes.Load(), b.puts.Load(), b.putBytes.Load(), b.lists.Load(), b.deletes.Load(), b.versions.Load()}
}

func (b *countingBucket) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := b.Store.Get(ctx, key)
	b.gets.Add(1)
	b.getBytes.Add(int64(len(data)))
	return data, err
}

func (b *countingBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	data, err := b.Store.GetRange(ctx, key, off, n)
	b.gets.Add(1)
	b.getBytes.Add(int64(len(data)))
	return data, err
}

func (b *countingBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	b.puts.Add(1)
	b.putBytes.Add(int64(len(data)))
	return b.Store.Create(ctx, key, data)
}

type countingReader struct {
	io.Reader
	n *atomic.Int64
}

func (r countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n.Add(int64(n))
	return n, err
}

func (b *countingBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	b.puts.Add(1)
	return b.Store.CreateFrom(ctx, key, countingReader{r, &b.putBytes})
}

func (b *countingBucket) Version(ctx context.Context, key string) (string, error) {
	b.versions.Add(1)
	return b.Store.Version(ctx, key)
}

func (b *countingBucket) Delete(ctx context.Context, key, version string) error {
	b.deletes.Add(1)
	return b.Store.Delete(ctx, key, version)
}

func (b *countingBucket) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	b.lists.Add(1)
	return b.Store.List(ctx, prefix, after, limit)
}
