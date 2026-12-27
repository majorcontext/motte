package layoutplan

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/internal/bucket"
)

var (
	ErrReads = errors.New("the limit of bucket reads is reached")
	ErrBytes = errors.New("the limit of bucket bytes is reached")
	errWrite = errors.New("the plan reads objects by key only")
)

const (
	// atOnce bounds the bucket reads that a plan has at work, so it stays far below the reads that a server makes.
	atOnce = 16
	// chunk is the part of an object of unknown size that one read asks for, so the limit of bytes holds before a read.
	chunk = 8 << 20
	// maxObject bounds an object that the plan holds whole.
	maxObject = 512 << 20
)

// guard is a bucket that only reads objects by key, within a limit of reads and bytes.
type guard struct {
	st          bucket.Store
	slots       *semaphore.Weighted
	maxReads    int64
	maxBytes    int64
	reads, held atomic.Int64
	failed      atomic.Pointer[error]
}

func newGuard(st bucket.Store, maxReads, maxBytes int64) *guard {
	return &guard{st: st, slots: semaphore.NewWeighted(atOnce), maxReads: maxReads, maxBytes: maxBytes}
}

func (*guard) Create(context.Context, string, []byte) (bool, error)        { return false, errWrite }
func (*guard) CreateFrom(context.Context, string, io.Reader) (bool, error) { return false, errWrite }
func (*guard) Delete(context.Context, string, string) error                { return errWrite }
func (*guard) Version(context.Context, string) (string, error)             { return "", errWrite }
func (*guard) List(context.Context, string, string, int) ([]string, error) { return nil, errWrite }

func (g *guard) Get(ctx context.Context, key string) ([]byte, error) {
	return g.GetRange(ctx, key, 0, -1)
}

func (g *guard) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if n >= 0 {
		return g.read(ctx, key, off, n)
	}
	var all []byte
	for {
		d, err := g.read(ctx, key, off+int64(len(all)), chunk)
		if err != nil {
			return nil, err
		}
		if all = append(all, d...); len(d) < chunk {
			return all, nil
		}
		if len(all) >= maxObject {
			return nil, ErrTooLarge
		}
	}
}

func (g *guard) read(ctx context.Context, key string, off, n int64) (d []byte, err error) {
	if err := g.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer g.slots.Release(1)
	defer func() {
		if err != nil && !errors.Is(err, bucket.ErrNotFound) && ctx.Err() == nil {
			g.failed.CompareAndSwap(nil, &err)
		}
	}()
	if g.held.Add(n) > g.maxBytes {
		g.held.Add(-n)
		return nil, ErrBytes
	}
	if g.reads.Add(1) > g.maxReads {
		return nil, ErrReads
	}
	d, err = g.st.GetRange(ctx, key, off, n)
	g.held.Add(int64(len(d)) - n)
	return d, err
}

// failure is the first read that failed. A read-ahead drops the error of a read, so a caller asks after it.
func (g *guard) failure() error {
	if err := g.failed.Load(); err != nil {
		return *err
	}
	return nil
}

// overlay is the bucket of the plan with files of its own on top.
type overlay struct {
	*guard
	files map[string][]byte
}

func (o overlay) Get(ctx context.Context, key string) ([]byte, error) {
	return o.GetRange(ctx, key, 0, -1)
}

func (o overlay) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	d, ok := o.files[key]
	if !ok {
		return o.guard.GetRange(ctx, key, off, n)
	}
	d = d[min(off, int64(len(d))):]
	if n >= 0 {
		d = d[:min(n, int64(len(d)))]
	}
	return bytes.Clone(d), nil
}
