package fs

import (
	"context"
	"errors"
	"os"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/buckettest"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	buckettest.Run(t, func(t *testing.T) bucket.Store {
		r, err := New(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return r.Bucket("test-bucket")
	}, buckettest.Caps{ConditionalDelete: true})
}

func TestUnsyncedConformance(t *testing.T) {
	t.Parallel()
	buckettest.Run(t, func(t *testing.T) bucket.Store {
		r, err := NewUnsynced(t, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return r.Bucket("test-bucket")
	}, buckettest.Caps{ConditionalDelete: true})
}

func TestFileLayoutIsAHeaderBlockThenTheData(t *testing.T) {
	t.Parallel()
	r, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := r.Bucket("test-bucket")
	if _, err := b.Create(context.Background(), "a/b", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	p, _ := b.(dirBucket).path("a/b")
	if raw, _ := os.ReadFile(p); len(raw) != headerSize+5 || string(raw[headerSize:]) != "hello" {
		t.Errorf("file layout: %d bytes", len(raw))
	}
}

func TestListStopsWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	r, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := r.Bucket("test-bucket")
	if _, err := b.Create(context.Background(), "a/b", []byte("x")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.List(ctx, "a/", "", 10); !errors.Is(err, context.Canceled) {
		t.Errorf("list with a canceled context = %v, want context.Canceled", err)
	}
}

func TestCanceledCreateDoesNotPublish(t *testing.T) {
	t.Parallel()
	r, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := r.Bucket("test-bucket")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ok, err := b.Create(ctx, "key", []byte("value")); ok || !errors.Is(err, context.Canceled) {
		t.Errorf("create = %v, %v", ok, err)
	}
	if _, err := b.Get(t.Context(), "key"); !errors.Is(err, bucket.ErrNotFound) {
		t.Errorf("get = %v", err)
	}
}
