package sqlite_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
)

const benchRepo = "gh:acme/widgets"

func sha(i int) string { return fmt.Sprintf("%040x", i+1) }

func eachStore(b *testing.B, fn func(b *testing.B, s *sqlite.Store)) {
	for _, c := range []struct{ name, path string }{{"memory", sqlite.Memory}, {"file", ""}} {
		b.Run(c.name, func(b *testing.B) {
			path := c.path
			if path == "" {
				path = filepath.Join(b.TempDir(), "meta.db")
			}
			s, err := sqlite.Open(context.Background(), path)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = s.Close() })
			fn(b, s)
		})
	}
}

func BenchmarkClaim(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if _, err := s.Claim(ctx, "ws1", uint64(i+1), "o1", benchRepo); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRefRead(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		if _, err := s.MergeRef(ctx, benchRepo, "main", 0, sha(0)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := s.Ref(ctx, benchRepo, "main"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRefSwapAndEventAppend(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		r, err := s.MergeRef(ctx, benchRepo, "main", 0, sha(0))
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if r, err = s.MergeRef(ctx, benchRepo, "main", r.Generation, sha(i+1)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkEventsRead(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		r, err := s.MergeRef(ctx, benchRepo, "main", 0, sha(0))
		if err != nil {
			b.Fatal(err)
		}
		for i := range 64 {
			if r, err = s.MergeRef(ctx, benchRepo, "main", r.Generation, sha(i+1)); err != nil {
				b.Fatal(err)
			}
		}
		part := meta.Partition(benchRepo, "main")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := s.Events(ctx, part, 0, 64); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSwapManifest(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		body := []byte(`{"layers":[]}`)
		gen, err := s.SwapManifest(ctx, benchRepo, 0, body)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if gen, err = s.SwapManifest(ctx, benchRepo, gen, body); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLandQueueBatch(b *testing.B) {
	eachStore(b, func(b *testing.B, s *sqlite.Store) {
		ctx := context.Background()
		if _, err := s.MergeRef(ctx, benchRepo, "main", 0, sha(0)); err != nil {
			b.Fatal(err)
		}
		now := time.Unix(1_700_000_000, 0)
		if _, err := s.AcquireLandLease(ctx, benchRepo, "main", "o1", now, now.Add(time.Hour)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			id := fmt.Sprintf("land-%d", i)
			if _, err := s.EnqueueLand(ctx, meta.LandRequest{ID: id, Repo: benchRepo, Ref: "main", Base: sha(i), Head: sha(i + 1), Kind: meta.WriterMerge}, now); err != nil {
				b.Fatal(err)
			}
			if _, err := s.ClaimLands(ctx, benchRepo, "main", "o1", now, 1); err != nil {
				b.Fatal(err)
			}
			mv := meta.LandMove{Repo: benchRepo, Ref: "main", Old: sha(i), New: sha(i + 1), Kind: meta.WriterMerge, Results: []meta.LandDone{{ID: id, Result: "ok", Landed: true}}}
			if _, err := s.LandRef(ctx, mv, "o1", now); err != nil {
				b.Fatal(err)
			}
		}
	})
}
