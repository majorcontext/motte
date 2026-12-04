package sqlite_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/meta/metatest"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	metatest.Run(t, func(t *testing.T) meta.Store {
		s, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

type pausing struct {
	meta.Store
	method        string
	reached, gate chan struct{}
}

func (p *pausing) wait(method string) {
	if method == p.method {
		close(p.reached)
		<-p.gate
	}
}

func (p *pausing) Claim(ctx context.Context, id string, epoch uint64, owner, repo string) (meta.Workspace, error) {
	p.wait("Claim")
	return p.Store.Claim(ctx, id, epoch, owner, repo)
}

func (p *pausing) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	p.wait("SwapManifest")
	return p.Store.SwapManifest(ctx, repo, expect, body)
}

func (p *pausing) UpdateRef(ctx context.Context, repo, name, old, new, kind string) (meta.Ref, error) {
	p.wait("UpdateRef")
	return p.Store.UpdateRef(ctx, repo, name, old, new, kind)
}

func (p *pausing) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	p.wait("AcquireLandLease")
	return p.Store.AcquireLandLease(ctx, repo, ref, owner, now, until)
}

func TestInterleaving(t *testing.T) {
	t.Parallel()
	metatest.RunInterleaving(t, func(t *testing.T) (meta.Store, metatest.Pause) {
		s, err := sqlite.Open(context.Background(), sqlite.Memory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		p := &pausing{Store: s}
		return p, func(method string) (<-chan struct{}, func()) {
			p.method, p.reached, p.gate = method, make(chan struct{}), make(chan struct{})
			return p.reached, func() { close(p.gate) }
		}
	})
}

func TestReopenKeepsTheState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.db")
	for epoch := uint64(1); epoch <= 2; epoch++ {
		s, err := sqlite.Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if w, err := s.Claim(ctx, "ws1", epoch, "o1", "gh:acme/widgets"); err != nil || w.Epoch != epoch {
			t.Fatalf("claim %d = %+v, %v", epoch, w, err)
		}
		_ = s.Close()
	}
	m, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}
