package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/meta/metatest"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	metatest.Run(t, func(t *testing.T) meta.Store {
		s, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return &pausing{Store: s}
	})
}

func TestSmallConformance(t *testing.T) {
	t.Parallel()
	metatest.RunSmall(t, func(t *testing.T) metatest.SmallBackend {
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

func (p *pausing) Pause(method string) (<-chan struct{}, func()) {
	p.method, p.reached, p.gate = method, make(chan struct{}), make(chan struct{})
	return p.reached, func() { close(p.gate) }
}

func (p *pausing) wait(method string) {
	if method == p.method {
		p.method = ""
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

func (p *pausing) UpdateRef(ctx context.Context, repo, name, old, new, kind string, actor *meta.Actor) (meta.Ref, error) {
	p.wait("UpdateRef")
	return p.Store.UpdateRef(ctx, repo, name, old, new, kind, actor)
}

func (p *pausing) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	p.wait("AcquireLandLease")
	return p.Store.AcquireLandLease(ctx, repo, ref, owner, now, until)
}

func (p *pausing) SetProtectedRefs(ctx context.Context, repo string, patterns []string, until time.Time) error {
	p.wait("SetProtectedRefs")
	return p.Store.SetProtectedRefs(ctx, repo, patterns, until)
}

func (p *pausing) SetFixedRefs(ctx context.Context, repo string, patterns []string, until time.Time, e meta.AuditEntry) error {
	p.wait("SetFixedRefs")
	return p.Store.SetFixedRefs(ctx, repo, patterns, until, e)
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

func TestTheSequenceMigrationRefusesABodyThatHasNoCommitOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`DELETE FROM schema_migrations WHERE version = '0021_small_bodies_seq'`,
		`DROP TABLE small_bodies`,
		`CREATE TABLE small_bodies (workspace_id TEXT NOT NULL, generation INTEGER NOT NULL, repo TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, body BLOB NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (workspace_id, generation)) WITHOUT ROWID`,
		`INSERT INTO small_bodies VALUES ('w', 1, 'r', 'd', 1, x'00', 1)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if s, err := sqlite.Open(ctx, path); err == nil {
		_ = s.Close()
		t.Fatal("a migration over a stored body succeeded")
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM small_bodies`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("bodies after the refused migration = %d, %v; want 1", n, err)
	}
}

func TestTheServerKeyMigrationKeepsTheKeys(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "meta.db")
	open := func() (meta.Store, error) {
		s, err := sqlite.Open(t.Context(), path)
		if err == nil {
			t.Cleanup(func() { _ = s.Close() })
		}
		return s, err
	}
	_, err := open()
	db, dbErr := sql.Open("sqlite", path)
	if err != nil || dbErr != nil {
		t.Fatal(err, dbErr)
	}
	defer db.Close()
	metatest.MigrateKeys(t, func(q string) (out []string, err error) {
		rows, err := db.QueryContext(t.Context(), q)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for text := ""; rows.Next() && err == nil; out = append(out, text) {
			err = rows.Scan(&text)
		}
		return out, errors.Join(err, rows.Err())
	}, open)
}
