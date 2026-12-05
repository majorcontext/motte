// Package pgtest gives a test a pool on a private migrated schema.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/majorcontext/motte/internal/meta/postgres"
	"github.com/majorcontext/tools/testcount"
)

// DSNEnv is the environment variable that Pool reads when it gets no DSN.
const DSNEnv = "MOTTE_TEST_DATABASE_URL"

// Pool creates a fresh schema in the database at dsn, applies the migrations and returns a pool on it. An empty dsn
// is read from DSNEnv. When that is empty too, Pool starts one throwaway cluster for the package from the binaries
// of BinEnv or PATH. Without binaries it skips the test, or fails it when RequireEnv is 1. Cleanup drops the schema.
func Pool(t testing.TB, dsn string) *pgxpool.Pool { return pool(t, dsn, false) }

// RequiredPool is Pool, but it fails the test, not skips it, when no database is available.
func RequiredPool(t testing.TB, dsn string) *pgxpool.Pool { return pool(t, dsn, true) }

func pool(t testing.TB, dsn string, required bool) *pgxpool.Pool {
	t.Helper()
	if dsn == "" {
		dsn = os.Getenv(DSNEnv)
	}
	disposable := false
	if dsn == "" {
		var err error
		if dsn, err = startCluster(t); err != nil {
			t.Fatal(err)
		}
		disposable = dsn != ""
	}
	if dsn == "" {
		missingDatabase(t, required)
	}
	testcount.Add(t, testcount.Schemas)
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if disposable {
		if p := copyOfTemplate(ctx, t, admin, dsn); p != nil {
			return p
		}
	}
	return privateSchema(ctx, t, admin, dsn)
}

func randomName(prefix string) string {
	var raw [6]byte
	_, _ = rand.Read(raw[:])
	return prefix + hex.EncodeToString(raw[:])
}

func privateSchema(ctx context.Context, t testing.TB, admin *pgxpool.Pool, dsn string) *pgxpool.Pool {
	t.Helper()
	schema := randomName("t_")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	if err := postgres.Migrate(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

var templates sync.Map

type template struct {
	name string
	err  error
}

// A killed test process leaves its databases behind, so only the disposable cluster of startCluster gets them.
func copyOfTemplate(ctx context.Context, t testing.TB, admin *pgxpool.Pool, dsn string) *pgxpool.Pool {
	t.Helper()
	once, _ := templates.LoadOrStore(dsn, sync.OnceValue(func() template {
		name := randomName("tmpl_")
		own, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return template{err: err}
		}
		if _, err := own.Exec(ctx, "CREATE DATABASE "+name); err != nil {
			own.Close()
			return template{err: err}
		}
		testcount.AtExit(func() {
			_, _ = own.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
			own.Close()
		})
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			return template{err: err}
		}
		cfg.ConnConfig.Database = name
		p, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			return template{err: err}
		}
		defer p.Close()
		return template{name: name, err: postgres.Migrate(ctx, p)}
	}))
	tmpl := once.(func() template)()
	if tmpl.err != nil {
		return nil
	}
	name := randomName("t_")
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name+" TEMPLATE "+tmpl.name+" STRATEGY file_copy"); err != nil {
		return nil
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		admin.Close()
	})
	return p
}
