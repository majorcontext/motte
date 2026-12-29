// Package pgtest gives a test a pool on a private migrated schema.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/tools/testcount"
)

// DSNEnv is the environment variable that Pool reads when it gets no DSN.
const DSNEnv = "MOTTE_TEST_DATABASE_URL"

// DisposableEnv set to 1 says that the server of DSNEnv is thrown away after the tests, so Pool may leave databases
// on it, and gives each test a copy of a template database there, as it does on the throwaway cluster.
const DisposableEnv = "MOTTE_TEST_DATABASE_DISPOSABLE"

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
	disposable, external := os.Getenv(DisposableEnv) == "1", dsn != ""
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
	if disposable {
		if admin := sharedAdmin(ctx, dsn); admin != nil {
			if p := copyOfTemplate(ctx, t, admin, dsn, external); p != nil {
				return p
			}
		}
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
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
	if err := postgres.Migrate(ctx, p, slog.New(slog.DiscardHandler)); err != nil {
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
func copyOfTemplate(ctx context.Context, t testing.TB, admin *pgxpool.Pool, dsn string, external bool) *pgxpool.Pool {
	t.Helper()
	once, _ := templates.LoadOrStore(dsn, sync.OnceValue(func() template {
		name := randomName("tmpl_")
		own, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return template{err: err}
		}
		if external {
			for _, set := range []string{"fsync", "synchronous_commit", "full_page_writes"} {
				_, _ = own.Exec(ctx, "ALTER SYSTEM SET "+set+" = off")
			}
			_, _ = own.Exec(ctx, "SELECT pg_reload_conf()")
		}
		if _, err := own.Exec(ctx, "CREATE DATABASE "+name); err != nil {
			own.Close()
			return template{err: err}
		}
		testcount.AtExit(func() {
			madeMu.Lock()
			names := append([]string{name}, made...)
			madeMu.Unlock()
			for _, n := range names {
				_, _ = own.Exec(ctx, "DROP DATABASE IF EXISTS "+n+" WITH (FORCE)")
			}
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
		return template{name: name, err: postgres.Migrate(ctx, p, slog.New(slog.DiscardHandler))}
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
	n := created.Add(1)
	if external {
		madeMu.Lock()
		made = append(made, name)
		madeMu.Unlock()
	}
	t.Cleanup(func() {
		p.Close()
		if n > keepDatabases {
			_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		}
	})
	return p
}

var (
	admins  sync.Map
	created atomic.Int64
	madeMu  sync.Mutex
	made    []string
)

// keepDatabases is how many databases of one process stay until the cluster ends. A drop is a checkpoint, and a database
// is 8.5 MB, so the first databases stay and later ones go.
const keepDatabases = 64

func sharedAdmin(ctx context.Context, dsn string) *pgxpool.Pool {
	once, _ := admins.LoadOrStore(dsn, sync.OnceValue(func() *pgxpool.Pool {
		p, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return nil
		}
		testcount.AtExit(p.Close)
		return p
	}))
	return once.(func() *pgxpool.Pool)()
}
