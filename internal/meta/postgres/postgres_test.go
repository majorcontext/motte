package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/meta/metatest"
	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	metatest.Run(t, func(t *testing.T) meta.Store { return &fencePausing{&postgres.Store{Pool: pgtest.Pool(t, "")}} })
}

func TestSmallConformance(t *testing.T) {
	t.Parallel()
	metatest.RunSmall(t, func(t *testing.T) metatest.SmallBackend { return &postgres.Store{Pool: pgtest.Pool(t, "")} })
}

func TestAWriteDoesNotWaitForAnotherPartition(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	s := &postgres.Store{Pool: pool}
	const repo = "gh:acme/widgets"
	held := meta.Partition(repo, "held")
	free := "free"
	for i := 0; meta.Partition(repo, free) == held; i++ {
		free = fmt.Sprint("free", i)
	}
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE event_partitions SET seq = seq + 1 WHERE partition = $1`, held); err != nil {
		t.Fatal(err)
	}
	done, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := s.MergeRef(done, repo, free, 0, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatalf("a write of another partition waited for a held partition counter: %v", err)
	}
}

func TestAStalledClaimDoesNotReopenADoneLand(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	s := &postgres.Store{Pool: pool}
	const repo, ref, owner = "gh:acme/widgets", "main", "o1"
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)
	if _, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "a", Repo: repo, Ref: ref, Base: "1", Head: "2", Kind: meta.WriterMerge}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireLandLease(ctx, repo, ref, owner, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE land_queue SET state = 'done' WHERE repo = $1 AND id = 'a'`, repo); err != nil {
		t.Fatal(err)
	}
	type claim struct {
		items []meta.LandItem
		err   error
	}
	claimed := make(chan claim, 1)
	go func() {
		items, err := s.ClaimLands(ctx, repo, ref, owner, now, 10)
		claimed <- claim{items, err}
	}()
	for waiting := false; !waiting; {
		select {
		case c := <-claimed:
			t.Fatalf("the claim ended before the row lock was released: %+v", c)
		default:
		}
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%UPDATE land_queue q%')`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if c := <-claimed; c.err != nil || len(c.items) != 0 {
		t.Fatalf("claim = %+v, want no items: the land was done", c)
	}
	if it, err := s.LandItem(ctx, repo, "a"); err != nil || it.State != meta.LandStateDone {
		t.Fatalf("item = %+v, %v, want it done", it, err)
	}
}

func TestAClaimWaitsForALeaseTakeoverInFlightAndThenLosesTheLease(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	s := &postgres.Store{Pool: pool}
	const repo, ref = "gh:acme/widgets", "main"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	now := time.Unix(1_700_000_000, 0)
	if _, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "a", Repo: repo, Ref: ref, Base: "1", Head: "2", Kind: meta.WriterMerge}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireLandLease(ctx, repo, ref, "o1", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	var holder int
	if err := tx.QueryRow(ctx, `UPDATE land_leases SET owner = 'o2', lease_until = to_timestamp(4102444800) WHERE repo = $1 AND ref = $2 RETURNING pg_backend_pid()`, repo, ref).Scan(&holder); err != nil {
		t.Fatal(err)
	}
	claimed := make(chan error, 1)
	go func() {
		_, err := s.ClaimLands(ctx, repo, ref, "o1", now, 10)
		claimed <- err
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-claimed:
			t.Fatalf("the claim ended while another owner was taking the lease over: %v", err)
		case <-ctx.Done():
			t.Fatal("the claim never waited for the takeover")
		default:
		}
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE query LIKE '%WITH lease AS%' AND $1 = ANY (pg_blocking_pids(pid)))`, holder).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-claimed; !errors.Is(err, meta.ErrLeaseHeld) {
		t.Fatalf("claim = %v, want ErrLeaseHeld: o2 took the lease over", err)
	}
}

func retiredDueValid(t *testing.T, pool *pgxpool.Pool) (valid, exists bool) {
	t.Helper()
	err := pool.QueryRow(t.Context(), `SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'pack_retired_due' AND c.relnamespace = current_schema()::regnamespace`).Scan(&valid)
	return valid, err == nil
}

// Pool runs the migrations, and migration 0009 builds its index with CREATE INDEX CONCURRENTLY, which the server refuses
// inside a transaction. A failed concurrent build leaves an invalid index that `IF NOT EXISTS` would skip for ever: the
// migration run again drops that index and builds it valid.
func TestAMigrationAfterAFailedConcurrentBuildDropsTheInvalidIndexAndBuildsAgain(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `DROP INDEX pack_retired_due; INSERT INTO pack_retired (repo, key, retired_at) VALUES ('r', 'a', now()), ('r', 'b', now()); UPDATE pack_retired SET retired_at = now()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY pack_retired_due ON pack_retired (retired_at)`); err == nil {
		t.Fatal("a unique build over equal rows succeeded")
	}
	if valid, exists := retiredDueValid(t, pool); !exists || valid {
		t.Fatalf("after the failed build the index exists %v, valid %v; want an invalid one", exists, valid)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version = '0009_retired_due'`); err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if valid, exists := retiredDueValid(t, pool); !exists || !valid {
		t.Errorf("after the run again the index exists %v, valid %v; want both", exists, valid)
	}
}

// Two replicas that start together migrate at once. The build of the one that holds the lock waits for the open write
// below, and the other must not hold a blocked statement while it waits for the lock.
func TestReplicasThatMigrateTogetherThroughAConcurrentBuildDoNotDeadlock(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `DROP INDEX pack_retired_due; DELETE FROM schema_migrations WHERE version = '0009_retired_due'`); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `INSERT INTO pack_retired (repo, key, retired_at) VALUES ('r', 'a', now())`); err != nil {
		t.Fatal(err)
	}
	var g errgroup.Group
	for range 2 {
		g.Go(func() error { return postgres.Migrate(ctx, pool) })
	}
	for building, tried := false, false; !building || !tried; {
		if err := pool.QueryRow(ctx, `SELECT bool_or(query LIKE '%CREATE INDEX CONCURRENTLY%' AND wait_event_type = 'Lock'), bool_or(query LIKE '%pg_try_advisory_lock%') FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()`).Scan(&building, &tried); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond) //lint:allow wallclock the runners are other connections, which no bubble can hold
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestTextKeysOrderByByteWhateverTheCollation(t *testing.T) {
	t.Parallel()
	pool, ctx := pgtest.Pool(t, ""), t.Context()
	if _, err := pool.Exec(ctx, `SELECT 'x' COLLATE "en-x-icu"`); err != nil {
		if pgErr := (*pgconn.PgError)(nil); errors.As(err, &pgErr) && pgErr.Code == "42704" {
			t.Skip("this PostgreSQL has no ICU collation en-x-icu")
		}
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE user_tokens ALTER COLUMN id TYPE text COLLATE "en-x-icu"; ALTER TABLE layers ALTER COLUMN key TYPE text COLLATE "en-x-icu";
		INSERT INTO user_tokens (id, hash, principal, scope, repos, created_at) VALUES ('ut_B', 'h1', 'a@b', 'read', '{}', 'epoch'), ('ut_a', 'h2', 'a@b', 'read', '{}', 'epoch');
		INSERT INTO layers (repo, key, tree, files, bytes, last_used_at) VALUES ('gh:a/b', 'B', 't', 0, 0, 'epoch'), ('gh:a/b', 'a', 't', 0, 0, 'epoch')`); err != nil {
		t.Fatal(err)
	}
	s := &postgres.Store{Pool: pool}
	tokens, err := s.UserTokens(ctx)
	if err != nil || len(tokens) != 2 || tokens[0].ID != "ut_a" {
		t.Fatalf("tokens = %+v, %v; want ut_a first, the byte order of SQLite and D1", tokens, err)
	}
	layers, err := s.Layers(ctx, "gh:a/b")
	if err != nil || len(layers) != 2 || layers[0].Key != "B" {
		t.Fatalf("layers = %+v, %v; want B first, the byte order of SQLite and D1", layers, err)
	}
}

func TestPurgeLeavesNoSmallRow(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	s := &postgres.Store{Pool: pool}
	ctx := context.Background()
	rt := "native:smallorphan"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "smallorphan", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, "ws1", 1, "o1", rt); err != nil {
		t.Fatal(err)
	}
	items := []smallstore.Item{{Key: smallstore.Key{Kind: "git", ID: "a"}, Offset: 0, Length: 1}, {Key: smallstore.Key{Workspace: true, Kind: "op", ID: "b"}, Offset: 1, Length: 1}}
	lim := smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 99, RepoBodies: 9, RepoBytes: 99}
	if _, err := s.CommitSmall(ctx, smallstore.Commit{Workspace: "ws1", Epoch: 1, Repo: rt, ID: "i", Digest: "d", Heads: []string{"h"}, Body: []byte("xy"), Items: items, Limits: lim, Now: time.Now(), Expires: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteRepo(ctx, "smallorphan", rt, time.Now()); err != nil {
		t.Fatal(err)
	}
	for {
		res, err := s.PurgeRepo(ctx, rt, 1, "")
		if err != nil {
			t.Fatal(err)
		}
		if res.Changed == 0 {
			break
		}
	}
	for _, table := range []string{"small_locators", "small_bodies", "small_usage", "write_decisions"} {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil || n != 0 {
			t.Errorf("%s has %d rows after the purge, %v", table, n, err)
		}
	}
}
