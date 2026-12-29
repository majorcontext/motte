package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/metatest"
	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/pgtest"
	mstore "go.majorcontext.com/motte/internal/store"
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
	if _, err := s.MergeRef(ctx, repo, free, 0, "1111111111111111111111111111111111111111"); err != nil {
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
	ctx := t.Context()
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
	if err := postgres.Migrate(ctx, pool, slog.New(slog.DiscardHandler)); err != nil {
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
		g.Go(func() error { return postgres.Migrate(ctx, pool, slog.New(slog.DiscardHandler)) })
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

// A read of the table keeps the lock of the migration out until its transaction ends, and a statement that comes after the
// migration waits behind it. A try that outlasts deadlock_timeout is what makes the server cancel an autovacuum.
func TestAMigrationThatWaitsForALockLetsOtherStatementsPassAndRunsLater(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `ALTER TABLE workspaces DROP COLUMN placement, DROP COLUMN node; DELETE FROM schema_migrations WHERE version = '0039_workspace_placement'`); err != nil {
		t.Fatal(err)
	}
	long, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = long.Rollback(ctx) }()
	const read = `SELECT count(*) FROM workspaces`
	if _, err := long.Exec(ctx, read); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	migrated := make(chan error, 1)
	go func() { migrated <- postgres.Migrate(ctx, pool, slog.New(slog.NewTextHandler(&logs, nil))) }()
	waits := func(longer string) {
		t.Helper()
		for waiting := false; !waiting; {
			if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database WHERE d.datname = current_database() AND l.relation = 'workspaces'::regclass AND NOT l.granted AND clock_timestamp() - l.waitstart > $1::text::interval)`, longer).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			time.Sleep(5 * time.Millisecond) //lint:allow wallclock the migration waits on another connection, which no bubble can hold
		}
	}
	waits("0")
	if _, err := pool.Exec(ctx, read); err != nil {
		t.Fatal(err)
	}
	var deadlockTimeout string
	if err := pool.QueryRow(ctx, `SHOW deadlock_timeout`).Scan(&deadlockTimeout); err != nil {
		t.Fatal(err)
	}
	waits(deadlockTimeout)
	select {
	case err := <-migrated:
		t.Fatalf("the migration ended with %v while the long transaction held its lock", err)
	default:
	}
	if err := long.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-migrated; err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `SELECT placement, node FROM workspaces`); err != nil {
		t.Error(err)
	}
	if out := logs.String(); !strings.Contains(out, "migration=0039_workspace_placement") {
		t.Errorf("no log names the migration that waited: %q", out)
	}
}

// Two servers that take the same rows in different orders wait for each other until PostgreSQL ends one of them. A call that
// waits for the first row of the order must hold no other one, also when that row is new. A plan without an index reads the
// rows in the order of their first write, which is the reverse one here.
func TestTheWritesOfRetiredFilesTakeTheRowsInTheOrderOfTheirKeys(t *testing.T) {
	t.Parallel()
	const repo = "gh:acme/widgets"
	at := time.Now().Add(-time.Hour)
	var keys []string
	for i := range 40 {
		keys = append(keys, fmt.Sprintf("k%02d", 39-i))
	}
	for name, write := range map[string]func(ctx context.Context, s *postgres.Store) error{
		"retire": func(ctx context.Context, s *postgres.Store) error { return s.RetireFiles(ctx, repo, keys, at) },
		"begin": func(ctx context.Context, s *postgres.Store) error {
			got, err := s.BeginDelete(ctx, repo, append(keys[:40:40], "late"), time.Now(), at, time.Now())
			if err == nil && len(got) != len(keys) {
				err = fmt.Errorf("%d keys, want %d", len(got), len(keys))
			}
			return err
		},
		"forget": func(ctx context.Context, s *postgres.Store) error {
			return s.ForgetRetired(ctx, repo, append(keys[:40:40], "late"))
		},
		"search": func(ctx context.Context, s *postgres.Store) error {
			_, err := s.SwapSearchManifest(ctx, repo, "main", 0, []byte("body"), keys[:20], keys[20:], at, time.Now().Add(time.Hour))
			return err
		},
		"chunks": func(ctx context.Context, s *postgres.Store) error {
			_, err := s.Pool.Exec(ctx, `INSERT INTO layer_chunks (repo, name, object, digest, stored, plain, blobs, named_at)
				SELECT $1, 'n' || lpad(i::text, 2, '0'), k, k, 1, 1, 1, $3 FROM unnest($2::text[]) WITH ORDINALITY AS u(k, i)`, repo, keys, at)
			if err == nil {
				_, err = s.DropLayerChunks(ctx, repo, time.Now(), at, len(keys))
			}
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			config := pgtest.Pool(t, "").Config()
			for _, plan := range []string{"enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan"} {
				config.ConnConfig.RuntimeParams[plan] = "off"
			}
			pool, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			s := &postgres.Store{Pool: pool}
			seed := keys[:39]
			if name == "begin" || name == "forget" {
				seed = keys
			}
			for _, k := range seed {
				if err := s.RetireFiles(ctx, repo, []string{k}, at); err != nil {
					t.Fatal(err)
				}
			}
			first, err := s.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = first.Rollback(ctx) }()
			if _, err := first.Exec(ctx, `INSERT INTO pack_retired (repo, key, retired_at) VALUES ($1, 'k00', $2) ON CONFLICT (repo, key) DO UPDATE SET retired_at = $2`, repo, at); err != nil {
				t.Fatal(err)
			}
			wrote := make(chan error, 1)
			go func() { wrote <- write(ctx, s) }()
			waits(t, s, `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY (pg_blocking_pids(pid))`, first.Conn().PgConn().PID(), wrote)
			if _, err := s.Pool.Exec(ctx, `SELECT 1 FROM pack_retired WHERE key <> 'k00' FOR UPDATE NOWAIT`); err != nil {
				t.Errorf("the write holds a row while it waits for the first one: %v", err)
			}
			if err := s.RetireFiles(ctx, repo, []string{"late"}, at); err != nil {
				t.Fatal(err)
			}
			if err := first.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-wrote; err != nil {
				t.Error(err)
			}
			if free, err := s.BeginDelete(ctx, repo, []string{"late"}, time.Now(), at, time.Now()); err != nil || len(free) != 1 {
				t.Errorf("the write took a file that was retired after it locked its rows: %q, %v", free, err)
			}
		})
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

func TestARetireWaitsForTheRepoUsageRowBeforeItDeletesBodies(t *testing.T) {
	t.Parallel()
	pool, ctx := pgtest.Pool(t, ""), t.Context()
	s := &postgres.Store{Pool: pool}
	rt := "native:retirelock"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "retirelock", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, "ws1", 1, "o1", rt); err != nil {
		t.Fatal(err)
	}
	lim := smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 99, RepoBodies: 9, RepoBytes: 99}
	var refs []smallstore.Ref
	for i := range 2 {
		items := []smallstore.Item{{Key: smallstore.Key{Kind: "git", ID: fmt.Sprint("a", i)}, Offset: 0, Length: 1}}
		if _, err := s.CommitSmall(ctx, smallstore.Commit{Workspace: "ws1", Epoch: 1, Repo: rt, ID: fmt.Sprint("i", i), Digest: "d", Expect: int64(i), Heads: []string{"h"}, Body: []byte("x"), Items: items, Limits: lim, Now: time.Now(), Expires: time.Now().Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, smallstore.Ref{Workspace: "ws1", Generation: int64(i + 1)})
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	s.SetRetireHook(func() {
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	})
	var g errgroup.Group
	g.Go(func() error { return s.SmallRetire(ctx, rt, refs) })
	<-entered
	g.Go(func() error { return s.SmallRetire(ctx, rt, []smallstore.Ref{refs[1], refs[0]}) })
	waiting := false
	for range 500 {
		if waiting {
			break
		}
		if err := pool.QueryRow(ctx, `SELECT COALESCE(bool_or(query LIKE '%small_usage%FOR UPDATE%' AND wait_event_type = 'Lock'), false) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond) //lint:allow wallclock the second retire is another connection, which no bubble can hold
	}
	close(release)
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	if !waiting {
		t.Fatal("the second retire did not wait for the repo usage row held by the first")
	}
	if v, err := s.SmallRead(ctx, rt, "ws1", nil); err != nil || v.Pending != 0 {
		t.Fatalf("pending = %d, %v after both retires", v.Pending, err)
	}
}

func TestTwoStoresDrainingOneRepoOnPostgresRetireEachBodyOnce(t *testing.T) {
	t.Parallel()
	pool, ctx := pgtest.Pool(t, ""), t.Context()
	meta1, meta2 := &postgres.Store{Pool: pool}, &postgres.Store{Pool: pool}
	rt := "native:drainpg"
	if err := meta1.CreateRepo(ctx, meta.Repo{Path: "drainpg", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := meta1.Claim(ctx, "ws1", 1, "o1", rt); err != nil {
		t.Fatal(err)
	}
	const bodies = 6
	limits := smallstore.Limits{WorkspaceBodies: 100, WorkspaceBytes: 1 << 20, RepoBodies: bodies, RepoBytes: 1 << 20}
	commit := func(i int) error {
		blob := fmt.Appendf(nil, "inline %d\n", i)
		body := mstore.EncodeInline(gitpack.Blob, blob)
		_, err := meta1.CommitSmall(ctx, smallstore.Commit{
			Workspace: "ws1", Epoch: 1, Repo: rt, ID: fmt.Sprint("c", i), Digest: "d", Expect: int64(i), Heads: []string{fmt.Sprintf("%032x", i+1)}, Body: body,
			Items:  []smallstore.Item{{Key: smallstore.Key{Kind: mstore.SmallGit, ID: gitpack.Hash(gitpack.Blob, blob).String()}, Offset: 0, Length: len(body)}},
			Limits: limits, Now: time.Now(), Expires: time.Now().Add(time.Hour),
		})
		return err
	}
	for i := range bodies {
		if err := commit(i); err != nil {
			t.Fatal(err)
		}
	}
	bkt := mem.New()
	repo := mstore.Repo{Prefix: "native", Path: "drainpg"}
	a := mstore.New(bkt, meta1, mstore.WithSmall(meta1))
	b := mstore.New(bkt, meta2, mstore.WithSmall(meta2))
	var g errgroup.Group
	for _, svc := range []*mstore.Service{a, b} {
		g.Go(func() error {
			_, err := svc.Drain(ctx, repo, mstore.DrainLimits{Bodies: 10, Bytes: 1 << 20})
			return err
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	if n, err := a.Pending(ctx, repo); err != nil || n != 0 {
		t.Fatalf("pending = %d, %v after two drains", n, err)
	}
	for i := bodies; i < 2*bodies; i++ {
		if err := commit(i); err != nil {
			t.Fatalf("commit %d after the drains: %v", i, err)
		}
	}
	if err := commit(2 * bodies); !errors.Is(err, smallstore.ErrFull) {
		t.Fatalf("commit past the cap = %v, want ErrFull: a double retire left the usage low", err)
	}
}

func TestTheSequenceMigrationRefusesABodyThatHasNoCommitOrder(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	ctx := t.Context()
	for _, q := range []string{
		`DELETE FROM schema_migrations WHERE version = '0021_small_bodies_seq'`,
		`DROP INDEX small_bodies_repo_seq`,
		`ALTER TABLE small_bodies DROP COLUMN seq`,
		`CREATE INDEX small_bodies_repo ON small_bodies (repo, created_at)`,
		`INSERT INTO small_bodies (workspace_id, generation, repo, digest, bytes, body) VALUES ('w', 1, 'r', 'd', 1, '\x00')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.Migrate(ctx, pool, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("a migration over a stored body succeeded")
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM small_bodies`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("bodies after the refused migration = %d, %v; want 1", n, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM small_bodies`); err != nil {
		t.Fatal(err)
	}
	if err := postgres.Migrate(ctx, pool, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
}
