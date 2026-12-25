package postgres_test

import (
	"context"
	"testing"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/meta"
)

// markWaits stops each write of the guards or of an accepted commit after its DELETE, which found no mark, and before its
// commit. A mark that is stored then must wait for the commit. Else the caller reads the state without the write, the mark
// stays, and the open loses the write.
func markWaits(t *testing.T, s *postgres.Store) {
	const a, b = sha1, sha2
	for name, c := range map[string]struct {
		// block is a statement of another connection that stops the write.
		block string
		write func(ctx context.Context, repo, id string) error
		ref   string
		want  string
		guard string
	}{
		"mark_move": {`SELECT 1 FROM home_refs WHERE repo = $1 FOR UPDATE`, func(ctx context.Context, repo, id string) error {
			return s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: repo, HomeID: id, Name: "main", Old: a, Commit: b})
		}, "main", b, "main"},
		"mark_accept": {`SELECT 1 FROM home_refs WHERE repo = $1 FOR UPDATE`, func(ctx context.Context, repo, id string) error {
			return s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: repo, HomeID: id, Name: "main", Old: a, Commit: b}, meta.AuditEntry{ID: "a1", Repo: repo})
		}, "main", b, "main"},
		"mark_guards": {`SELECT 1 FROM repos WHERE 'native:' || path = $1 FOR UPDATE`, func(ctx context.Context, repo, id string) error {
			return s.SetHomeGuards(ctx, repo, id, meta.HomeGuards{Forward: []string{"other"}}, meta.AuditEntry{ID: "a2", Repo: repo})
		}, "main", a, "other"},
		"mark_add": {`INSERT INTO home_refs (repo, name, commit_sha) VALUES ($1, 'v1', 'x')`, func(ctx context.Context, repo, id string) error {
			_, err := s.AddHomeRefs(ctx, repo, id, map[string]string{"v1": b})
			return err
		}, "v1", b, "main"},
	} {
		repo := "native:" + name
		ctx := t.Context()
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		must(s.CreateRepo(ctx, meta.Repo{Path: name, Name: "n", Owner: "o", Home: "east", Guards: &meta.HomeGuards{Forward: []string{"main"}}}, repo, ""))
		row, err := s.Repo(ctx, name)
		must(err)
		_, err = s.AddHomeRefs(ctx, repo, row.HomeID, map[string]string{"main": a})
		must(err)
		tx, err := s.Pool.Begin(ctx)
		must(err)
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		_, err = tx.Exec(ctx, c.block, repo)
		must(err)
		wrote, marks := make(chan error, 1), make(chan error, 1)
		go func() { wrote <- c.write(ctx, repo, row.HomeID) }()
		waits(t, s, `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY (pg_blocking_pids(pid))`, tx.Conn().PgConn().PID(), wrote)
		go func() {
			_, err := s.MarkHome(ctx, repo, row.HomeID)
			marks <- err
		}()
		waits(t, s, `SELECT count(*) FROM pg_stat_activity w WHERE EXISTS (SELECT 1 FROM unnest(pg_blocking_pids(w.pid)) b WHERE $1 = ANY (pg_blocking_pids(b)))`, tx.Conn().PgConn().PID(), marks)
		must(tx.Rollback(ctx))
		must(<-wrote)
		must(<-marks)
		got, err := s.HomeRef(ctx, repo, c.ref)
		must(err)
		row, err = s.Repo(ctx, name)
		must(err)
		if got != c.want || row.Guards.Forward[0] != c.guard {
			t.Errorf("%s: a read after the mark = %s, %+v, want the write that was in flight", name, got, row.Guards)
		}
	}
}

// waits ends when query counts a connection, and fails when done has an answer before.
func waits(t *testing.T, s *postgres.Store, query string, pid uint32, done chan error) {
	t.Helper()
	for n := 0; n == 0; {
		select {
		case err := <-done:
			t.Fatalf("a call that must wait ended: %v", err)
		default:
		}
		if err := s.Pool.QueryRow(t.Context(), query, pid).Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
}

// guardsWaitForRead stops a change of the guards at the row lock of a read, and lets the read end the stored mark then.
func guardsWaitForRead(t *testing.T, s *postgres.Store) {
	const repo = "native:mark_order"
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.CreateRepo(ctx, meta.Repo{Path: "mark_order", Name: "n", Owner: "o", Home: "east", Guards: &meta.HomeGuards{Forward: []string{"main"}}}, repo, ""))
	row, err := s.Repo(ctx, "mark_order")
	must(err)
	_, err = s.MarkHome(ctx, repo, row.HomeID)
	must(err)
	read, err := s.Pool.Begin(ctx)
	must(err)
	defer func() { _ = read.Rollback(context.WithoutCancel(ctx)) }()
	_, err = read.Exec(ctx, `SELECT 1 FROM repos WHERE 'native:' || path = $1 FOR SHARE`, repo)
	must(err)
	wrote := make(chan error, 1)
	go func() {
		wrote <- s.SetHomeGuards(ctx, repo, row.HomeID, meta.HomeGuards{Forward: []string{"other"}}, meta.AuditEntry{ID: "a3", Repo: repo})
	}()
	waits(t, s, `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY (pg_blocking_pids(pid))`, read.Conn().PgConn().PID(), wrote)
	_, err = read.Exec(ctx, `DELETE FROM home_marks WHERE repo = $1`, repo)
	must(err)
	must(read.Commit(ctx))
	must(<-wrote)
}
