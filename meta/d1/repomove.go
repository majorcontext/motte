package d1

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// maxSwitchBytes keeps the ref list of a switch under the 2,000,000 bytes that D1 allows for one bound value.
const maxSwitchBytes = 1_900_000

func (s *Store) StartMove(ctx context.Context, repo, home string) (meta.RepoMove, error) {
	if _, err := s.write(ctx, "start move", Q(sqlcore.StartMove, repo, home, micros())); err != nil {
		return meta.RepoMove{}, err
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return meta.RepoMove{}, err
	}
	m, err := s.move(ctx, repo)
	if err == nil && m.Home != home {
		return meta.RepoMove{}, meta.ErrMoveDiffers
	}
	return m, err
}

func (s *Store) move(ctx context.Context, repo string) (meta.RepoMove, error) {
	var home, token string
	var started, until int64
	err := s.readOne(ctx, "read move", []any{&home, &started, &until, &token}, sqlcore.ReadMove, repo)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RepoMove{}, meta.ErrNotFound
	}
	return sqlcore.MoveOf(home, started, until), err
}

func (s *Store) HoldMove(ctx context.Context, repo, token string, d time.Duration) error {
	now := micros()
	res, err := s.write(ctx, "hold move", Q(sqlcore.HoldMove, repo, token, now+d.Microseconds(), now, maxSwitchBytes))
	if err != nil || res[0].Changes > 0 {
		return err
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return err
	}
	if _, err := s.move(ctx, repo); err != nil {
		return err
	}
	var size int64
	if err := s.readOne(ctx, "size of the refs", []any{&size}, sqlcore.SwitchBytes, repo); err != nil {
		return err
	}
	if d > 0 && size > maxSwitchBytes {
		return meta.ErrTooManyRefs
	}
	return meta.ErrHoldLost
}

func (s *Store) SwitchHome(ctx context.Context, w meta.HomeSwitch, e meta.AuditEntry) error {
	now := micros()
	var stmts []Stmt
	for _, st := range sqlcore.SwitchStmts(w, e, now) {
		stmts = append(stmts, Q(st.SQL, st.Args...))
	}
	res, err := s.write(ctx, "switch home", stmts...)
	if err != nil || res[0].Changes > 0 {
		return err
	}
	var deleted, held, idle bool
	var home string
	if err := s.readOne(ctx, "read switch", []any{&deleted, &home, &held, &idle}, sqlcore.SwitchLost, w.Repo, w.Home, w.Token, now); err != nil {
		return err
	}
	return sqlcore.SwitchRefused(deleted, home, w.Home, held, idle)
}

func (s *Store) AbandonMove(ctx context.Context, repo string) error {
	if _, err := s.write(ctx, "abandon move", Q(sqlcore.AbandonMove, repo)); err != nil {
		return err
	}
	return s.refsRefused(ctx, repo, "")
}
