package d1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// maxSwitchBytes keeps the ref list of a switch under the 2,000,000 bytes that D1 allows for one bound value.
const maxSwitchBytes = 1_900_000

func (s *Store) StartMove(ctx context.Context, repo, home, kid, closedID string) (meta.RepoMove, error) {
	if _, err := s.write(ctx, "start move", Q(sqlcore.StartMove, repo, home, micros(), kid, closedID)); err != nil {
		return meta.RepoMove{}, err
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return meta.RepoMove{}, err
	}
	m, err := s.move(ctx, repo)
	if err == nil && (m.Home != home || m.Kid != kid || m.ClosedID != closedID) {
		return meta.RepoMove{}, meta.ErrMoveDiffers
	}
	return m, err
}

func (s *Store) Move(ctx context.Context, repo string) (meta.RepoMove, error) {
	m, err := s.move(ctx, repo)
	if errors.Is(err, meta.ErrNotFound) {
		if refused := s.refsRefused(ctx, repo, ""); refused != nil {
			return meta.RepoMove{}, refused
		}
	}
	return m, err
}

func (s *Store) move(ctx context.Context, repo string) (meta.RepoMove, error) {
	var home, kid, closed string
	var started, held, step int64
	err := s.readOne(ctx, "read move", []any{&home, &kid, &closed, &started, &held, &step}, sqlcore.ReadMove, repo)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RepoMove{}, meta.ErrNotFound
	}
	return sqlcore.MoveOf(home, kid, closed, started, held, step), err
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

func (s *Store) TakeMove(ctx context.Context, repo string, step meta.MoveStep) (meta.RepoMove, error) {
	res, err := s.write(ctx, "take move", Q(sqlcore.TakeMove, repo, step.Name, step.Now.UnixMicro(), sqlcore.StepEnd(step)))
	if err != nil {
		return meta.RepoMove{}, err
	}
	m, err := s.Move(ctx, repo)
	if err == nil && res[0].Changes == 0 {
		err = meta.ErrStepRuns
	}
	return m, err
}

func (s *Store) MovedRefs(ctx context.Context, repo string) (map[string]meta.MovedRef, error) {
	out := map[string]meta.MovedRef{}
	after, n := "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list moved refs", sqlcore.MovedRefs, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var r meta.MovedRef
			if err := row.Scan(&r.Name, &r.Commit, &r.Pending, &r.Next); err != nil {
				return nil, fmt.Errorf("d1: list moved refs: %w", err)
			}
			out[r.Name], after = r, r.Name
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

// movedRefsPage keeps the list of one PutMovedRefs under the bytes that D1 binds in one value: a ref name has at most
// 255 bytes, which JSON can make six times as long.
const movedRefsPage = 1000

func (s *Store) PutMovedRefs(ctx context.Context, repo string, step meta.MoveStep, refs []meta.MovedRef) error {
	now := step.Now.UnixMicro()
	var stmts []Stmt
	for page := range slices.Chunk(refs, movedRefsPage) {
		stmts = append(stmts, Q(sqlcore.PutMovedRefs, repo, step.Name, now, sqlcore.EncodeMovedRefs(page)))
	}
	return s.lastOfStep(ctx, "put moved refs", repo, append(stmts, Q(sqlcore.KeepStep, repo, step.Name, now, sqlcore.StepEnd(step))))
}

// lastOfStep runs stmts for a step in one unit. The last one changes a row only when the step has the move.
func (s *Store) lastOfStep(ctx context.Context, op, repo string, stmts []Stmt) error {
	res, err := s.write(ctx, op, stmts...)
	if err != nil || res[len(res)-1].Changes > 0 {
		return err
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return err
	}
	return meta.ErrStepLost
}

func (s *Store) SwitchHome(ctx context.Context, w meta.HomeSwitch, e meta.AuditEntry) error {
	now := micros()
	if done, err := s.unit(ctx, "switch home", 0, sqlcore.SwitchStmts(w, e, now)); err != nil || done {
		return err
	}
	var deleted, step, held, idle, current bool
	var home string
	if err := s.readOne(ctx, "read switch", []any{&deleted, &home, &step, &held, &idle, &current}, sqlcore.SwitchLost, w.Repo, w.Home, w.Token, now, w.Step.Name, w.Step.Now.UnixMicro(), w.HomeID, w.ClosedID); err != nil {
		return err
	}
	return sqlcore.SwitchRefused(deleted, home, w.Home, step, held, idle, current)
}

func (s *Store) AbandonMove(ctx context.Context, repo string, step meta.MoveStep) error {
	now := step.Now.UnixMicro()
	return s.lastOfStep(ctx, "abandon move", repo, []Stmt{Q(sqlcore.ForgetMovedRefs, repo, step.Name, now), Q(sqlcore.AbandonMove, repo, step.Name, now)})
}
