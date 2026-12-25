package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// unit runs stmts in one transaction and reports whether the one at last changed a row. When it did not, nothing stays.
func (s *Store) unit(ctx context.Context, op string, last int, stmts []sqlcore.Stmt) (bool, error) {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		for i, st := range stmts {
			res, err := tx.ExecContext(ctx, st.SQL, st.Args...)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || i == last && n == 0 {
				return errors.Join(err, sql.ErrNoRows)
			}
		}
		return nil
	})
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sqlite: %s: %w", op, err)
	}
	return true, nil
}

func (s *Store) CloseHome(ctx context.Context, c meta.HomeClose, e meta.AuditEntry) error {
	now := micros()
	if done, err := s.unit(ctx, "close home", 0, sqlcore.CloseStmts(c, e, now)); err != nil || done {
		return err
	}
	var moves string
	var held, idle bool
	h, err := sqlcore.ScanState(now, s.db.QueryRowContext(ctx, sqlcore.CloseLost, c.Repo, c.Kid, c.Token, now).Scan, &moves, &held, &idle)
	if err != nil {
		return fmt.Errorf("sqlite: read close: %w", err)
	}
	return sqlcore.CloseRefused(h, c, moves, held, idle)
}

func (s *Store) homeState(ctx context.Context, repo string) (h sqlcore.HomeState, r meta.RefRules, generation int64, err error) {
	var protected, fixed string
	h, err = sqlcore.ScanState(micros(), s.db.QueryRowContext(ctx, sqlcore.ReadHomeState, repo).Scan, &protected, &fixed, &generation)
	if err == nil {
		r, err = sqlcore.DecodeRefRules(protected, fixed)
	}
	if err != nil {
		err = fmt.Errorf("sqlite: read home state: %w", err)
	}
	return h, r, generation, err
}

func (s *Store) storedRefs(ctx context.Context, repo string) ([]meta.Ref, error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.StoredRefs, repo, "", -1)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list stored refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Ref
	for rows.Next() {
		var r meta.Ref
		if err := rows.Scan(&r.Name, &r.Commit, &r.Generation); err != nil {
			return nil, fmt.Errorf("sqlite: list stored refs: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list stored refs: %w", err)
	}
	return out, nil
}

func (s *Store) ClosedHome(ctx context.Context, repo, kid string) (meta.ClosedHome, error) {
	return s.lastHome(ctx, repo, func(h sqlcore.HomeState) error { return h.Closed(kid) })
}

func (s *Store) OpeningHome(ctx context.Context, repo, homeID string) (meta.ClosedHome, error) {
	return s.lastHome(ctx, repo, func(h sqlcore.HomeState) error { return h.Opens(homeID) })
}

func (s *Store) lastHome(ctx context.Context, repo string, may func(sqlcore.HomeState) error) (meta.ClosedHome, error) {
	return sqlcore.ReadClosed(may, func() (sqlcore.HomeState, meta.RefRules, int64, error) { return s.homeState(ctx, repo) },
		func() ([]meta.Ref, error) { return s.storedRefs(ctx, repo) })
}

func (s *Store) OpenPermit(ctx context.Context, repo, kid string) (string, string, error) {
	h, _, _, err := s.homeState(ctx, repo)
	if err == nil {
		err = h.Receives(kid)
	}
	return h.Home, h.ID, err
}

func (s *Store) PermitOpen(ctx context.Context, p meta.HomePermit, e meta.AuditEntry) error {
	now := micros()
	if done, err := s.unit(ctx, "permit open", 1, sqlcore.PermitStmts(p, e, now)); err != nil || done {
		return err
	}
	h, _, _, err := s.homeState(ctx, p.Repo)
	return sqlcore.Refused(err, h.Permits(p), meta.ErrHomeChanged)
}

func (s *Store) FinishOpen(ctx context.Context, repo, homeID string) error {
	if done, err := s.unit(ctx, "finish open", 0, []sqlcore.Stmt{{SQL: sqlcore.FinishOpen, Args: []any{repo, homeID}}}); err != nil || done {
		return err
	}
	h, _, _, err := s.homeState(ctx, repo)
	return sqlcore.Refused(err, h.Finished(homeID), nil)
}

func (s *Store) RekeyClosed(ctx context.Context, k meta.HomeRekey, e meta.AuditEntry) error {
	a := e.Actor
	done, err := s.unit(ctx, "rekey closed home", 1, []sqlcore.Stmt{
		{SQL: sqlcore.RekeyAudit, Args: []any{e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID, k.HomeID, k.Kid, k.Home}},
		{SQL: sqlcore.RekeyClosed, Args: []any{k.Repo, k.Kid, k.Next, k.Home, k.HomeID}},
	})
	if err != nil || done {
		return err
	}
	h, _, _, err := s.homeState(ctx, k.Repo)
	return sqlcore.Refused(err, h.Rekeys(k), meta.ErrClosedToOther)
}

func (s *Store) MarkHome(ctx context.Context, repo, homeID string) (string, error) {
	mark := meta.NewHomeMark()
	if done, err := s.unit(ctx, "mark home", 0, []sqlcore.Stmt{{SQL: sqlcore.MarkHome, Args: []any{repo, homeID, mark}}}); err != nil || done {
		return mark, err
	}
	h, _, _, err := s.homeState(ctx, repo)
	return "", sqlcore.Refused(err, h.Marks(homeID), meta.ErrHomeChanged)
}

func (s *Store) OpenHome(ctx context.Context, o meta.HomeOpen, e meta.AuditEntry) error {
	stored, err := s.storedRefs(ctx, o.Repo)
	if err != nil {
		return err
	}
	stmts := sqlcore.OpenStmts(o, stored, e, micros())
	if done, err := s.unit(ctx, "open home", len(stmts)-1, stmts); err != nil || done {
		return err
	}
	h, _, _, err := s.homeState(ctx, o.Repo)
	if err == nil && h.Opened(o) {
		return nil
	}
	return sqlcore.Refused(err, h.Away(o), meta.ErrMarkOver)
}

func (s *Store) ProvenCommits(ctx context.Context, repo string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.ProvenCommits, repo, "", -1)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list proven commits: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var commit string
		if err := rows.Scan(&commit); err != nil {
			return nil, fmt.Errorf("sqlite: list proven commits: %w", err)
		}
		out = append(out, commit)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list proven commits: %w", err)
	}
	return out, nil
}

func (s *Store) AddProven(ctx context.Context, repo string, commits []string) error {
	list, err := json.Marshal(append([]string{}, commits...))
	if err != nil {
		return fmt.Errorf("sqlite: add proven commits: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, sqlcore.AddProven, repo, string(list)); err != nil {
		return fmt.Errorf("sqlite: add proven commits: %w", err)
	}
	h, _, _, err := s.homeState(ctx, repo)
	return sqlcore.Refused(err, h.Proves(), nil)
}
