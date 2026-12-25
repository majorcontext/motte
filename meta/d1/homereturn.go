package d1

import (
	"context"
	"encoding/json"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// unit runs stmts in one batch and reports whether the one at last changed a row. Each of the others must change none
// when that one does not.
func (s *Store) unit(ctx context.Context, op string, last int, stmts []sqlcore.Stmt) (bool, error) {
	batch := make([]Stmt, len(stmts))
	for i, st := range stmts {
		batch[i] = Q(st.SQL, st.Args...)
	}
	res, err := s.write(ctx, op, batch...)
	return err == nil && res[last].Changes > 0, err
}

func (s *Store) CloseHome(ctx context.Context, c meta.HomeClose, e meta.AuditEntry) error {
	now := micros()
	if done, err := s.unit(ctx, "close home", 0, sqlcore.CloseStmts(c, e, now)); err != nil || done {
		return err
	}
	var moves string
	var held, idle bool
	h, err := sqlcore.ScanState(now, func(into ...any) error {
		return s.readOne(ctx, "read close", into, sqlcore.CloseLost, c.Repo, c.Kid, c.Token, now)
	}, &moves, &held, &idle)
	if err != nil {
		return err
	}
	return sqlcore.CloseRefused(h, c, moves, held, idle)
}

func (s *Store) homeState(ctx context.Context, repo string) (h sqlcore.HomeState, r meta.RefRules, generation int64, err error) {
	var protected, fixed string
	h, err = sqlcore.ScanState(micros(), func(into ...any) error {
		return s.readOne(ctx, "read home state", into, sqlcore.ReadHomeState, repo)
	}, &protected, &fixed, &generation)
	if err == nil {
		r, err = sqlcore.DecodeRefRules(protected, fixed)
	}
	return h, r, generation, err
}

func (s *Store) storedRefs(ctx context.Context, repo string) ([]meta.Ref, error) {
	var out []meta.Ref
	after, n := "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list stored refs", sqlcore.StoredRefs, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var r meta.Ref
			if err := row.Scan(&r.Name, &r.Commit, &r.Generation); err != nil {
				return nil, fmt.Errorf("d1: list stored refs: %w", err)
			}
			out, after = append(out, r), r.Name
		}
		if len(rows) < n {
			return out, nil
		}
	}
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
	res, err := s.write(ctx, "rekey closed home", auditStmt(sqlcore.RekeyAudit, e, k.HomeID, k.Kid, k.Home), Q(sqlcore.RekeyClosed, k.Repo, k.Kid, k.Next, k.Home, k.HomeID))
	if err != nil || res[1].Changes > 0 {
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

func (s *Store) ProvenCommits(ctx context.Context, repo string) (out []string, err error) {
	after, n := "", s.page(5000)
	for {
		rows, err := s.read(ctx, "list proven commits", sqlcore.ProvenCommits, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if err := row.Scan(&after); err != nil {
				return nil, fmt.Errorf("d1: list proven commits: %w", err)
			}
			out = append(out, after)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) AddProven(ctx context.Context, repo string, commits []string) error {
	list, err := json.Marshal(append([]string{}, commits...))
	if err != nil {
		return fmt.Errorf("d1: add proven commits: %w", err)
	}
	if _, err := s.write(ctx, "add proven commits", Q(sqlcore.AddProven, repo, string(list))); err != nil {
		return err
	}
	h, _, _, err := s.homeState(ctx, repo)
	return sqlcore.Refused(err, h.Proves(), nil)
}
