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
	var h sqlcore.HomeState
	var moves string
	var held, idle bool
	if err := s.readOne(ctx, "read close", []any{&h.Deleted, &h.Found, &h.Home, &h.Kid, &h.ID, &moves, &held, &idle}, sqlcore.CloseLost, c.Repo, c.Kid, c.Token, now); err != nil {
		return err
	}
	return sqlcore.CloseRefused(h, c, moves, held, idle)
}

func (s *Store) homeState(ctx context.Context, repo string) (h sqlcore.HomeState, r meta.RefRules, generation int64, err error) {
	var protected, fixed string
	err = s.readOne(ctx, "read home state", []any{&h.Deleted, &h.Found, &h.Home, &h.Kid, &h.ID, &protected, &fixed, &generation}, sqlcore.ReadHomeState, repo)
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
	return sqlcore.ReadClosed(kid, func() (sqlcore.HomeState, meta.RefRules, int64, error) { return s.homeState(ctx, repo) },
		func() ([]meta.Ref, error) { return s.storedRefs(ctx, repo) })
}

func (s *Store) RekeyClosed(ctx context.Context, k meta.HomeRekey, e meta.AuditEntry) error {
	res, err := s.write(ctx, "rekey closed home", auditStmt(sqlcore.RekeyAudit, e, k.HomeID, k.Kid, k.Home), Q(sqlcore.RekeyClosed, k.Repo, k.Kid, k.Next, k.Home, k.HomeID))
	if err != nil || res[1].Changes > 0 {
		return err
	}
	h, _, _, err := s.homeState(ctx, k.Repo)
	return sqlcore.Refused(err, h.Rekeys(k), meta.ErrClosedToOther)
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
	return sqlcore.Refused(err, h.Away(o), meta.ErrHomeHere)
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
	res, err := s.write(ctx, "add proven commits", Q(sqlcore.AddProven, repo, string(list)), Q(sqlcore.ReadHomeRef, repo, ""))
	if err != nil {
		return err
	}
	var none, id string
	var homed bool
	if err := scanFirst(res[1].Rows, "add proven commits", []any{&none, &homed, &id}); err != nil || homed {
		return err
	}
	return s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
}
