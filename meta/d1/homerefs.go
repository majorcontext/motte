package d1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo, homeID string, g meta.HomeGuards, e meta.AuditEntry) error {
	res, err := s.write(ctx, "set home guards", Q(sqlcore.SetHomeGuards, repo, sqlcore.EncodeGuards(&g), homeID),
		auditStmt(sqlcore.HomeGuardsAudit, e, homeID))
	if refused := (*StatementError)(nil); errors.As(err, &refused) && strings.Contains(refused.Message, sqlcore.ClosedWithoutGuards) {
		return meta.ErrHomeClosed
	}
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		h, _, _, err := s.homeState(ctx, repo)
		return sqlcore.Refused(err, h.Guarded(homeID), meta.ErrHomeChanged)
	}
	return nil
}

// HomeRefs lists in pages by name.
func (s *Store) HomeRefs(ctx context.Context, repo string) (map[string]string, error) {
	out := map[string]string{}
	after, n := "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list home refs", sqlcore.HomeRefs, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var commit string
			if err := row.Scan(&after, &commit); err != nil {
				return nil, fmt.Errorf("d1: list home refs: %w", err)
			}
			out[after] = commit
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) HomeRef(ctx context.Context, repo, name string) (commit string, err error) {
	var homed bool
	var id string
	err = s.readOne(ctx, "read home ref", []any{&commit, &homed, &id}, sqlcore.ReadHomeRef, repo, name)
	return commit, err
}

func (s *Store) AddHomeRefs(ctx context.Context, repo, homeID string, commits map[string]string) (int, error) {
	list, err := json.Marshal(commits)
	if err != nil {
		return 0, fmt.Errorf("d1: add home refs: %w", err)
	}
	res, err := s.write(ctx, "add home refs", Q(sqlcore.AddHomeRefs, repo, string(list), homeID), Q(sqlcore.ReadHomeRef, repo, ""))
	if err != nil {
		return 0, err
	}
	if _, err := s.homedAs(ctx, "add home refs", repo, homeID, res[1].Rows); err != nil {
		return 0, err
	}
	return int(res[0].Changes), nil
}

// homedAs reads the answer of ReadHomeRef: the accepted commit, and an error when the repo has no home elsewhere with homeID.
func (s *Store) homedAs(ctx context.Context, op, repo, homeID string, rows []Row) (commit string, err error) {
	var homed bool
	var id string
	if err := scanFirst(rows, op, []any{&commit, &homed, &id}); err != nil {
		return "", err
	}
	err = sqlcore.Homed(homed, id, homeID)
	if errors.Is(err, meta.ErrNotFound) {
		err = s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
	}
	return commit, err
}

func (s *Store) MoveHomeRef(ctx context.Context, m meta.HomeRefMove, e *meta.AuditEntry) error {
	stmts := []Stmt{Q(sqlcore.MoveHomeRef, m.Repo, m.Name, m.Old, m.Commit, sqlcore.EncodeGuards(m.Under), m.HomeID), Q(sqlcore.ReadHomeRef, m.Repo, m.Name)}
	if e != nil {
		stmts = append([]Stmt{auditStmt(sqlcore.HomeRefAudit, *e, m.HomeID, m.Old, sqlcore.EncodeGuards(m.Under))}, stmts...)
	}
	res, err := s.write(ctx, "move home ref", stmts...)
	if err != nil {
		return err
	}
	move, read := res[len(res)-2], res[len(res)-1]
	if move.Changes > 0 {
		return nil
	}
	current, err := s.homedAs(ctx, "move home ref", m.Repo, m.HomeID, read.Rows)
	if err != nil {
		return err
	}
	return &meta.HomeRefConflict{Current: current}
}

func auditStmt(insert string, e meta.AuditEntry, more ...any) Stmt {
	a := e.Actor
	return Q(insert, append([]any{e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}, more...)...)
}
