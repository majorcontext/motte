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

func (s *Store) SetHomeGuards(ctx context.Context, repo string, g meta.HomeGuards, e meta.AuditEntry) error {
	res, err := s.write(ctx, "set home guards", Q(sqlcore.SetHomeGuards, repo, sqlcore.EncodeGuards(&g)),
		auditStmt(sqlcore.HomeGuardsAudit, e))
	if refused := (*StatementError)(nil); errors.As(err, &refused) && strings.Contains(refused.Message, sqlcore.ClosedWithoutGuards) {
		return meta.ErrHomeClosed
	}
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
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
	err = s.readOne(ctx, "read home ref", []any{&commit, &homed}, sqlcore.ReadHomeRef, repo, name)
	return commit, err
}

func (s *Store) AddHomeRefs(ctx context.Context, repo string, commits map[string]string) (int, error) {
	list, err := json.Marshal(commits)
	if err != nil {
		return 0, fmt.Errorf("d1: add home refs: %w", err)
	}
	res, err := s.write(ctx, "add home refs", Q(sqlcore.AddHomeRefs, repo, string(list)), Q(sqlcore.ReadHomeRef, repo, ""))
	if err != nil {
		return 0, err
	}
	var none string
	var homed bool
	if err := scanFirst(res[1].Rows, "add home refs", []any{&none, &homed}); err != nil {
		return 0, err
	}
	if !homed {
		return 0, s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
	}
	return int(res[0].Changes), nil
}

func (s *Store) MoveHomeRef(ctx context.Context, repo, name, old, commit string, under *meta.HomeGuards, e *meta.AuditEntry) error {
	stmts := []Stmt{Q(sqlcore.MoveHomeRef, repo, name, old, commit, sqlcore.EncodeGuards(under)), Q(sqlcore.ReadHomeRef, repo, name)}
	if e != nil {
		stmts = append([]Stmt{auditStmt(sqlcore.HomeRefAudit, *e, old, sqlcore.EncodeGuards(under))}, stmts...)
	}
	res, err := s.write(ctx, "move home ref", stmts...)
	if err != nil {
		return err
	}
	move, read := res[len(res)-2], res[len(res)-1]
	if move.Changes > 0 {
		return nil
	}
	var current string
	var homed bool
	if err := scanFirst(read.Rows, "move home ref", []any{&current, &homed}); err != nil {
		return err
	}
	if !homed {
		return s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
	}
	return &meta.HomeRefConflict{Current: current}
}

func auditStmt(insert string, e meta.AuditEntry, more ...any) Stmt {
	a := e.Actor
	return Q(insert, append([]any{e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}, more...)...)
}
