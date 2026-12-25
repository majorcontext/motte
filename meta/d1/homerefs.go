package d1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo, homeID string, g meta.HomeGuards, e meta.AuditEntry) error {
	res, err := s.write(ctx, "set home guards", Q(sqlcore.SetHomeGuards, repo, sqlcore.EncodeGuards(&g), homeID),
		auditStmt(sqlcore.HomeGuardsAudit, e, homeID), Q(sqlcore.EndMark, repo))
	if refused := (*StatementError)(nil); errors.As(err, &refused) {
		if why := sqlcore.GuardsRefused(refused.Message); why != nil {
			return why
		}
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
	res, err := s.write(ctx, "add home refs", Q(sqlcore.AddHomeRefs, repo, string(list), homeID), Q(sqlcore.ReadHomeRef, repo, ""), Q(sqlcore.EndMark, repo))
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

func (s *Store) MoveHomeRef(ctx context.Context, m meta.HomeRefMove) error {
	res, err := s.write(ctx, "move home ref", Q(sqlcore.MoveHomeRef, m.Repo, m.Name, m.Old, m.Commit, sqlcore.EncodeGuards(m.Under), m.HomeID), Q(sqlcore.ReadHomeRef, m.Repo, m.Name), Q(sqlcore.EndMark, m.Repo))
	if err != nil || res[0].Changes > 0 {
		return err
	}
	current, err := s.homedAs(ctx, "move home ref", m.Repo, m.HomeID, res[1].Rows)
	if err != nil {
		return err
	}
	return &meta.HomeRefConflict{Current: current}
}

func (s *Store) AcceptHomeRef(ctx context.Context, m meta.HomeRefMove, e meta.AuditEntry) error {
	if done, err := s.unit(ctx, "accept home ref", 1, sqlcore.AcceptStmts(m, e, micros())); err != nil || done {
		return err
	}
	var current string
	if err := s.readOne(ctx, "read accepted commit", []any{&current}, sqlcore.ReadAccepted, m.Repo, m.Name); err != nil {
		return err
	}
	h, _, _, err := s.homeState(ctx, m.Repo)
	return sqlcore.AcceptRefused(err, h, m, current)
}

func (s *Store) ReplacedRefs(ctx context.Context, repo string) (out []meta.ReplacedRef, err error) {
	var last meta.ReplacedRef
	for n := s.page(2000); ; {
		rows, err := s.read(ctx, "list replaced refs", sqlcore.ReplacedRefs, repo, last.Kind, last.Name, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if last, err = sqlcore.ScanReplaced(row.Scan); err != nil {
				return nil, fmt.Errorf("d1: list replaced refs: %w", err)
			}
			out = append(out, last)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func auditStmt(insert string, e meta.AuditEntry, more ...any) Stmt {
	a := e.Actor
	return Q(insert, append([]any{e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}, more...)...)
}

func (s *Store) HomeTips(ctx context.Context, repo string, names ...string) (tips []meta.HomeTip, err error) {
	after, n := "", s.page(2000)
	for {
		sql, args := sqlcore.HomeTips, []any{repo, after, n}
		if len(names) > 0 {
			list, err := json.Marshal(names)
			if err != nil {
				return nil, fmt.Errorf("d1: list home tips: %w", err)
			}
			sql, args = sqlcore.HomeTipsNamed, []any{repo, string(list)}
		}
		rows, err := s.read(ctx, "list home tips", sql, args...)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			t, err := sqlcore.ScanTip(row.Scan)
			if err != nil {
				return nil, fmt.Errorf("d1: list home tips: %w", err)
			}
			tips, after = append(tips, t), t.Name
		}
		if len(names) > 0 || len(rows) < n {
			return tips, nil
		}
	}
}

func (s *Store) AddHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "add home tips", sqlcore.AddHomeTips, repo, homeID, tips)
}

func (s *Store) EndHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "end home tips", sqlcore.EndHomeTips, repo, homeID, tips)
}

func (s *Store) writeTips(ctx context.Context, op, sql, repo, homeID string, tips []meta.HomeTip) error {
	res, err := s.write(ctx, op, Q(sql, repo, sqlcore.EncodeTips(tips), homeID, micros()), Q(sqlcore.ReadHomeRef, repo, ""))
	if err != nil {
		return err
	}
	_, err = s.homedAs(ctx, op, repo, homeID, res[1].Rows)
	return err
}
