package d1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	r := meta.Ref{Name: name}
	var home string
	switch err := s.readOne(ctx, "read ref", []any{&r.Commit, &r.Generation, &home}, sqlcore.RefQuery, repo, name); {
	case err != nil:
		return meta.Ref{}, err
	case home != "":
		return meta.Ref{}, &meta.HomeElsewhere{Home: home}
	case r.Generation == 0:
		return meta.Ref{}, meta.ErrNotFound
	}
	return r, nil
}

// Refs lists in pages by name.
func (s *Store) Refs(ctx context.Context, repo string) ([]meta.Ref, error) {
	var out []meta.Ref
	after, n := "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list refs", sqlcore.RefsQuery+` ORDER BY name LIMIT ?3`, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var r meta.Ref
			var home string
			if err := row.Scan(&r.Name, &r.Commit, &r.Generation, &home); err != nil {
				return nil, fmt.Errorf("d1: list refs: %w", err)
			}
			if home != "" {
				return nil, &meta.HomeElsewhere{Home: home}
			}
			after = r.Name
			out = append(out, r)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

// writer is the guard condition of a ref write and the kind of its event. A merge write has no workspace.
type writer struct {
	fence func(placement string) string
	kind  string
}

var (
	nodeWriter = writer{fence: func(placement string) string {
		return sqlcore.FenceHolds(placement) + ` AND ` + sqlcore.HomeOf("?3") + ` IS NULL`
	}, kind: meta.WriterNode}
	mergeWriter = writer{fence: func(string) string { return sqlcore.OwnsRefs("?3") }, kind: meta.WriterMerge}
)

// creates is the condition of a write of a ref of the repo ?3 at the time in the parameter now, under the placement in its parameter, and moves of one that
// moves or deletes the ref ?4.
func (w writer) creates(now, placement string) string {
	return w.fence(placement) + ` AND ` + sqlcore.NotHeld("?3", now)
}
func (w writer) moves(now, placement string) string {
	return w.creates(now, placement) + ` AND ` + sqlcore.NotFixed("?3", "?4")
}

func (w writer) as(kind string) writer {
	w.kind = kind
	return w
}

func (s *Store) SwapRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64, sha string) (meta.Ref, error) {
	return s.swapRef(ctx, nodeWriter, ws, epoch, repo, name, expect, sha, meta.Numbering{}, nil)
}

func (s *Store) MergeRef(ctx context.Context, repo, name string, expect int64, sha string) (meta.Ref, error) {
	return s.swapRef(ctx, mergeWriter, "", 0, repo, name, expect, sha, meta.Numbering{}, nil)
}

func (s *Store) MergeRefNumbered(ctx context.Context, repo, name string, expect int64, sha, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	return s.swapRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, sha, num, actor)
}

func (s *Store) DeleteRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64) error {
	return s.deleteRef(ctx, nodeWriter, ws, epoch, repo, name, expect, nil)
}

func (s *Store) MergeDeleteRef(ctx context.Context, repo, name string, expect int64, kind string, actor *meta.Actor) error {
	return s.deleteRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, actor)
}

const insertEvent = `INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at) `

// swapRef is one batch. A batch rolls back on an error and never on a statement that changed no row, so the event
// insert and the ref write carry the same condition and the generation and event number of a lost write are the only
// effect of it. The last statement returns the generation when it changed the ref.
func (s *Store) swapRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, sha string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	part := meta.Partition(repo, name)
	now := micros()
	args := []any{ws, epoch, repo, name, sha, expect, now, w.kind, part, int64(s.at.Placement)}
	stmts := []Stmt{Q(sqlcore.BumpGeneration)}
	if expect == 0 {
		stmts = append(stmts, Q(insertEvent+`
			SELECT ?9, `+sqlcore.NextSeq("?9")+`, ?3, ?4, '', ?5, `+sqlcore.NextGeneration+`, ?8, ?7
			WHERE `+w.creates("?7", "?10")+` AND NOT EXISTS (SELECT 1 FROM refs WHERE repo = ?3 AND name = ?4)`, args...))
		if actor != nil {
			stmts = append(stmts, refAuditStmt(part, now, meta.SwapAudit(repo, name, expect, *actor)))
		}
		stmts = append(stmts, Q(sqlcore.BumpSeq, part),
			Q(`INSERT INTO refs (repo, name, commit_sha, generation, updated_at)
				SELECT ?3, ?4, ?5, `+sqlcore.NextGeneration+`, ?7 WHERE `+w.creates("?7", "?10")+`
				ON CONFLICT (repo, name) DO NOTHING
				RETURNING generation`, args...))
	} else {
		stmts = append(stmts, Q(insertEvent+`
			SELECT ?9, `+sqlcore.NextSeq("?9")+`, ?3, ?4, commit_sha, ?5, `+sqlcore.NextGeneration+`, ?8, ?7
			FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?6 AND `+w.moves("?7", "?10"), args...))
		if actor != nil {
			stmts = append(stmts, refAuditStmt(part, now, meta.SwapAudit(repo, name, expect, *actor)))
		}
		stmts = append(stmts, Q(sqlcore.BumpSeq, part),
			Q(`UPDATE refs SET commit_sha = ?5, generation = `+sqlcore.NextGeneration+`, updated_at = ?7
				WHERE repo = ?3 AND name = ?4 AND generation = ?6 AND `+w.moves("?7", "?10")+`
				RETURNING generation`, args...))
	}
	stmts = append(stmts[:len(stmts)-1:len(stmts)-1], append(positionStmts(part, repo, name, sha, num), stmts[len(stmts)-1])...)
	res, err := s.write(ctx, "swap ref", stmts...)
	if err != nil {
		return meta.Ref{}, err
	}
	var generation int64
	if err := scanFirst(res[len(res)-1].Rows, "swap ref", []any{&generation}); err == nil {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: sha, Generation: generation}, repo, num), nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return meta.Ref{}, err
	}
	return meta.Ref{}, s.refsLostOr(ctx, repo, sqlcore.MovedRef(expect == 0, name), now, func() error {
		return sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
	})
}

func (s *Store) deleteRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, actor *meta.Actor) error {
	part := meta.Partition(repo, name)
	now := micros()
	args := []any{ws, epoch, repo, name, expect, now, w.kind, part, int64(s.at.Placement)}
	exists := `EXISTS (SELECT 1 FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?5 AND ` + w.moves("?6", "?9") + `)`
	stmts := append([]Stmt{
		Q(insertEvent+`
			SELECT ?8, `+sqlcore.NextSeq("?8")+`, ?3, ?4, commit_sha, '', ?5, ?7, ?6
			FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?5 AND `+w.moves("?6", "?9"), args...),
	}, dropLandMeta(`repo = ?3 AND ref = ?4 AND `+exists, args...)...)
	bump := Q(sqlcore.BumpSeq, part)
	if actor != nil {
		stmts = append(stmts[:1], append([]Stmt{refAuditStmt(part, now, meta.DeleteAudit(repo, name, *actor)), bump}, stmts[1:]...)...)
	} else {
		stmts = append(stmts[:1], append([]Stmt{bump}, stmts[1:]...)...)
	}
	stmts = append(stmts, Q(`DELETE FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?5 AND `+w.moves("?6", "?9"), args...))
	res, err := s.write(ctx, "delete ref", stmts...)
	if err != nil {
		return err
	}
	if res[len(res)-1].Changes == 0 {
		return s.refsLostOr(ctx, repo, name, now, func() error {
			return sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
		})
	}
	return nil
}

// dropLandMeta removes the land log, head and lease rows that match where, for a ref that the same batch deletes. It runs
// before the delete and where carries the condition of the delete, so a delete that loses leaves the rows, and the lease
// of a leader, alone.
func dropLandMeta(where string, args ...any) []Stmt {
	var out []Stmt
	for _, table := range sqlcore.RefTables {
		out = append(out, Q(`DELETE FROM `+table+` WHERE `+where, args...))
	}
	return out
}

// UpdateRef compares on the commit of the ref instead of its generation. Its event insert has the condition of the
// write and runs first, as in swapRef.
func (s *Store) UpdateRef(ctx context.Context, repo, name, old, new, kind string, actor *meta.Actor) (meta.Ref, error) {
	return s.UpdateRefNumbered(ctx, repo, name, old, new, kind, meta.Numbering{}, actor)
}

func (s *Store) UpdateRefNumbered(ctx context.Context, repo, name, old, new, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	part := meta.Partition(repo, name)
	now := micros()
	args := []any{repo, name, old, new, now, kind, part}
	seq := sqlcore.NextSeq("?7")
	alive := sqlcore.OwnsRefs("?1") + ` AND ` + sqlcore.NotHeld("?1", "?5")
	moves := sqlcore.MovesRef("?1", "?2") + ` AND ` + sqlcore.NotHeld("?1", "?5")
	var event, write string
	switch {
	case new == "":
		event = insertEvent + `SELECT ?7, ` + seq + `, ?1, ?2, ?3, '', generation, ?6, ?5 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves
		write = `DELETE FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves + ` RETURNING generation`
	case old == "":
		event = insertEvent + `SELECT ?7, ` + seq + `, ?1, ?2, '', ?4, ` + sqlcore.NextGeneration + `, ?6, ?5 WHERE NOT EXISTS (SELECT 1 FROM refs WHERE repo = ?1 AND name = ?2) AND ` + alive
		write = `INSERT INTO refs (repo, name, commit_sha, generation, updated_at) SELECT ?1, ?2, ?4, ` + sqlcore.NextGeneration + `, ?5 WHERE ` + alive + `
			ON CONFLICT (repo, name) DO NOTHING RETURNING generation`
	default:
		event = insertEvent + `SELECT ?7, ` + seq + `, ?1, ?2, ?3, ?4, ` + sqlcore.NextGeneration + `, ?6, ?5 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves
		write = `UPDATE refs SET commit_sha = ?4, generation = ` + sqlcore.NextGeneration + `, updated_at = ?5
			WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves + ` RETURNING generation`
	}
	stmts := []Stmt{Q(sqlcore.BumpGeneration), Q(event, args...)}
	if actor != nil {
		stmts = append(stmts, refAuditStmt(part, now, meta.RefAudit(repo, name, old, new, *actor)))
	}
	stmts = append(stmts, Q(sqlcore.BumpSeq, part))
	if new == "" {
		stmts = append(stmts, dropLandMeta(`repo = ?1 AND ref = ?2 AND EXISTS (SELECT 1 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3) AND `+moves, args...)...)
	}
	stmts = append(stmts, Q(write, args...))
	if new != "" {
		stmts = append(stmts[:len(stmts)-1:len(stmts)-1], append(positionStmts(part, repo, name, new, num), stmts[len(stmts)-1])...)
	}
	res, err := s.write(ctx, "update ref", stmts...)
	if err != nil {
		return meta.Ref{}, err
	}
	var generation int64
	if err := scanFirst(res[len(res)-1].Rows, "update ref", []any{&generation}); err == nil {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: new, Generation: generation}, repo, num), nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return meta.Ref{}, err
	}
	return meta.Ref{}, s.refsLostOr(ctx, repo, sqlcore.MovedRef(old == "", name), now, func() error { return sqlcore.RefConflict(ctx, s.probe(), repo, name) })
}

// refAuditStmt stores the audit entry of a ref write, only when the event insert just before it changed a row.
func refAuditStmt(part int, now any, e meta.AuditEntry) Stmt {
	a := e.Actor
	return Q(sqlcore.RefAuditInsert, part, e.ID, now, e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID)
}
