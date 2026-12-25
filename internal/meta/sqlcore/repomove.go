package sqlcore

import (
	"bytes"
	"encoding/json"
	"time"

	"go.majorcontext.com/motte/meta"
)

// NotHeld holds when no move holds the refs of the repo that repo names at the time in now.
func NotHeld(repo, now string) string {
	return `NOT EXISTS (SELECT 1 FROM repo_moves WHERE repo = ` + repo + ` AND hold_until > ` + now + `)`
}

const switchRefs = `SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]') FROM json_each(?5)`

var (
	// Held reads whether a move holds the refs of the repo ?1 at the time ?2.
	Held = `SELECT NOT ` + NotHeld("?1", "?2")

	// StartMove records a move of the repo ?1 to the home ?2 at the time ?3, with the key ?4 and the closed ID ?5, or empty ones.
	StartMove = `INSERT INTO repo_moves (repo, home, started_at, kid, closed_id) SELECT ?1, ?2, ?3, NULLIF(?4, ''), NULLIF(?5, '') FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND ` + OwnsRefs("?1") + ` ON CONFLICT (repo) DO NOTHING`

	// ReadMove reads the move of the repo ?1.
	ReadMove = `SELECT home, COALESCE(kid, ''), COALESCE(closed_id, ''), started_at, COALESCE(hold_until, 0), COALESCE(step_until, 0) FROM repo_moves WHERE repo = ?1`

	// HoldMove gives the run ?2 the hold of the move of the repo ?1 until ?3, at the time ?4. A hold that does not end at
	// once needs that SwitchBytes is at most ?5.
	HoldMove = `UPDATE repo_moves SET hold_token = ?2, hold_until = ?3 WHERE repo = ?1 AND (hold_token = ?2 OR COALESCE(hold_until, 0) <= ?4) AND (?3 <= ?4 OR (` + SwitchBytes + `) <= ?5) AND ` + OwnsRefs("?1")

	// TakeMove gives the move of the repo ?1 to the step ?2 at the time ?3, until ?4.
	TakeMove = `UPDATE repo_moves SET step = ?2, step_until = ?4 WHERE repo = ?1 AND COALESCE(step_until, 0) <= ?3 AND ` + OwnsRefs("?1")

	hasStep = `EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1 AND step = ?2 AND step_until > ?3) AND ` + OwnsRefs("?1")

	// KeepStep makes ?4 the end of the step ?2, which has the move of the repo ?1 at the time ?3. An end of 0 frees it.
	KeepStep = `UPDATE repo_moves SET step_until = ?4 WHERE repo = ?1 AND ` + hasStep

	// ForgetMovedRefs removes the refs of the move of the repo ?1 that the step ?2 has at the time ?3.
	ForgetMovedRefs = `DELETE FROM repo_move_refs WHERE repo = ?1 AND ` + hasStep

	// AbandonMove removes the move of the repo ?1 that the step ?2 has at the time ?3.
	AbandonMove = `DELETE FROM repo_moves WHERE repo = ?1 AND ` + hasStep

	// SwitchBytes bounds the size of the list of the refs of the repo ?1 in a switch: 80 bytes for each ref beside its
	// name, whose text takes at most two bytes of JSON for one.
	SwitchBytes = `SELECT COALESCE(SUM(80 + 2 * length(CAST(name AS BLOB))), 0) FROM refs WHERE repo = ?1`

	// MovedRefs lists the refs of the move of the repo ?1 after the name ?2, at most ?3 of them.
	MovedRefs = `SELECT name, commit_sha, next_sha IS NOT NULL, COALESCE(next_sha, '') FROM repo_move_refs WHERE repo = ?1 AND name > ?2 ORDER BY name LIMIT ?3`

	// PutMovedRefs stores the list ?4 of EncodeMovedRefs for the move of the repo ?1 that the step ?2 has at the time ?3.
	PutMovedRefs = `INSERT INTO repo_move_refs (repo, name, commit_sha, next_sha) SELECT ?1, json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]') FROM json_each(?4)
		WHERE ` + hasStep + `
		ON CONFLICT (repo, name) DO UPDATE SET commit_sha = excluded.commit_sha, next_sha = excluded.next_sha`

	switchHeld = func(closed string) string {
		return `EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1 AND home = ?2 AND kid IS NULL AND COALESCE(closed_id, '') = ` + closed + ` AND hold_token = ?3 AND hold_until > ?4)`
	}
	switchStep = `EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1 AND step = ?9 AND step_until > ?10)`
	switchIdle = `NOT EXISTS (SELECT 1 FROM land_queue WHERE repo = ?1 AND state <> 'done')`
	switchRule = `COALESCE((SELECT patterns FROM protected_refs WHERE repo = ?1), '[]') = ?7 AND COALESCE((SELECT fixed FROM protected_refs WHERE repo = ?1), '[]') = ?8`
	switches   = OwnsRefs("?1") + ` AND ` + switchStep + ` AND ` + switchHeld("?14") + ` AND ` + switchIdle + ` AND ` + homeIDIs("?1", "?11") + ` AND ` + switchRule + ` AND ` + switchSame
	switchSame = `NOT EXISTS (SELECT name, commit_sha, generation FROM refs WHERE repo = ?1 EXCEPT ` + switchRefs + `)
		AND NOT EXISTS (` + switchRefs + ` EXCEPT SELECT name, commit_sha, generation FROM refs WHERE repo = ?1)`

	// SwitchLost reads the home of the repo ?1, and whether a switch to ?2 with the token ?3 at the time ?4 has its step
	// ?5 at the time ?6, its hold and no open land, and whether the home ID is ?7. ?8 is the closed ID.
	SwitchLost = `SELECT NOT ` + NotDeleted("?1") + `, COALESCE(` + HomeOf("?1") + `, ''), EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1 AND step = ?5 AND step_until > ?6), ` + switchHeld("?8") + `, ` + switchIdle + `, ` + homeIDIs("?1", "?7")
)

// SwitchStmts are the statements of the unit of a switch at the time now. The first one sets the home, and it changes no
// row when the switch is lost. The others hold only after it: no other unit leaves a repository with a move and a home.
func SwitchStmts(w meta.HomeSwitch, e meta.AuditEntry, now int64) []Stmt {
	refs := make([][3]any, len(w.Refs))
	for i, r := range w.Refs {
		refs[i] = [3]any{r.Name, r.Commit, r.Generation}
	}
	accepted := w.Accepted
	if accepted == nil {
		accepted = map[string]string{}
	}
	switched := HomeOf("?1") + ` = ?2 AND EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1)`
	a := e.Actor
	return []Stmt{
		{`UPDATE repos SET home = ?2, home_guards = ?6, home_id = ?12, home_opening = ?13 WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND ` + switches,
			[]any{w.Repo, w.Home, w.Token, now, compact(refs), SwitchGuards(w), encodeRules(w.Rules.Protected), encodeRules(w.Rules.Fixed), w.Step.Name, w.Step.Now.UnixMicro(), w.HomeID, meta.NewHomeID(), EncodeOpening(w), w.ClosedID}},
		{`INSERT INTO home_refs (repo, name, commit_sha) SELECT ?1, key, value FROM json_each(?3) WHERE ` + switched + `
			ON CONFLICT (repo, name) DO UPDATE SET commit_sha = excluded.commit_sha`, []any{w.Repo, w.Home, compact(accepted)}},
		{`INSERT INTO audit (` + AuditColumns + `) SELECT ?3, ?4, ?5, ?1, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13 WHERE ` + switched,
			[]any{w.Repo, w.Home, e.ID, now, e.Route, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}},
		{`DELETE FROM repo_move_refs WHERE repo = ?1 AND ` + HomeOf("?1") + ` = ?2`, []any{w.Repo, w.Home}},
		{`DELETE FROM repo_moves WHERE repo = ?1 AND ` + HomeOf("?1") + ` = ?2`, []any{w.Repo, w.Home}},
	}
}

// EncodeMovedRefs is the list that PutMovedRefs stores.
func EncodeMovedRefs(refs []meta.MovedRef) string {
	list := make([][3]any, len(refs))
	for i, r := range refs {
		list[i] = [3]any{r.Name, r.Commit, nil}
		if r.Pending {
			list[i][2] = r.Next
		}
	}
	return compact(list)
}

// encodeRules is the stored form of one list of ref patterns.
func encodeRules(patterns []string) string {
	raw, _ := json.Marshal(append([]string{}, patterns...))
	return string(raw)
}

// compact is JSON with no escape for HTML, so SwitchBytes bounds it.
func compact(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return b.String()
}

// SwitchRefused is the error of a switch that changed no row, from the columns of SwitchLost.
func SwitchRefused(deleted bool, home, want string, step, held, idle, current bool) error {
	switch {
	case deleted:
		return meta.ErrRepoDeleted
	case home == want:
		return nil
	case home != "":
		return &meta.HomeElsewhere{Home: home}
	case !current:
		return meta.ErrHomeChanged
	case !step:
		return meta.ErrStepLost
	case !held:
		return meta.ErrHoldLost
	case !idle:
		return meta.ErrLandsOpen
	}
	return meta.ErrRefsMoved
}

// MoveOf is the move that ReadMove read.
func MoveOf(home, kid, closedID string, started, held, step int64) meta.RepoMove {
	m := meta.RepoMove{Home: home, Kid: kid, ClosedID: closedID, StartedAt: time.UnixMicro(started).UTC()}
	if held > 0 {
		m.HoldUntil = time.UnixMicro(held).UTC()
	}
	if step > 0 {
		m.StepUntil = time.UnixMicro(step).UTC()
	}
	return m
}

// StepEnd is the stored end of a step.
func StepEnd(s meta.MoveStep) int64 {
	if s.Until.IsZero() {
		return 0
	}
	return s.Until.UnixMicro()
}
