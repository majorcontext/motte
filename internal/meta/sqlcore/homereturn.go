package sqlcore

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"go.majorcontext.com/motte/meta"
)

const closeHeld = `EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1 AND kid = ?2 AND hold_token = ?3 AND hold_until > ?4)`

var (
	// CloseLost reads why a close of the repo ?1 for the key ?2 with the token ?3 at the time ?4 changed no row, as
	// CloseRefused takes it.
	CloseLost = `SELECT ` + homeState + `, COALESCE((SELECT COALESCE(kid, '') FROM repo_moves WHERE repo = ?1), 'none'), ` + closeHeld + `, ` + switchIdle

	homeState = `NOT ` + NotDeleted("?1") + `, EXISTS (SELECT 1 FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8)), COALESCE(` + HomeOf("?1") + `, ''),
		COALESCE((SELECT home_kid FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8)), ''), COALESCE((SELECT home_id FROM repos WHERE path = substr(?1, 8)), ''),
		COALESCE((SELECT home_opening IS NOT NULL FROM repos WHERE path = substr(?1, 8)), 0), COALESCE((SELECT reopen_until FROM repos WHERE path = substr(?1, 8)), 0)`

	// ReadHomeState reads the HomeState of the repo ?1, its rules and the last generation.
	ReadHomeState = `SELECT ` + homeState + `, COALESCE((SELECT patterns FROM protected_refs WHERE repo = ?1), '[]'), COALESCE((SELECT fixed FROM protected_refs WHERE repo = ?1), '[]'), ` + NextGeneration

	// StoredRefs lists the refs of the repo ?1 with a name after ?2, at most ?3, wherever its home is.
	StoredRefs = `SELECT name, commit_sha, generation FROM refs WHERE repo = ?1 AND name > ?2 ORDER BY name LIMIT ?3`

	// RekeyClosed closes the repo ?1 with the home ?4 and the home ID ?5 towards ?3 in place of ?2.
	RekeyClosed = `UPDATE repos SET home_kid = ?3, reopen_until = NULL WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND home_kid = ?2 AND home = ?4 AND COALESCE(home_id, '') = ?5`

	// FinishOpen ends the opening of the repo ?1 with the home ID ?2.
	FinishOpen = `UPDATE repos SET home_guards = json_extract(home_opening, '$.guards'), home_opening = NULL
		WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND COALESCE(home_id, '') = ?2 AND home_opening IS NOT NULL`

	// RekeyAudit is an audit row for the repo ?4 with the home ID ?13 and the home ?15 closed towards ?14, in the unit of RekeyClosed. It runs first.
	RekeyAudit = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 FROM repos WHERE 'native:' || path = ?4 AND path = substr(?4, 8) AND COALESCE(home_id, '') = ?13 AND home_kid = ?14 AND home = ?15`
)

// HomeState says where the home of a repository is, towards which key it is closed, and its home ID. Opening is a
// repository with a Repo.Opening, and Permitted a closed one whose permit runs.
type HomeState struct {
	Deleted, Found     bool
	Home, Kid, ID      string
	Opening, Permitted bool
}

// ScanState gives scan the places of the columns of homeState, and more after them. now is the time of the caller.
func ScanState(now int64, scan func(...any) error, more ...any) (h HomeState, err error) {
	var until int64
	err = scan(append([]any{&h.Deleted, &h.Found, &h.Home, &h.Kid, &h.ID, &h.Opening, &until}, more...)...)
	h.Permitted = until > now
	return h, err
}

// PermitStmts are the statements of the unit of a permit at the time now. The second one changes no row when it is refused.
func PermitStmts(p meta.HomePermit, e meta.AuditEntry, now int64) []Stmt {
	closed := `'native:' || path = ?1 AND path = substr(?1, 8) AND home_kid = ?2 AND COALESCE(home_id, '') = ?3`
	a := e.Actor
	return []Stmt{
		{`INSERT INTO audit (` + AuditColumns + `) SELECT ?4, ?5, ?6, ?1, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14 FROM repos WHERE ` + closed,
			[]any{p.Repo, p.Kid, p.HomeID, e.ID, now, e.Route, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}},
		{`UPDATE repos SET reopen_until = ?4 WHERE ` + closed, []any{p.Repo, p.Kid, p.HomeID, now + p.For.Microseconds()}},
	}
}

// Permits is nil when the repository is closed towards the key of p, with its home ID.
func (h HomeState) Permits(p meta.HomePermit) error {
	if err := h.Closed(p.Kid); err != nil {
		return err
	}
	return h.current(p.HomeID)
}

// Receives is nil when the repository is closed towards kid and its permit runs.
func (h HomeState) Receives(kid string) error {
	if err := h.Closed(kid); err != nil {
		return err
	}
	if !h.Permitted {
		return meta.ErrNoPermit
	}
	return nil
}

// Opens is nil when the repository has an opening, with the home ID id.
func (h HomeState) Opens(id string) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case !h.Found:
		return meta.ErrNotFound
	case h.Home == "":
		return meta.ErrHomeHere
	case !h.Opening:
		return meta.ErrHomeChanged
	}
	return h.current(id)
}

// Finished is nil when the repository has a home elsewhere that this server follows, with the home ID id.
func (h HomeState) Finished(id string) error {
	if h.Opening || h.Kid != "" {
		return meta.ErrHomeChanged
	}
	h.Opening = true
	return h.Opens(id)
}

// Proves is nil when the repository takes proven commits.
func (h HomeState) Proves() error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case h.Home == "":
		return meta.ErrNotFound
	}
	return nil
}

// Opened reports whether o ran already.
func (h HomeState) Opened(o meta.HomeOpen) bool {
	return h.Home == "" && h.Found && o.NextID != "" && h.ID == o.NextID
}

// Closed is nil when the repository is closed towards kid.
func (h HomeState) Closed(kid string) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case !h.Found:
		return meta.ErrNotFound
	case h.Home == "":
		return meta.ErrHomeHere
	case h.Kid == "" || h.Kid != kid:
		return meta.ErrClosedToOther
	}
	return nil
}

// Marks is nil when the repository has a home elsewhere, with the home ID id.
func (h HomeState) Marks(id string) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case !h.Found:
		return meta.ErrNotFound
	case h.Home == "":
		return meta.ErrHomeHere
	}
	return h.current(id)
}

// Rekeys is nil when the repository is closed towards the key and the server of k.
func (h HomeState) Rekeys(k meta.HomeRekey) error {
	if err := h.Closed(k.Kid); err != nil {
		return err
	}
	if h.Home != k.Home {
		return &meta.HomeElsewhere{Home: h.Home}
	}
	return h.current(k.HomeID)
}

func (h HomeState) current(id string) error {
	if h.ID != id {
		return meta.ErrHomeChanged
	}
	return nil
}

// Guarded is nil when the repository has a home elsewhere, with the home ID id.
func (h HomeState) Guarded(id string) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case h.Home == "":
		return meta.ErrNotFound
	}
	return h.current(id)
}

// Away is nil when this server follows the home of o, or is closed towards its key, and may open in its place.
func (h HomeState) Away(o meta.HomeOpen) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case !h.Found:
		return meta.ErrNotFound
	case h.Home == "":
		return meta.ErrHomeHere
	case h.Home != o.Home || o.Kid == "" && h.Kid != "":
		return &meta.HomeElsewhere{Home: h.Home}
	case h.Kid != o.Kid:
		return meta.ErrClosedToOther
	case h.ID != o.HomeID:
		return meta.ErrHomeChanged
	case h.Opening:
		return meta.ErrHomeOpening
	case o.Kid != "" && !h.Permitted:
		return meta.ErrNoPermit
	}
	return nil
}

// Refused is the error of a write that changed no row: err of the read after it, or why, or now when the row changed
// between the two.
func Refused(err, why, now error) error {
	switch {
	case err != nil:
		return err
	case why != nil:
		return why
	}
	return now
}

// ReadClosed reads the refs between two reads of the state. Nothing changes the refs of a repository that may accepts while its
// home ID stays, and its delete removes the repository before the refs, so the second read shows that the list is whole. A
// copy that opened and closed again between the two has another ID.
// state reads all that it returns in one statement: a delete between two would answer no rules for a closed repository.
func ReadClosed(may func(HomeState) error, state func() (HomeState, meta.RefRules, int64, error), refs func() ([]meta.Ref, error)) (meta.ClosedHome, error) {
	check := func() (out meta.ClosedHome, err error) {
		h, rules, generation, err := state()
		if err == nil {
			err = may(h)
		}
		return meta.ClosedHome{Home: h.Home, HomeID: h.ID, Rules: rules, Generation: generation}, err
	}
	before, err := check()
	if err != nil {
		return meta.ClosedHome{}, err
	}
	list, err := refs()
	if err != nil {
		return meta.ClosedHome{}, err
	}
	out, err := check()
	if err == nil && out.HomeID != before.HomeID {
		err = meta.ErrHomeChanged
	}
	if err != nil {
		return meta.ClosedHome{}, err
	}
	out.Refs = list
	return out, nil
}

// NoMove is the key that CloseLost reads for no move.
const NoMove = "none"

// CloseRefused is the error of the close c that changed no row. moves is the key of the move, or NoMove.
func CloseRefused(h HomeState, c meta.HomeClose, moves string, held, idle bool) error {
	switch {
	case h.Deleted:
		return meta.ErrRepoDeleted
	case h.Home != "" && h.Kid == c.Kid && c.Kid != "":
		return nil
	case h.Home != "":
		return &meta.HomeElsewhere{Home: h.Home}
	case h.Found && h.ID != c.HomeID:
		return meta.ErrHomeChanged
	case !h.Found, moves == NoMove:
		return meta.ErrNotFound
	case moves == "" || moves != c.Kid:
		return meta.ErrMoveDiffers
	case !held:
		return meta.ErrHoldLost
	case !idle:
		return meta.ErrLandsOpen
	}
	return meta.ErrRefsMoved
}

// CloseStmts are the statements of the unit of a close at the time now. The first one changes no row when the close is
// refused. The others hold only after it: no other unit leaves a repository with a move and a home.
func CloseStmts(c meta.HomeClose, e meta.AuditEntry, now int64) []Stmt {
	refs := make([][3]any, len(c.Refs))
	for i, r := range c.Refs {
		refs[i] = [3]any{r.Name, r.Commit, r.Generation}
	}
	closed := `EXISTS (SELECT 1 FROM repo_moves WHERE repo = ?1) AND ` + HomeOf("?1") + ` IS NOT NULL`
	a := e.Actor
	return []Stmt{
		{`UPDATE repos SET home = (SELECT home FROM repo_moves WHERE repo = ?1), home_kid = ?2, home_id = ?7
			WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND ` + OwnsRefs("?1") + ` AND ` + homeIDIs("?1", "?6") + ` AND ` + closeHeld + ` AND ` + switchIdle + ` AND ` + switchSame,
			[]any{c.Repo, c.Kid, c.Token, now, compact(refs), c.HomeID, meta.NewHomeID()}},
		{`INSERT INTO audit (` + AuditColumns + `) SELECT ?2, ?3, ?4, ?1, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE ` + closed,
			[]any{c.Repo, e.ID, now, e.Route, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}},
		{`DELETE FROM repo_move_refs WHERE repo = ?1 AND ` + HomeOf("?1") + ` IS NOT NULL`, []any{c.Repo}},
		{`DELETE FROM repo_moves WHERE repo = ?1 AND ` + HomeOf("?1") + ` IS NOT NULL`, []any{c.Repo}},
	}
}

// RefMove is one ref that an open changes. New is empty for a ref that goes, and Index is the place of the others in
// OpenRefs.Refs.
type RefMove struct {
	Name, Old, New string
	Partition      int
	Index          int
	Generation     int64
}

// OpenRefs is what an open does to the refs of a repository.
type OpenRefs struct {
	Refs  []meta.Ref
	Moves []RefMove
}

// PlanOpen compares the stored refs, which nothing changes while the home is elsewhere, with the ones of o.
func PlanOpen(o meta.HomeOpen, stored []meta.Ref) OpenRefs {
	kept := func(name string) bool { return o.Keep != "" && strings.HasPrefix(name, o.Keep) }
	was := map[string]meta.Ref{}
	for _, r := range stored {
		if !kept(r.Name) {
			was[r.Name] = r
		}
	}
	var p OpenRefs
	for _, r := range o.Refs {
		if kept(r.Name) {
			continue
		}
		if old := was[r.Name].Commit; old != r.Commit {
			p.Moves = append(p.Moves, RefMove{Name: r.Name, Old: old, New: r.Commit, Partition: meta.Partition(o.Repo, r.Name), Index: len(p.Refs)})
		}
		p.Refs = append(p.Refs, r)
		delete(was, r.Name)
	}
	for _, r := range stored {
		if _, gone := was[r.Name]; gone {
			p.Moves = append(p.Moves, RefMove{Name: r.Name, Old: r.Commit, Partition: meta.Partition(o.Repo, r.Name), Generation: r.Generation})
		}
	}
	return p
}

// Gone are the names of the refs that go.
func (p OpenRefs) Gone() (names []string) {
	for _, m := range p.Moves {
		if m.New == "" {
			names = append(names, m.Name)
		}
	}
	return names
}

// RefTables are the tables, beside refs, whose rows of a ref go with it.
var RefTables = append([]string{"land_log", "land_heads", "land_leases"}, PositionTables...)

// openPage bounds the refs in one bound value: a ref name has at most 255 bytes, which JSON can make six times as long.
const openPage = 1000

// OpenStmts are the statements of the unit of an open at the time now. Each holds while the home is o.Home, and the home ID,
// the key of a closed repository, which has a permit, and a mark of o are the ones of o. The last one forgets the home, and it
// changes no row when the open is refused.
func OpenStmts(o meta.HomeOpen, stored []meta.Ref, e meta.AuditEntry, now int64) []Stmt {
	mark := `''`
	if o.Mark != "" {
		mark = `COALESCE((SELECT mark FROM home_marks WHERE repo = ?1), '')`
	}
	away := NotDeleted("?1") + ` AND EXISTS (SELECT 1 FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND home = ?2 AND home_opening IS NULL AND
		COALESCE(home_id, '') || ' ' || COALESCE(home_kid, '') || ' ' || ` + mark + ` = ?3 AND (home_kid IS NULL OR reopen_until > ` + strconv.FormatInt(now, 10) + `))`
	as, next := o.HomeID+" "+o.Kid+" "+o.Mark, cmp.Or(o.NextID, meta.NewHomeID())
	p := PlanOpen(o, stored)
	n := len(p.Refs)
	out := []Stmt{{`UPDATE counters SET value = MAX(value, ?4) + ?5 WHERE name = 'ref_generation' AND ` + away, []any{o.Repo, o.Home, as, o.Generation, n}}}
	out = append(out,
		Stmt{`DELETE FROM replaced_refs WHERE repo = ?1 AND ` + away, []any{o.Repo, o.Home, as}},
		Stmt{`INSERT INTO replaced_refs (repo, kind, name, commit_sha, at) SELECT ?1, kind, name, commit_sha, at FROM (
			SELECT 'stored' AS kind, name, commit_sha, ?4 AS at FROM refs WHERE repo = ?1 AND (?5 = '' OR substr(name, 1, length(?5)) <> ?5)
			UNION ALL SELECT 'accepted', name, commit_sha, ?4 FROM home_refs WHERE repo = ?1
			UNION ALL SELECT 'tip', name, commit_sha, seen_at FROM home_tips WHERE repo = ?1) WHERE ` + away, []any{o.Repo, o.Home, as, now, o.Keep}})
	for page := range slices.Chunk(p.Moves, openPage) {
		rows := make([][6]any, len(page))
		for i, m := range page {
			rows[i] = [6]any{m.Name, m.Old, m.New, m.Partition, n - 1 - m.Index, m.Generation}
		}
		out = append(out, Stmt{`INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at)
			SELECT p.partition, p.seq + ROW_NUMBER() OVER (PARTITION BY p.partition ORDER BY j.key), ?1, json_extract(j.value, '$[0]'), json_extract(j.value, '$[1]'), json_extract(j.value, '$[2]'),
				CASE json_extract(j.value, '$[2]') WHEN '' THEN json_extract(j.value, '$[5]') ELSE ` + NextGeneration + ` - json_extract(j.value, '$[4]') END, ?5, ?6
			FROM json_each(?4) j JOIN event_partitions p ON p.partition = json_extract(j.value, '$[3]') WHERE ` + away,
			[]any{o.Repo, o.Home, as, compact(rows), meta.WriterOperator, now}},
			Stmt{SQL: `UPDATE event_partitions SET seq = (SELECT MAX(seq) FROM events e WHERE e.partition = event_partitions.partition)
				WHERE EXISTS (SELECT 1 FROM events e WHERE e.partition = event_partitions.partition AND e.seq = event_partitions.seq + 1)`})
	}
	for page := range slices.Chunk(p.Gone(), openPage) {
		for _, t := range append([]string{"refs"}, RefTables...) {
			name := "ref"
			if t == "refs" {
				name = "name"
			}
			out = append(out, Stmt{`DELETE FROM ` + t + ` WHERE repo = ?1 AND ` + name + ` IN (SELECT value FROM json_each(?4)) AND ` + away, []any{o.Repo, o.Home, as, compact(page)}})
		}
	}
	at := 0
	for page := range slices.Chunk(p.Refs, openPage) {
		rows := make([][3]any, len(page))
		for i, r := range page {
			rows[i] = [3]any{r.Name, r.Commit, n - 1 - at}
			at++
		}
		out = append(out, Stmt{`INSERT INTO refs (repo, name, commit_sha, generation, updated_at)
			SELECT ?1, json_extract(value, '$[0]'), json_extract(value, '$[1]'), ` + NextGeneration + ` - json_extract(value, '$[2]'), ?5 FROM json_each(?4) WHERE ` + away + `
			ON CONFLICT (repo, name) DO UPDATE SET commit_sha = excluded.commit_sha, generation = excluded.generation, updated_at = excluded.updated_at`, []any{o.Repo, o.Home, as, compact(rows), now}})
	}
	a := e.Actor
	return append(out,
		Stmt{`INSERT INTO protected_refs (repo, patterns, fixed) SELECT ?1, ?4, ?5 WHERE ` + away + `
			ON CONFLICT (repo) DO UPDATE SET patterns = excluded.patterns, fixed = excluded.fixed`, []any{o.Repo, o.Home, as, encodeRules(o.Rules.Protected), encodeRules(o.Rules.Fixed)}},
		Stmt{`DELETE FROM home_refs WHERE repo = ?1 AND ` + away, []any{o.Repo, o.Home, as}},
		Stmt{`DELETE FROM home_tips WHERE repo = ?1 AND ` + away, []any{o.Repo, o.Home, as}},
		Stmt{`INSERT INTO audit (` + AuditColumns + `) SELECT ?4, ?5, ?6, ?1, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14 WHERE ` + away,
			[]any{o.Repo, o.Home, as, e.ID, now, e.Route, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID}},
		Stmt{`UPDATE repos SET home = NULL, home_guards = NULL, home_kid = NULL, reopen_until = NULL, home_id = ?4 WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND ` + away, []any{o.Repo, o.Home, as, next}})
}
