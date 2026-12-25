package sqlcore

import (
	"encoding/json"
	"strings"
	"time"

	"go.majorcontext.com/motte/meta"
)

// guardsAre holds when the repository whose text expr names has the guards in param, or param is null.
func guardsAre(expr, param string) string {
	return `(` + param + ` IS NULL OR (SELECT home_guards FROM repos WHERE path = substr(` + expr + `, 8)) = ` + param + `)`
}

// ClosedWithoutGuards is the constraint of repos that refuses guards of a closed repository, also from a release that does
// not know one.
const ClosedWithoutGuards = "closed_without_guards"

// OpeningWithoutGuards is the constraint of repos that refuses guards beside a home_opening. A server follows no home
// without guards, so no release reads the home before it is open.
const OpeningWithoutGuards = "opening_without_guards"

// GuardsRefused is the error of a constraint of repos that text names, else nil.
func GuardsRefused(text string) error {
	switch {
	case strings.Contains(text, ClosedWithoutGuards):
		return meta.ErrHomeClosed
	case strings.Contains(text, OpeningWithoutGuards):
		return meta.ErrHomeOpening
	}
	return nil
}

// homed holds when the repository whose text expr names has a home elsewhere that this server reads. A deleted repository
// has no row, and a closed one does not follow its home.
func homed(expr string) string {
	return `EXISTS (SELECT 1 FROM repos WHERE path = substr(` + expr + `, 8) AND 'native:' || path = ` + expr + ` AND home IS NOT NULL AND home_kid IS NULL)`
}

// homeIDIs holds when the repository whose text expr names has the home ID in param.
func homeIDIs(expr, param string) string {
	return `COALESCE((SELECT home_id FROM repos WHERE path = substr(` + expr + `, 8)), '') = ` + param
}

// Homed is nil when a repository has a home elsewhere that this server reads, with the ID want.
func Homed(homed bool, id, want string) error {
	switch {
	case !homed:
		return meta.ErrNotFound
	case id != want:
		return meta.ErrHomeChanged
	}
	return nil
}

// RepoColumns are the columns of a repository in the order that the backends scan them.
const RepoColumns = `path, name, owner, created_at, COALESCE(home, ''), COALESCE(home_id, ''), COALESCE(home_guards, ''), COALESCE(home_opening, '')`

var (
	// SetHomeGuards replaces the guards of the repo ?1 with the home ID ?3.
	SetHomeGuards = `UPDATE repos SET home_guards = ?2 WHERE path = substr(?1, 8) AND 'native:' || path = ?1 AND home IS NOT NULL AND ` + homeIDIs("?1", "?3")

	// HomeGuardsAudit stores the entry of new guards in the unit of SetHomeGuards. ?1 to ?12 are AuditColumns, ?13 is the home ID.
	HomeGuardsAudit = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE ` + homed("?4") + ` AND ` + homeIDIs("?4", "?13")

	// HomeRefs reads the accepted commits of the repo ?1 with a name after ?2.
	HomeRefs = `SELECT name, commit_sha FROM home_refs WHERE repo = ?1 AND name > ?2 ORDER BY name LIMIT ?3`

	// AddHomeRefs stores the commits of the JSON object ?2 as the accepted ones of the refs of the repo ?1 with none, while its home ID is ?3.
	AddHomeRefs = `INSERT INTO home_refs (repo, name, commit_sha) SELECT ?1, key, value FROM json_each(?2) WHERE ` + homed("?1") + ` AND ` + homeIDIs("?1", "?3") + ` ON CONFLICT (repo, name) DO NOTHING`

	// EndMark ends the mark of the repo ?1. It belongs to the unit of each write of its guards or of an accepted commit. The
	// database runs one unit at a time, so a mark is stored before such a unit, which ends it, or after it, and then what the
	// caller reads next has the write.
	EndMark = `DELETE FROM home_marks WHERE repo = ?1`

	// MarkHome stores the mark ?3 of the repo ?1 with a home elsewhere and the home ID ?2.
	MarkHome = `INSERT INTO home_marks (repo, mark) SELECT ?1, ?3 FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND home IS NOT NULL AND ` + homeIDIs("?1", "?2") + ` ON CONFLICT (repo) DO UPDATE SET mark = excluded.mark`

	// MoveHomeRef makes ?4 the accepted commit of ref ?2 of the repo ?1 when it is ?3, the guards are ?5 and the home ID is ?6.
	MoveHomeRef = `UPDATE home_refs SET commit_sha = ?4 WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + homed("?1") + ` AND ` + guardsAre("?1", "?5") + ` AND ` + homeIDIs("?1", "?6")

	// ReadAccepted reads the commit that AcceptHomeRef takes for the accepted one of ref ?2 of the repo ?1.
	ReadAccepted = `SELECT ` + accepted("?1", "?2")

	// ReplacedRefs reads the replaced refs of the repo ?1 after the kind ?2 and the name ?3.
	ReplacedRefs = `SELECT kind, name, commit_sha, at FROM replaced_refs WHERE repo = ?1 AND (kind, name) > (?2, ?3) ORDER BY kind, name LIMIT ?4`

	// HomeTips reads the recorded tips of the repo ?1 with a name after ?2.
	HomeTips = homeTips + ` AND name > ?2 ORDER BY name LIMIT ?3`

	// HomeTipsNamed reads the recorded tips of the refs in the JSON array ?2 of the repo ?1.
	HomeTipsNamed = homeTips + ` AND name IN (SELECT value FROM json_each(?2))`

	homeTips = `SELECT name, commit_sha, generation, seen_at, COALESCE(gone_at, 0) FROM home_tips WHERE repo = ?1`

	// AddHomeTips records the tips of EncodeTips ?2 at the time ?4 for the repo ?1, while its home ID is ?3.
	AddHomeTips = `INSERT INTO home_tips (repo, name, commit_sha, generation, seen_at)
		SELECT ?1, json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]'), ?4 FROM json_each(?2) WHERE ` + homed("?1") + ` AND ` + homeIDIs("?1", "?3") + `
		ON CONFLICT (repo, name) DO UPDATE SET commit_sha = excluded.commit_sha, generation = excluded.generation, seen_at = excluded.seen_at, gone_at = NULL
		WHERE excluded.generation > home_tips.generation`

	// EndHomeTips records at the time ?4 that the refs of EncodeTips ?2 of the repo ?1 are gone, while its home ID is ?3.
	EndHomeTips = `UPDATE home_tips SET gone_at = ?4 FROM json_each(?2) AS j
		WHERE repo = ?1 AND name = json_extract(j.value, '$[0]') AND generation = json_extract(j.value, '$[2]') AND gone_at IS NULL AND ` + homed("?1") + ` AND ` + homeIDIs("?1", "?3")

	// ProvenCommits reads the proven commits of the repo ?1 after ?2.
	ProvenCommits = `SELECT commit_sha FROM proven_commits WHERE repo = ?1 AND commit_sha > ?2 ORDER BY commit_sha LIMIT ?3`

	// AddProven stores the commits of the JSON array ?2 as proven for the repo ?1.
	AddProven = `INSERT INTO proven_commits (repo, commit_sha) SELECT ?1, value FROM json_each(?2) WHERE ` + HomeOf("?1") + ` IS NOT NULL ON CONFLICT (repo, commit_sha) DO NOTHING`

	// ReadHomeRef reads the accepted commit of ref ?2 of the repo ?1, empty for none, whether the repo has a home
	// elsewhere, and its home ID.
	ReadHomeRef = `SELECT COALESCE((SELECT commit_sha FROM home_refs WHERE repo = ?1 AND name = ?2), ''), ` + homed("?1") + `, COALESCE((SELECT home_id FROM repos WHERE path = substr(?1, 8)), '')`
)

// accepted is the last accepted commit of the ref in name of the repository whose text expr names. A closed one has the
// commits of its last list.
func accepted(expr, name string) string {
	return `COALESCE(NULLIF((SELECT commit_sha FROM home_refs WHERE repo = ` + expr + ` AND name = ` + name + `), ''),
		(SELECT commit_sha FROM refs WHERE repo = ` + expr + ` AND name = ` + name + ` AND NOT ` + homed(expr) + `), '')`
}

// AcceptStmts are the statements of the unit of an accept at the time now. The second one changes no row when it is
// refused. The row of a ref that is gone stays in a closed repository only.
func AcceptStmts(m meta.HomeRefMove, e meta.AuditEntry, now int64) []Stmt {
	may := ` FROM repos WHERE 'native:' || path = ?1 AND path = substr(?1, 8) AND home IS NOT NULL AND COALESCE(home_id, '') = ?2 AND ` + accepted("?1", "?3") + ` = ?4`
	a := e.Actor
	return []Stmt{
		{`INSERT INTO audit (` + AuditColumns + `) SELECT ?5, ?6, ?7, ?1, ?15, ?8, ?9, ?10, ?11, ?12, ?13, ?14` + may,
			[]any{m.Repo, m.HomeID, m.Name, m.Old, e.ID, now, e.Route, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID, e.Ref}},
		{`INSERT INTO home_refs (repo, name, commit_sha) SELECT ?1, ?3, ?5` + may + ` ON CONFLICT (repo, name) DO UPDATE SET commit_sha = excluded.commit_sha`,
			[]any{m.Repo, m.HomeID, m.Name, m.Old, m.Commit}},
		{`DELETE FROM home_refs WHERE repo = ?1 AND name = ?2 AND commit_sha = '' AND ` + homed("?1"), []any{m.Repo, m.Name}},
		{EndMark, []any{m.Repo}},
	}
}

// AcceptRefused is the error of an accept that changed no row. current is the answer of ReadAccepted.
func AcceptRefused(err error, h HomeState, m meta.HomeRefMove, current string) error {
	if err == nil {
		err = h.Guarded(m.HomeID)
	}
	if err != nil {
		return err
	}
	return &meta.HomeRefConflict{Current: current}
}

// ScanReplaced reads one row of ReplacedRefs.
func ScanReplaced(scan func(...any) error) (r meta.ReplacedRef, err error) {
	var at int64
	err = scan(&r.Kind, &r.Name, &r.Commit, &at)
	r.At = time.UnixMicro(at)
	return r, err
}

// EncodeGuards is the stored form of guards, and nil for a repository that has none.
func EncodeGuards(g *meta.HomeGuards) any {
	if g == nil {
		return nil
	}
	raw, _ := json.Marshal(meta.HomeGuards{Forward: append([]string{}, g.Forward...), Fixed: append([]string{}, g.Fixed...)})
	return string(raw)
}

// DecodeGuards reads the stored form of guards.
func DecodeGuards(raw string) (*meta.HomeGuards, error) {
	if raw == "" {
		return nil, nil
	}
	g := &meta.HomeGuards{}
	return g, json.Unmarshal([]byte(raw), g)
}

// opening is the stored form of a HomeOpening. Guards is the text of EncodeGuards, because a compare of guards is one of
// their texts.
type opening struct {
	Closed string `json:"closed"`
	Next   string `json:"next"`
	Guards string `json:"guards"`
}

// EncodeOpening is the stored form of the opening that w begins, and nil for a switch to a home without a closed copy.
func EncodeOpening(w meta.HomeSwitch) any {
	if w.ClosedID == "" {
		return nil
	}
	guards, _ := EncodeGuards(&w.Guards).(string)
	return compact(opening{Closed: w.ClosedID, Next: meta.NewHomeID(), Guards: guards})
}

// DecodeHome sets the guards and the opening of r from their stored forms.
func DecodeHome(r *meta.Repo, guards, open string) (err error) {
	if r.Guards, err = DecodeGuards(guards); err != nil || open == "" {
		return err
	}
	var o opening
	if err := json.Unmarshal([]byte(open), &o); err != nil {
		return err
	}
	g, err := DecodeGuards(o.Guards)
	if err != nil {
		return err
	}
	r.Opening = &meta.HomeOpening{ClosedID: o.Closed, NextID: o.Next}
	if g != nil {
		r.Opening.Guards = *g
	}
	return nil
}

// SwitchGuards are the guards that w stores at once: none beside an opening.
func SwitchGuards(w meta.HomeSwitch) any {
	if w.ClosedID != "" {
		return nil
	}
	return EncodeGuards(&w.Guards)
}

// EncodeTips is the form of tips that AddHomeTips and EndHomeTips take.
func EncodeTips(tips []meta.HomeTip) string {
	rows := make([][3]any, len(tips))
	for i, t := range tips {
		rows[i] = [3]any{t.Name, t.Commit, t.Generation}
	}
	return compact(rows)
}

// ScanTip reads one row of HomeTips.
func ScanTip(scan func(...any) error) (t meta.HomeTip, err error) {
	var seen, gone int64
	err = scan(&t.Name, &t.Commit, &t.Generation, &seen, &gone)
	t.SeenAt = time.UnixMicro(seen)
	if gone != 0 {
		t.GoneAt = time.UnixMicro(gone)
	}
	return t, err
}
