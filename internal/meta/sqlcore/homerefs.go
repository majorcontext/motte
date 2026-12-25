package sqlcore

import (
	"encoding/json"

	"go.majorcontext.com/motte/meta"
)

// guardsAre holds when the repository whose text expr names has the guards in param, or param is null.
func guardsAre(expr, param string) string {
	return `(` + param + ` IS NULL OR (SELECT home_guards FROM repos WHERE path = substr(` + expr + `, 8)) = ` + param + `)`
}

// ClosedWithoutGuards is the constraint of repos that refuses guards of a closed repository, also from a release that does
// not know one.
const ClosedWithoutGuards = "closed_without_guards"

// homed holds when the repository whose text expr names has a home elsewhere that this server reads. A deleted repository
// has no row, and a closed one does not follow its home.
func homed(expr string) string {
	return `EXISTS (SELECT 1 FROM repos WHERE path = substr(` + expr + `, 8) AND 'native:' || path = ` + expr + ` AND home IS NOT NULL AND home_kid IS NULL)`
}

// RepoColumns are the columns of a repository in the order that the backends scan them.
const RepoColumns = `path, name, owner, created_at, COALESCE(home, ''), COALESCE(home_guards, '')`

var (
	SetHomeGuards = `UPDATE repos SET home_guards = ?2 WHERE path = substr(?1, 8) AND 'native:' || path = ?1 AND home IS NOT NULL`

	// HomeGuardsAudit stores the entry of new guards in the unit of SetHomeGuards. ?1 to ?12 are AuditColumns.
	HomeGuardsAudit = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE ` + homed("?4")

	// HomeRefs reads the accepted commits of the repo ?1 with a name after ?2.
	HomeRefs = `SELECT name, commit_sha FROM home_refs WHERE repo = ?1 AND name > ?2 ORDER BY name LIMIT ?3`

	// AddHomeRefs stores the commits of the JSON object ?2 as the accepted ones of the refs of the repo ?1 with none.
	AddHomeRefs = `INSERT INTO home_refs (repo, name, commit_sha) SELECT ?1, key, value FROM json_each(?2) WHERE ` + homed("?1") + ` ON CONFLICT (repo, name) DO NOTHING`

	// MoveHomeRef makes ?4 the accepted commit of ref ?2 of the repo ?1 when it is ?3 and the guards are ?5.
	MoveHomeRef = `UPDATE home_refs SET commit_sha = ?4 WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + homed("?1") + ` AND ` + guardsAre("?1", "?5")

	// HomeRefAudit stores the entry of a move before MoveHomeRef in its unit, when the move will change the row: ?1 to
	// ?12 are AuditColumns, ?13 is the old commit and ?14 the guards.
	HomeRefAudit = HomeGuardsAudit + ` AND EXISTS (SELECT 1 FROM home_refs WHERE repo = ?4 AND name = ?5 AND commit_sha = ?13) AND ` + guardsAre("?4", "?14")

	// ProvenCommits reads the proven commits of the repo ?1 after ?2.
	ProvenCommits = `SELECT commit_sha FROM proven_commits WHERE repo = ?1 AND commit_sha > ?2 ORDER BY commit_sha LIMIT ?3`

	// AddProven stores the commits of the JSON array ?2 as proven for the repo ?1.
	AddProven = `INSERT INTO proven_commits (repo, commit_sha) SELECT ?1, value FROM json_each(?2) WHERE ` + homed("?1") + ` ON CONFLICT (repo, commit_sha) DO NOTHING`

	// ReadHomeRef reads the accepted commit of ref ?2 of the repo ?1, empty for none, and whether the repo has a home
	// elsewhere.
	ReadHomeRef = `SELECT COALESCE((SELECT commit_sha FROM home_refs WHERE repo = ?1 AND name = ?2), ''), ` + homed("?1")
)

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
