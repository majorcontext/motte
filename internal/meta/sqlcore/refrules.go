package sqlcore

import (
	"encoding/json"

	"go.majorcontext.com/motte/meta"
)

var (
	// SetFixedRefs replaces the fixed patterns ?2 of the repo ?1 at the time ?3.
	SetFixedRefs = `INSERT INTO protected_refs (repo, patterns, fixed) SELECT ?1, '[]', ?2 WHERE ` + OwnsRefs("?1") + ` AND ` + NotHeld("?1", "?3") + `
		ON CONFLICT (repo) DO UPDATE SET fixed = excluded.fixed`

	// FixedRefsAudit stores the entry of new patterns in the unit of SetFixedRefs. ?1 to ?12 are AuditColumns, and ?13 is
	// the time of that statement.
	FixedRefsAudit = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE ` + OwnsRefs("?4") + ` AND ` + NotHeld("?4", "?13")
)

// MovesRef holds when the repo that repo names may write its refs and none of its fixed patterns matches the ref that
// name names. It is the condition of a write that moves or deletes the ref.
func MovesRef(repo, name string) string { return OwnsRefs(repo) + ` AND ` + NotFixed(repo, name) }

// MovedRef names the ref of a write that may meet a fixed pattern: none for a create.
func MovedRef(create bool, name string) string {
	if create {
		return ""
	}
	return name
}

// NotFixed is refname.Match in SQL over the fixed patterns of the repo.
func NotFixed(repo, name string) string {
	return `NOT EXISTS (SELECT 1 FROM protected_refs p, json_each(p.fixed) f WHERE p.repo = ` + repo + ` AND (f.value = ` + name + `
		OR substr(f.value, -1) = '*' AND substr(` + name + `, 1, length(f.value) - 1) = substr(f.value, 1, length(f.value) - 1)))`
}

// DecodeRefRules reads the stored forms of the two lists.
func DecodeRefRules(protected, fixed string) (r meta.RefRules, err error) {
	if err = json.Unmarshal([]byte(protected), &r.Protected); err == nil {
		err = json.Unmarshal([]byte(fixed), &r.Fixed)
	}
	return r, err
}
