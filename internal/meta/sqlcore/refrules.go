package sqlcore

import (
	"encoding/json"

	"go.majorcontext.com/motte/meta"
)

var (
	// SetProtectedRefs replaces the protected patterns ?2 of the repo ?1 at the time ?3, before ?4.
	SetProtectedRefs = `INSERT INTO protected_refs (repo, patterns) SELECT ?1, ?2 WHERE ` + setsRules("?1", "?3", "?4") + `
		ON CONFLICT (repo) DO UPDATE SET patterns = excluded.patterns`

	// SetFixedRefs replaces the fixed patterns ?2 of the repo ?1 when FixedRefsAudit stored the entry ?3 before it in the
	// unit, so one reading of the clock decides both.
	SetFixedRefs = `INSERT INTO protected_refs (repo, patterns, fixed) SELECT ?1, '[]', ?2 WHERE EXISTS (SELECT 1 FROM audit WHERE id = ?3)
		ON CONFLICT (repo) DO UPDATE SET fixed = excluded.fixed`

	// FixedRefsAudit stores the entry of new fixed patterns of the repo ?15 at the time ?13, before ?14. ?1 to ?12 are
	// AuditColumns. It tries an ID that is there already in any case, which fails the unit, because SetFixedRefs would
	// take the old entry for its own.
	FixedRefsAudit = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE EXISTS (SELECT 1 FROM audit WHERE id = ?1) OR ` + setsRules("?15", "?13", "?14")
)

// DBMicros is the clock of the database, which one statement reads once.
const DBMicros = `CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)`

// setsRules holds when a request may set the ref rules of repo: at is the clock of the server, and until the end of the
// grant, which the clock of the database must not have reached.
func setsRules(repo, at, until string) string {
	return OwnsRefs(repo) + ` AND ` + NotHeld(repo, at) + ` AND ` + DBMicros + ` < ` + until
}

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
