package sqlcore

import (
	"encoding/json"

	"github.com/majorcontext/motte/meta"
)

// Stmt is one statement with its arguments.
type Stmt struct {
	SQL  string
	Args []any
}

// Applied holds in the statements of a ref write after its event insert, when that insert took its number in this unit.
// It reads the partition as ?1.
const Applied = `EXISTS (SELECT 1 FROM events WHERE partition = ?1 AND seq = (SELECT seq FROM event_partitions WHERE partition = ?1) AND generation = ` + NextGeneration + `)`

const topIs = `b.n = (SELECT MAX(n) FROM commit_positions WHERE repo = ?2 AND ref = ?3)`

// PositionStmts are the statements that write the positions of num in the unit of a ref write, each while Applied
// holds. They run after the event insert and the ref write. Every statement reads the partition as ?1, the repo as ?2
// and the ref as ?3, and carries only the arguments that it names.
func PositionStmts(part int, repo, ref, newSha string, num meta.Numbering) []Stmt {
	var out []Stmt
	if num.Branch != nil {
		out = append(out, Stmt{`INSERT INTO position_branches (repo, ref, from_ref, from_n) SELECT ?2, ?3, ?4, ?5 WHERE ` + Applied + `
			ON CONFLICT (repo, ref) DO NOTHING`, []any{part, repo, ref, num.Branch.Ref, num.Branch.N}})
	}
	if num.Size() == 0 {
		return out
	}
	base, cond := `(SELECT n FROM commit_positions WHERE repo = ?2 AND ref = ?3 AND sha = ?4)`, topIs
	if num.After == "" {
		base, cond = `0`, `NOT EXISTS (SELECT 1 FROM commit_positions WHERE repo = ?2 AND ref = ?3)`
	}
	if num.Stage == "" {
		raw, _ := json.Marshal(num.Shas)
		out = append(out, Stmt{`INSERT INTO commit_positions (repo, ref, n, sha)
			SELECT ?2, ?3, b.n + j.key + 1, j.value FROM (SELECT ` + base + ` AS n) b, json_each(?5) j
			WHERE ` + Applied + ` AND ` + cond, []any{part, repo, ref, num.After, string(raw)}})
	} else {
		const staged = `FROM commit_positions_stage WHERE repo = ?2 AND ref = ?3 AND stage = ?5`
		out = append(out, Stmt{`INSERT INTO commit_positions (repo, ref, n, sha)
			SELECT ?2, ?3, b.n + st.i, st.sha FROM (SELECT ` + base + ` AS n) b, commit_positions_stage st
			WHERE st.repo = ?2 AND st.ref = ?3 AND st.stage = ?5 AND ` + Applied + ` AND ` + cond + `
			AND (SELECT COUNT(*) ` + staged + `) = ?6`, []any{part, repo, ref, num.After, num.Stage, num.Count}},
			Stmt{`DELETE ` + staged + ` AND ` + Applied + ` AND EXISTS (SELECT 1 FROM commit_positions WHERE repo = ?2 AND ref = ?3 AND sha = ?4)`,
				[]any{part, repo, ref, newSha, num.Stage}})
	}
	return append(out, Stmt{`UPDATE events SET position = (SELECT n FROM commit_positions WHERE repo = ?2 AND ref = ?3 AND sha = ?4)
		WHERE partition = ?1 AND seq = (SELECT seq FROM event_partitions WHERE partition = ?1) AND generation = ` + NextGeneration + `
		AND EXISTS (SELECT 1 FROM commit_positions WHERE repo = ?2 AND ref = ?3 AND sha = ?4)`, []any{part, repo, ref, newSha}})
}

// ClearGuard holds when the ref ?2 of repo ?1 is at commit ?5 and its top row is the commit ?6. It follows LeaseHeld,
// which reads ?3 and ?4, and reads the tip as ?5 and the top commit as ?6.
const ClearGuard = `EXISTS (SELECT 1 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?5) AND (SELECT sha FROM commit_positions WHERE repo = ?1 AND ref = ?2 ORDER BY n DESC LIMIT 1) = ?6`

// PositionTables are the tables whose rows of a ref the unit that deletes the ref removes.
var PositionTables = []string{"commit_positions", "commit_positions_stage", "position_branches"}
