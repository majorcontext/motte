package sqlcore

import (
	"embed"
	"io/fs"
	"sort"
	"strings"
)

//go:embed migrations/*.up.sql
var migrationFiles embed.FS

// Migration is one schema step of the SQLite dialect. Version is the file name without the suffix.
type Migration struct{ Version, Script string }

// Migrations returns the schema steps in the order to apply them. The SQLite backends share them.
func Migrations() ([]Migration, error) {
	names, err := fs.Glob(migrationFiles, "migrations/*.up.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	out := make([]Migration, 0, len(names))
	for _, name := range names {
		script, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, err
		}
		out = append(out, Migration{strings.TrimSuffix(strings.TrimPrefix(name, "migrations/"), ".up.sql"), string(script)})
	}
	return out, nil
}

// BumpGeneration takes the next ref generation. Every ref write has it as its first statement.
const BumpGeneration = `UPDATE counters SET value = value + 1 WHERE name = 'ref_generation'`

// NextGeneration is the generation that BumpGeneration took.
const NextGeneration = `(SELECT value FROM counters WHERE name = 'ref_generation')`

// NextSeq is the number of the next event of the partition in the parameter at param.
func NextSeq(param string) string {
	return `(SELECT seq + 1 FROM event_partitions WHERE partition = ` + param + `)`
}

// BumpSeq takes the number that the event insert just used, and only when that insert changed a row, so a failed write
// leaves no gap even in a batch that does not roll back.
const BumpSeq = `UPDATE event_partitions SET seq = seq + 1 WHERE partition = ?1 AND EXISTS (SELECT 1 FROM events WHERE partition = ?1 AND seq = event_partitions.seq + 1)`

// FenceHolds is the fence of every write. ?1, ?2 and ?3 are the workspace, the epoch and the repo, and placement names
// the parameter of the placement, where 0 stands for every one.
func FenceHolds(placement string) string {
	return `EXISTS (SELECT 1 FROM workspaces WHERE id = ?1 AND epoch = ?2 AND repo = ?3 AND deleted_at IS NULL AND ` + PlacementHolds(placement) + `) AND ` + NotDeletedRepo3
}

// PlacementHolds is the part of a fence on a workspace row that checks the placement in the parameter at param.
func PlacementHolds(param string) string {
	return `(` + param + ` = 0 OR placement = ` + param + `)`
}

// BindNode gives the placement ?4 of the workspace ?1 at the epoch ?2 on the repo ?3 the node ?5 while it has none.
const BindNode = `UPDATE workspaces SET node = ?5 WHERE id = ?1 AND epoch = ?2 AND repo = ?3 AND placement = ?4 AND placement > 0 AND node = '' AND deleted_at IS NULL AND ` + NotDeletedRepo3

// NextPlacement and NextNode are the pair and its node after a claim: see meta.Store.ClaimAs.
const (
	higherPair    = `(excluded.epoch > workspaces.epoch OR excluded.epoch = workspaces.epoch AND excluded.placement > workspaces.placement)`
	NextPlacement = `CASE WHEN ` + higherPair + ` THEN excluded.placement ELSE workspaces.placement END`
	NextNode      = `CASE WHEN ` + higherPair + ` OR excluded.epoch = workspaces.epoch AND excluded.placement = workspaces.placement AND workspaces.node = ''
		THEN excluded.node ELSE workspaces.node END`
)

// NotDeletedRepo3 holds when no tombstone has the repo text in ?3.
const NotDeletedRepo3 = `NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?3)`

// NotDeleted holds when no tombstone has the repo text that expr names.
func NotDeleted(expr string) string {
	return `NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ` + expr + `)`
}

// HomeOf is the home of the repository whose text expr names, and NULL when its home is this server.
func HomeOf(expr string) string {
	return `(SELECT home FROM repos WHERE path = substr(` + expr + `, 8) AND 'native:' || path = ` + expr + `)`
}

// OwnsRefs holds when no tombstone has the repo text that expr names and its home is this server. It is the condition
// of every write of a ref, a land or the protected refs.
func OwnsRefs(expr string) string { return NotDeleted(expr) + ` AND ` + HomeOf(expr) + ` IS NULL` }

// RefQuery reads the ref ?2 of the repo ?1 and the home of the repo. It has one row, with generation 0 for no ref.
var RefQuery = `SELECT COALESCE(commit_sha, ''), COALESCE(generation, 0), COALESCE(h.home, '')
	FROM (SELECT ` + HomeOf("?1") + ` AS home) h LEFT JOIN refs ON repo = ?1 AND name = ?2`

// RefsQuery reads the refs of the repo ?1 with a name after ?2, or else one row with the home when it is another server.
var RefsQuery = `SELECT name, commit_sha, generation, '' FROM refs WHERE repo = ?1 AND name > ?2 AND ` + HomeOf("?1") + ` IS NULL
	UNION ALL SELECT '', '', 0, h.home FROM (SELECT ` + HomeOf("?1") + ` AS home) h WHERE h.home IS NOT NULL`

// LeaseHeld holds when ?3 owns the land lease of repo ?1 and ref ?2 at time ?4.
const LeaseHeld = `EXISTS (SELECT 1 FROM land_leases WHERE repo = ?1 AND ref = ?2 AND owner = ?3 AND lease_until > ?4)`

// LeaseOK is LeaseHeld for the statements of LandRef, which number repo, ref, owner and now as ?2, ?3, ?4 and ?5.
const LeaseOK = `EXISTS (SELECT 1 FROM land_leases WHERE repo = ?2 AND ref = ?3 AND owner = ?4 AND lease_until > ?5)`
