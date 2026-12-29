package sqlcore

import (
	"strings"

	"go.majorcontext.com/motte/meta"
)

const (
	liveServerKey = `class = 'server' AND revoked_at IS NULL`

	// SetKeyRepos replaces the repositories (?1) of the server key kid (?2) that is not revoked.
	SetKeyRepos = `UPDATE keys SET repos = ?1 WHERE kid = ?2 AND ` + liveServerKey

	// KeyReposAuditInsert is KeyAuditInsert for the key that SetKeyRepos changes.
	KeyReposAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE EXISTS (SELECT 1 FROM keys WHERE kid = ?13 AND ` + liveServerKey + `)`

	// RevokeKey sets the revocation time (?1) of the key kid (?2) once.
	RevokeKey = `UPDATE keys SET revoked_at = COALESCE(revoked_at, ?1) WHERE kid = ?2`

	// RevokeAgentKey records the agent key kid (?1) as revoked at ?2 when it has no row, and keeps the first time when
	// it has one.
	RevokeAgentKey = `INSERT INTO keys (kid, principal, public, class, scopes, repos, created_at, revoked_at) VALUES (?1, '', x'', 'agent', '[]', '[]', ?2, ?2)
		ON CONFLICT (kid) DO UPDATE SET revoked_at = COALESCE(keys.revoked_at, excluded.revoked_at)`

	// KeyColumns are the columns of a key of KeyRows, which has every key of the registry.
	KeyColumns = `kid, principal, public, class, scopes, repos, created_at, revoked_at, expires_at`
	KeyRows    = `(SELECT kid, principal, public, class, scopes, repos, created_at, revoked_at, NULL AS expires_at FROM keys
		UNION ALL SELECT kid, node, public, 'node', '[]', '[]', created_at, revoked_at, expires_at FROM node_keys)`

	// roomForNodeKey holds while the node ?2 has fewer than ?6 live keys at ?4 beside ?1.
	roomForNodeKey = `(SELECT count(*) FROM node_keys WHERE node = ?2 AND kid <> ?1 AND revoked_at IS NULL AND expires_at > ?4) < ?6`

	// PutNodeKey stores the key ?1 of the node ?2 with the public key ?3 at the time ?4 until ?5, or extends it.
	PutNodeKey = `INSERT INTO node_keys (kid, node, public, created_at, expires_at) SELECT ?1, ?2, ?3, ?4, ?5 WHERE ` + roomForNodeKey + `
		ON CONFLICT (kid) DO UPDATE SET expires_at = max(node_keys.expires_at, excluded.expires_at)
		WHERE node_keys.revoked_at IS NULL AND node_keys.node = excluded.node`

	// NodeKeyAuditInsert stores the entry of a key that PutNodeKey is about to store. ?1, ?2, ?4 and ?6 are those of
	// PutNodeKey, and ?7 to ?18 the columns of AuditColumns.
	NodeKeyAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18
		WHERE NOT EXISTS (SELECT 1 FROM node_keys WHERE kid = ?1) AND ` + roomForNodeKey + ` AND ?3 IS NOT NULL AND ?5 > 0`

	NodeKeyState  = `SELECT node, revoked_at IS NOT NULL FROM node_keys WHERE kid = ?1`
	PruneNodeKeys = `DELETE FROM node_keys WHERE expires_at < ?1`

	// RevokeNodeKey and NodeKeyRevokeAuditInsert are RevokeKey and KeyAuditInsert for the key of a node.
	RevokeNodeKey            = `UPDATE node_keys SET revoked_at = COALESCE(revoked_at, ?1) WHERE kid = ?2`
	NodeKeyRevokeAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE EXISTS (SELECT 1 FROM node_keys WHERE kid = ?13)`

	// AuditColumns are the columns of an audit entry in the order of AppendAudit.
	AuditColumns = `id, at, route, repo, ref, result, principal, device, agent, label, class, request_id`

	// AuditSelect reads a page of the audit trail: ?1 principal, ?2 kid, ?3 repo (each empty for any), ?4 the first
	// time in microseconds, ?5 and ?6 the time and ID that the page lies before, ?7 the row limit.
	AuditSelect = `SELECT ` + AuditColumns + ` FROM audit
		WHERE (?1 = '' OR principal = ?1) AND (?2 = '' OR device = ?2 OR agent = ?2) AND (?3 = '' OR repo = ?3) AND at >= ?4
			AND (at < ?5 OR (at = ?5 AND id < ?6)) ORDER BY at DESC, id DESC LIMIT ?7`

	// AuditInsert stores an entry. ?1 to ?12 are the columns of AuditColumns.
	AuditInsert = `INSERT INTO audit (` + AuditColumns + `) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)`

	// KeyAuditInsert stores the entry of a key change in the batch of the change, only when the key ?13 exists. ?1 to ?12
	// are the columns of AuditColumns.
	KeyAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 WHERE EXISTS (SELECT 1 FROM keys WHERE kid = ?13)`

	// LandAuditInsert stores the entry of a land, ?1 being the event partition and ?2 to ?13 the columns of
	// AuditColumns, when the condition that follows it holds.
	LandAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13 WHERE `

	// RefAuditInsert stores the entry of a ref write in a batch that inserted the event of the write just before, and
	// only when that insert changed a row, as BumpSeq does. ?1 is the event partition and ?2 to ?13 are the
	// columns of AuditColumns.
	RefAuditInsert = `INSERT INTO audit (` + AuditColumns + `) SELECT ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13
		WHERE EXISTS (SELECT 1 FROM events WHERE partition = ?1 AND seq = (SELECT seq + 1 FROM event_partitions WHERE partition = ?1))`
)

// IsNodeKid reports whether the table node_keys holds the key kid.
func IsNodeKid(kid string) bool { return strings.HasPrefix(kid, meta.NodeKidPrefix) }

// NodeKeyRefused is the error of a PutNodeKey that changed nothing, by the stored key, if there is one.
func NodeKeyRefused(found bool, stored, node string, revoked bool) error {
	if found && (revoked || stored != node) {
		return meta.ErrKeyRevoked
	}
	return meta.ErrNodeKeyLimit
}
