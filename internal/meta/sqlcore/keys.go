package sqlcore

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
