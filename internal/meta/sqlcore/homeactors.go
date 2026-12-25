package sqlcore

const (
	NextCreator = `CASE WHEN excluded.creator <> '' AND excluded.epoch >= workspaces.epoch THEN excluded.creator ELSE workspaces.creator END`

	ReadHomeActorID = `SELECT a.id FROM workspaces w
		JOIN home_actors a ON a.home = ?1 AND a.creator = w.creator AND a.workspace = CASE WHEN w.creator = '' THEN w.id ELSE '' END
		WHERE w.id = ?2`

	// AddHomeActor returns the stored ID and not always ?1: another writer can be first. It reads the creator in the same
	// statement, so a claim that replaces the creator comes wholly before or after it.
	AddHomeActor = `INSERT INTO home_actors (id, home, creator, workspace, created_at)
		SELECT ?1, ?2, creator, CASE WHEN creator = '' THEN id ELSE '' END, ?4 FROM workspaces WHERE id = ?3
		ON CONFLICT (home, creator, workspace) DO UPDATE SET home = excluded.home RETURNING id`

	ReadHomeActor = `SELECT home, creator, workspace FROM home_actors WHERE id = ?1`
)
