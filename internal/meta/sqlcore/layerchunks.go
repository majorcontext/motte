package sqlcore

// The statements of the chunks of layers. ?1, ?2 and ?3 are the workspace, the epoch and the repo, as in FenceHolds.
const (
	chunkColumns = `name, object, digest, stored, plain, blobs`

	// KeepLayerChunk follows PutLayerChunk in its transaction: ?1 repo, ?2 name.
	KeepLayerChunk = `DELETE FROM pack_retired WHERE repo = ?1 AND key IN (SELECT object FROM layer_chunks WHERE repo = ?1 AND name = ?2)`

	ReadLayerChunk = `SELECT ` + chunkColumns + ` FROM layer_chunks WHERE repo = ? AND name = ?`

	// FillLayerChunks: ?1 repo, ?2 key, ?3 the JSON list.
	FillLayerChunks = `INSERT INTO layer_chunk_lists (repo, key, place, name)
		SELECT ?1, ?2, j.key, j.value FROM json_each(?3) AS j
		WHERE EXISTS (SELECT 1 FROM layers WHERE repo = ?1 AND key = ?2 AND chunked = 1) AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists WHERE repo = ?1 AND key = ?2)`

	LayerChunkList = `SELECT c.name, c.object, c.digest, c.stored, c.plain, c.blobs FROM layer_chunk_lists AS l
		JOIN layer_chunks AS c ON c.repo = l.repo AND c.name = l.name WHERE l.repo = ? AND l.key = ? ORDER BY l.place`

	LayerChunked = `SELECT chunked FROM layers WHERE repo = ? AND key = ?`

	unlisted = `SELECT name FROM layer_chunks AS c WHERE repo = ?1 AND named_at <= ?2 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists AS l WHERE l.repo = c.repo AND l.name = c.name) ORDER BY name LIMIT ?3`

	// RetireLayerChunks and DropLayerChunks pick the same rows in one transaction: ?1 repo, ?2 before, ?3 limit, ?4 at.
	RetireLayerChunks = `INSERT INTO pack_retired (repo, key, retired_at)
		SELECT repo, object, ?4 FROM layer_chunks WHERE repo = ?1 AND name IN (` + unlisted + `) AND NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1)
		ON CONFLICT (repo, key) DO UPDATE SET retired_at = excluded.retired_at WHERE deleting_at IS NULL`
	DropLayerChunks = `DELETE FROM layer_chunks WHERE repo = ?1 AND name IN (` + unlisted + `) AND NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1)`
)

var (
	// ClaimLayerChunks: ?4 key, ?5 now, ?6 the end of the claim, ?7 the placement.
	ClaimLayerChunks = `UPDATE layers SET chunk_holder = ?1, chunk_until = ?6
		WHERE repo = ?3 AND key = ?4 AND chunked = 0 AND (chunk_holder = ?1 OR chunk_until <= ?5) AND ` + FenceHolds("?7")

	// PutLayerChunk: ?4 to ?9 are the columns, ?10 now, ?11 the placement.
	PutLayerChunk = `INSERT INTO layer_chunks (repo, ` + chunkColumns + `, named_at)
		SELECT ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10 WHERE (EXISTS (SELECT 1 FROM pack_retired WHERE repo = ?3 AND key = ?5 AND deleting_at IS NULL)
			OR EXISTS (SELECT 1 FROM layer_chunks WHERE repo = ?3 AND name = ?4)) AND ` + FenceHolds("?11") + `
		ON CONFLICT (repo, name) DO UPDATE SET named_at = excluded.named_at
		RETURNING ` + chunkColumns

	// RenewLayerChunk: ?4 name, ?5 now, ?6 the placement.
	RenewLayerChunk = `UPDATE layer_chunks SET named_at = ?5 WHERE repo = ?3 AND name = ?4 AND ` + FenceHolds("?6") + ` RETURNING ` + chunkColumns

	// ListLayerChunks marks the layer when every chunk of the JSON list ?5 has a row, and FillLayerChunks then writes the
	// rows of the list, in one transaction: ?4 key, ?6 the placement, ?7 the tree of the layer or empty.
	ListLayerChunks = `UPDATE layers SET chunked = 1, chunk_holder = '', chunk_until = 0
		WHERE repo = ?3 AND key = ?4 AND chunked = 0 AND (?7 = '' OR tree = ?7) AND ` + FenceHolds("?6") + `
		AND NOT EXISTS (SELECT 1 FROM json_each(?5) AS j WHERE NOT EXISTS (SELECT 1 FROM layer_chunks AS c WHERE c.repo = ?3 AND c.name = j.value))`
)
