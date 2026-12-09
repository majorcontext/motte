package sqlcore

// SetHistoryMark writes commit ?2 as the mark of repo ?1 when the stored mark is commit ?3 at epoch ?4, at time ?5. A
// repo with no row has the mark ("", 0). It changes no row when the mark differs or the repo is deleted.
const SetHistoryMark = `
	INSERT INTO history_marks (repo, commit_sha, epoch, updated_at) SELECT ?1, ?2, 0, ?5
	WHERE NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1) AND ((?3 = '' AND ?4 = 0) OR EXISTS (SELECT 1 FROM history_marks WHERE repo = ?1))
	ON CONFLICT (repo) DO UPDATE SET commit_sha = excluded.commit_sha, updated_at = excluded.updated_at
	WHERE history_marks.commit_sha = ?3 AND history_marks.epoch = ?4`

// InvalidateHistoryMark clears the mark of repo ?1 and raises its epoch, at time ?2. It changes no row when the repo
// is deleted.
const InvalidateHistoryMark = `
	INSERT INTO history_marks (repo, commit_sha, epoch, updated_at) SELECT ?1, '', 1, ?2 WHERE NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1)
	ON CONFLICT (repo) DO UPDATE SET commit_sha = '', epoch = history_marks.epoch + 1, updated_at = excluded.updated_at`

// ReadHistoryMark reads the mark of repo ?1, ("", 0) without a row, and whether the repo is deleted.
const ReadHistoryMark = `
	SELECT COALESCE((SELECT commit_sha FROM history_marks WHERE repo = ?1), ''),
		COALESCE((SELECT epoch FROM history_marks WHERE repo = ?1), 0),
		EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1)`
