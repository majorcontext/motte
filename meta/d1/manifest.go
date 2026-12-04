package d1

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

// manifestChunk is the size of one stored piece of a manifest. D1 caps a value and a row at 2,000,000 bytes, so a
// manifest lives in rows of the table pack_manifest_chunks, and the row of pack_manifests holds the generation only.
const manifestChunk = 1 << 20

// stageBytes bounds the blob bytes that one request binds. The D1 binding of a Worker turns each bound blob into an array
// of numbers, so a request that binds many chunks would pass the 128 MB of memory of the Worker long before its size.
const stageBytes = 2 << 20

// maxStageAge is how long a staged chunk that no manifest names stays. A successful swap of the repo removes older ones.
const maxStageAge = time.Hour

// MaxManifest bounds a manifest. A swap stages it in requests of stageBytes each, so memory does not grow with it; the
// bound is the size that TestRealProxy runs through the Worker.
const MaxManifest = 64 << 20

// maxManifestReads bounds the restarts of a read that a concurrent swap keeps cutting short.
const maxManifestReads = 8

// Manifest reads the published generation, the stage that holds it and its chunk count, then each chunk in its own query,
// so a response holds one chunk and a manifest of any size reads back. A published chunk never changes, and a swap only
// deletes it. A chunk that is gone, or a count that differs, means a swap ran in between, and the read starts again.
func (s *Store) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	for range maxManifestReads {
		m, complete, err := s.readManifest(ctx, repo)
		if err != nil || complete {
			return m, err
		}
	}
	return meta.Manifest{}, fmt.Errorf("d1: read manifest: swapped %d times while it was read", maxManifestReads)
}

func (s *Store) readManifest(ctx context.Context, repo string) (m meta.Manifest, complete bool, err error) {
	var stage string
	var count int
	err = s.readOne(ctx, "read manifest", []any{&m.Generation, &stage, &count}, `
		SELECT m.generation, COALESCE(h.stage, ''), (SELECT count(*) FROM pack_manifest_chunks c WHERE c.repo = m.repo AND c.stage = h.stage)
		FROM pack_manifests m LEFT JOIN pack_manifest_heads h ON h.repo = m.repo WHERE m.repo = ?`, repo)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Manifest{}, true, meta.ErrNotFound
	}
	if err != nil {
		return meta.Manifest{}, false, err
	}
	m.Body = []byte{}
	for n := range count {
		var piece []byte
		err := s.readOne(ctx, "read manifest", []any{&piece}, `SELECT body FROM pack_manifest_chunks WHERE repo = ? AND stage = ? AND n = ?`, repo, stage, n)
		if errors.Is(err, sql.ErrNoRows) {
			return meta.Manifest{}, false, nil
		}
		if err != nil {
			return meta.Manifest{}, false, err
		}
		m.Body = append(m.Body, piece...)
	}
	return m, true, nil
}

// SwapManifest stages the chunks under a random stage that no reader names, in requests of at most stageBytes of blobs,
// and then publishes with one small batch that binds no blob. The publish moves the head of the repo to the stage and
// deletes the chunks of the old stage, only while the generation is the expected one and every staged chunk is there. A
// batch rolls back on an error and never on a statement that changed no row, so each statement carries that condition,
// and a lost publish changes nothing that a reader sees. The writer then deletes its own stage; a stage that a crash or a
// failed delete leaves is removed by the next publish of the repo after maxStageAge.
func (s *Store) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	if len(body) > MaxManifest {
		return 0, fmt.Errorf("d1: swap manifest: manifest of %d bytes is over %d", len(body), MaxManifest)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return 0, err
	}
	stage, now := hex.EncodeToString(id[:]), micros()
	chunks := (len(body) + manifestChunk - 1) / manifestChunk
	for off := 0; off < len(body); {
		var stmts []Stmt
		for size := 0; off < len(body) && size < stageBytes; {
			end := min(off+manifestChunk, len(body))
			stmts = append(stmts, Q(`INSERT INTO pack_manifest_chunks (repo, stage, n, body, created_at) SELECT ?1, ?2, ?3, ?4, ?5 WHERE `+sqlcore.NotDeleted("?1"), repo, stage, off/manifestChunk, body[off:end], now))
			size, off = size+end-off, end
		}
		res, err := s.write(ctx, "stage manifest", stmts...)
		if err == nil && slices.ContainsFunc(res, func(r Result) bool { return r.Changes == 0 }) {
			err = meta.ErrRepoDeleted
		}
		if err != nil {
			s.dropStage(ctx, repo, stage)
			return 0, err
		}
	}
	complete := `(SELECT count(*) FROM pack_manifest_chunks WHERE repo = ?1 AND stage = ?3) = ?4 AND ` + sqlcore.NotDeleted("?1")
	held := `EXISTS (SELECT 1 FROM pack_manifests WHERE repo = ?1 AND generation = ?2) AND ` + complete
	write := Q(`UPDATE pack_manifests SET generation = generation + 1, body = x'', updated_at = ?5 WHERE repo = ?1 AND generation = ?2 AND `+complete, repo, expect, stage, chunks, now)
	if expect == 0 {
		held = `NOT EXISTS (SELECT 1 FROM pack_manifests WHERE repo = ?1) AND ` + complete
		write = Q(`INSERT INTO pack_manifests (repo, generation, body, updated_at) SELECT ?1, 1, x'', ?5 WHERE `+complete+` ON CONFLICT (repo) DO NOTHING`, repo, expect, stage, chunks, now)
	}
	args := []any{repo, expect, stage, chunks, now, now - maxStageAge.Microseconds()}
	res, err := s.write(ctx, "publish manifest",
		Q(`DELETE FROM pack_manifest_chunks WHERE repo = ?1 AND stage = (SELECT stage FROM pack_manifest_heads WHERE repo = ?1) AND `+held, args...),
		Q(`INSERT INTO pack_manifest_heads (repo, stage) SELECT ?1, ?3 WHERE `+held+` ON CONFLICT (repo) DO UPDATE SET stage = excluded.stage`, args...),
		write,
		Q(`DELETE FROM pack_manifest_chunks WHERE repo = ?1 AND created_at < ?6 AND stage <> COALESCE((SELECT stage FROM pack_manifest_heads WHERE repo = ?1), '')`, args...))
	if err != nil {
		return 0, err
	}
	if res[2].Changes > 0 {
		return expect + 1, nil
	}
	var staged int
	if err := s.readOne(ctx, "publish manifest", []any{&staged}, `SELECT count(*) FROM pack_manifest_chunks WHERE repo = ? AND stage = ?`, repo, stage); err != nil {
		return 0, err
	}
	s.dropStage(ctx, repo, stage)
	if err := s.repoDeleted(ctx, repo); err != nil {
		return 0, err
	}
	if staged != chunks {
		return 0, fmt.Errorf("d1: publish manifest: %d of %d staged chunks are gone", chunks-staged, chunks)
	}
	return 0, meta.ErrManifestStale
}

// dropStage deletes the staged chunks of a swap that did not publish, and never the stage that a repo names. It is best
// effort: a failure leaves the rows to maxStageAge.
func (s *Store) dropStage(ctx context.Context, repo, stage string) {
	_, _ = s.write(context.WithoutCancel(ctx), "drop stage", Q(`DELETE FROM pack_manifest_chunks WHERE repo = ?1 AND stage = ?2 AND stage <> COALESCE((SELECT stage FROM pack_manifest_heads WHERE repo = ?1), '')`, repo, stage))
}
