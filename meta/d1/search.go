package d1

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

func (s *Store) SearchManifest(ctx context.Context, repo, ref string) (meta.Manifest, error) {
	var m meta.Manifest
	err := s.readOne(ctx, "read search manifest", []any{&m.Generation, &m.Body}, `SELECT generation, body FROM search_manifests WHERE repo = ? AND ref = ?`, repo, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Manifest{}, meta.ErrNotFound
	}
	return m, err
}

func (s *Store) SwapSearchManifest(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time) (int64, error) {
	return s.swapSearch(ctx, repo, ref, expect, body, named, retired, at, notAfter, micros())
}

const dbMicros = `CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)`

func (s *Store) swapSearch(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time, now int64) (int64, error) {
	if len(body) > meta.MaxSearchManifest {
		return 0, fmt.Errorf("d1: swap search manifest: %d bytes is over %d", len(body), meta.MaxSearchManifest)
	}
	namedJSON, err := json.Marshal(append([]string{}, named...))
	if err != nil {
		return 0, err
	}
	retiredJSON, err := json.Marshal(append([]string{}, retired...))
	if err != nil {
		return 0, err
	}
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return 0, err
	}
	attempt := int64(binary.BigEndian.Uint64(raw[:])>>12) | 1
	cond := `NOT EXISTS (SELECT 1 FROM pack_retired WHERE repo = ?1 AND key IN (SELECT value FROM json_each(?4)) AND deleting_at IS NOT NULL) AND ` + dbMicros + ` <= ?5 AND ` + sqlcore.NotDeleted("?1")
	args := []any{repo, ref, expect, string(namedJSON), notAfter.UnixMicro(), body, now, attempt, string(retiredJSON), at.UnixMicro()}
	move := Q(`UPDATE search_manifests SET generation = generation + 1, body = ?6, updated_at = ?7, attempt = ?8 WHERE repo = ?1 AND ref = ?2 AND generation = ?3 AND `+cond, args...)
	if expect == 0 {
		move = Q(`INSERT INTO search_manifests (repo, ref, generation, body, updated_at, attempt) SELECT ?1, ?2, 1, ?6, ?7, ?8 WHERE ?3 = 0 AND `+cond+` ON CONFLICT (repo, ref) DO NOTHING`, args...)
	}
	won := `EXISTS (SELECT 1 FROM search_manifests WHERE repo = ?1 AND ref = ?2 AND generation = ?3 + 1 AND attempt = ?8)`
	res, err := s.write(ctx, "swap search manifest",
		move,
		Q(`DELETE FROM pack_retired WHERE repo = ?1 AND key IN (SELECT value FROM json_each(?4)) AND `+won, args...),
		Q(`INSERT INTO pack_retired (repo, key, retired_at) SELECT ?1, value, ?10 FROM json_each(?9) WHERE value NOT IN (SELECT value FROM json_each(?4)) AND `+won+` ON CONFLICT (repo, key) DO UPDATE SET retired_at = excluded.retired_at WHERE deleting_at IS NULL`, args...))
	if err != nil {
		return 0, err
	}
	if res[0].Changes > 0 {
		return expect + 1, nil
	}
	if err := s.repoDeleted(ctx, repo); err != nil {
		return 0, err
	}
	if time.Now().After(notAfter) {
		return 0, meta.ErrSearchLate
	}
	var deleting bool
	if err := s.readOne(ctx, "swap search manifest", []any{&deleting}, `SELECT EXISTS (SELECT 1 FROM pack_retired WHERE repo = ?1 AND key IN (SELECT value FROM json_each(?2)) AND deleting_at IS NOT NULL)`, repo, string(namedJSON)); err != nil {
		return 0, err
	}
	if deleting {
		return 0, meta.ErrSearchLate
	}
	return 0, meta.ErrManifestStale
}
