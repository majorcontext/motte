package store

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/bucket"
)

// collectSlice deletes at most files of the retired files whose grace has passed, and forgets them. It reads the version of each due file,
// then marks it as deleting in the metadata store, and then checks the manifest. It deletes only the version that it
// read, so a file that a writer stored again after a stall is kept, and its record stays for a later pass. A writer that stores the file again claims it first, so a file
// that the manifest will hold is never deleted. A file that a layer holds already, such as a file of a swap that was
// lost, is forgotten and kept. Before that, it retires the chunks that no layer lists any more.
func (s *Service) collectSlice(ctx context.Context, repo Repo, files int) (n int, more bool, err error) {
	if files <= 0 || files > collectBatch {
		files = collectBatch
	}
	prefix, err := repoPrefix(repo)
	if err != nil {
		return 0, false, err
	}
	now := s.clk.Now()
	cut := now.Add(-s.grace)
	if _, err := s.index.DropLayerChunks(ctx, repo.String(), now.Add(-layerChunkAge), now, layerChunkDrop); err != nil {
		return 0, false, err
	}
	retired, err := s.index.RetiredFiles(ctx, repo.String(), cut, now.Add(-deleteLease), files)
	if err != nil {
		return 0, false, err
	}
	if len(retired) == 0 {
		s.refreshDue(ctx, repo, now, cut)
		return 0, false, nil
	}
	oldest := now.Sub(retired[0].At)
	s.seeDue(repo, oldest)
	due := make([]string, len(retired))
	held := map[string]bool{}
	for i, r := range retired {
		due[i] = r.Key
		if strings.HasPrefix(r.Key, SearchPrefix) && r.At.After(now.Add(-SearchAbsentHold)) {
			held[r.Key] = true
		}
	}
	deleted, err := s.collectDue(ctx, repo, prefix, due, held, now, cut)
	if deleted > 0 {
		s.reportDue(repo, deleted, len(due) >= files, oldest)
	}
	if err != nil {
		return len(due), false, err
	}
	s.refreshDue(ctx, repo, now, cut)
	return len(due), len(due) >= files, nil
}

func (s *Service) refreshDue(ctx context.Context, repo Repo, now, cut time.Time) {
	rest, err := s.index.RetiredFiles(ctx, repo.String(), cut, now.Add(time.Hour), 1)
	if err != nil {
		return
	}
	if len(rest) == 0 {
		s.seeDue(repo, 0)
		return
	}
	s.seeDue(repo, now.Sub(rest[0].At))
}

// SearchPrefix starts the key of every file of a search index, relative to the prefix of its repository.
const SearchPrefix = "search/"

// SearchAbsentHold is how long collect keeps the record of a retired search file that it does not find: a job may
// upload the file after it was recorded, for as long as an upload can run late, so the record must outlive it.
const SearchAbsentHold = 24 * time.Hour

// collectBatch is the most retired files that one step of collect takes. A pass repeats the step while it finds that many.
const collectBatch = 4096

// collectDue deletes the files of due, which are retired and past the grace, by the rule of collect.
func (s *Service) collectDue(ctx context.Context, repo Repo, prefix string, due []string, absentHeld map[string]bool, now, cut time.Time) (deleted int, err error) {
	versions := make(map[string]string, len(due))
	for _, key := range due {
		v, err := s.st.Version(ctx, prefix+"/"+key)
		if errors.Is(err, bucket.ErrNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		versions[key] = v
	}
	taken, err := s.index.BeginDelete(ctx, repo.String(), due, now, now.Add(-deleteLease), cut)
	if err != nil {
		return 0, err
	}
	if len(taken) == 0 {
		return 0, nil
	}
	ctx, end := StartRootSpan(ctx, "vcs.maintain.collect", attribute.Int("files", len(taken)))
	defer func() { end(err, attribute.Int64("deleted", int64(deleted))) }()
	m, _, err := s.loadManifest(ctx, repo)
	if err != nil {
		return 0, err
	}
	held, err := s.heldPacks(ctx, prefix, m.Layers)
	if err != nil {
		return 0, err
	}
	keys := map[string]bool{}
	for _, p := range held {
		keys[p.FileKey()], keys[p.IdxKey()] = true, true
	}
	for _, e := range m.Layers {
		keys[e.Key] = true
		if e.Graph != "" {
			keys[e.Graph] = true
		}
		if e.Sizes != "" {
			keys[e.Sizes] = true
		}
	}
	done := make([]string, 0, len(taken))
	for _, key := range taken {
		ranged := strings.HasSuffix(key, ".pack") || strings.HasSuffix(key, ".npack") || strings.HasSuffix(key, ".chunk")
		if keys[key] {
			done = append(done, key)
			continue
		}
		v, ok := versions[key]
		if !ok && absentHeld[key] {
			continue
		}
		if ok {
			if err := s.st.Delete(ctx, prefix+"/"+key, v); errors.Is(err, bucket.ErrChanged) {
				continue
			} else if err != nil {
				return deleted, err
			}
			deleted++
		}
		done = append(done, key)
		if ranged {
			s.rcache.dropPack(prefix + "/" + key)
		}
		s.stats.deleted.Add(1)
	}
	if err := s.index.ForgetRetired(ctx, repo.String(), done); err != nil {
		return deleted, err
	}
	// A late writer cannot renew a record while we hold it for deletion. Check after we release it.
	var late []string
	for _, key := range done {
		if _, seen := versions[key]; seen || !strings.HasPrefix(key, "layerchunks/") {
			continue
		}
		if _, err := s.st.Version(ctx, prefix+"/"+key); !errors.Is(err, bucket.ErrNotFound) {
			late = append(late, key)
		}
	}
	if len(late) != 0 {
		return deleted, s.index.RetireFiles(ctx, repo.String(), late, now)
	}
	return deleted, nil
}
