package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/repos"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/meta"
)

const (
	sweepKeys       = 4096
	sweepWorkspaces = 256
	sweepRows       = 500
	sweepBudget     = 20 * time.Second
)

func (s *Server) deleteRepo(w http.ResponseWriter, r *http.Request, _ call) error {
	path := r.PathValue("path")
	d, err := s.index.DeleteRepo(r.Context(), path, repos.Text(path), s.clock.Now())
	if err != nil {
		return err
	}
	s.gone.Store(repos.Text(path), struct{}{})
	if !d.FinishedAt.IsZero() {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	s.writeJSON(w, http.StatusAccepted, api.DeleteRepoResponse{Path: path, State: "deleting"})
	return nil
}

// evictDeleted marks repo as deleted and, once for each repo, drops its local caches and those of its workspaces,
// which the cleanup of another replica cannot reach. The caller has read the tombstone of exactly this repo.
func (s *Server) evictDeleted(ctx context.Context, repo store.Repo) {
	text := repo.String()
	s.gone.Store(text, struct{}{})
	if _, done := s.evicted.LoadOrStore(text, struct{}{}); done {
		return
	}
	var all []string
	for after := ""; ; {
		page, err := s.index.RepoWorkspaces(ctx, text, after, sweepWorkspaces)
		if err != nil {
			s.evicted.Delete(text)
			break
		}
		all = append(all, page...)
		if len(page) < sweepWorkspaces {
			break
		}
		after = page[len(page)-1]
	}
	s.objects.Forget(repo, all)
}

// confirmDeleted evicts repo when meta holds its tombstone. An ErrRepoDeleted that names a workspace or another repo
// never reaches it.
func (s *Server) confirmDeleted(ctx context.Context, repo store.Repo) {
	if repo.Prefix != repos.Prefix {
		return
	}
	if _, err := s.index.Repo(ctx, repo.Path); errors.Is(err, meta.ErrRepoDeleted) {
		s.evictDeleted(ctx, repo)
	}
}

func (s *Server) repoDeleted(ctx context.Context, text string) (bool, error) {
	repo, err := store.ParseRepo(text)
	if err != nil || repo.Prefix != repos.Prefix {
		return false, nil
	}
	if _, ok := s.gone.Load(text); ok {
		return true, nil
	}
	switch _, err := s.index.Repo(ctx, repo.Path); {
	case errors.Is(err, meta.ErrRepoDeleted):
		s.evictDeleted(ctx, repo)
		return true, nil
	case err == nil, errors.Is(err, meta.ErrNotFound):
		return false, nil
	default:
		return false, err
	}
}

// Sweep runs on every replica, whatever the setting of Compact.
func (s *Server) Sweep(ctx context.Context) {
	for {
		s.sweepPass(ctx)
		if clock.Wait(ctx, s.clock, s.compaction.Interval) != nil {
			return
		}
	}
}

func (s *Server) sweepPass(ctx context.Context) {
	pending, err := s.index.RepoDeletions(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "repository delete could not list tombstones", "error", logSafe(err))
		}
		return
	}
	s.pending.Store(int64(len(pending)))
	for _, d := range pending {
		if err := s.sweepRepo(ctx, d); err != nil && ctx.Err() == nil {
			s.logger.WarnContext(ctx, "repository delete step failed", "repo", d.Repo, "error", logSafe(err))
		}
	}
}

// sweepCursor is where a delete stopped. Phase is "keys", "ops" or "rows". Only a verifying scan that found nothing
// finishes the delete.
type sweepCursor struct {
	Phase   string `json:"phase"`
	After   string `json:"after,omitempty"`
	WSAfter string `json:"ws_after,omitempty"`
	Token   string `json:"token,omitempty"`
	Verify  bool   `json:"verify,omitempty"`
	Dirty   bool   `json:"dirty,omitempty"`
}

type sweepRun struct {
	d      meta.RepoDeletion
	repo   store.Repo
	cur    sweepCursor
	keys   int
	spaces int
	rows   bool
	seen   []string
}

func (s *Server) sweepRepo(ctx context.Context, d meta.RepoDeletion) error {
	repo, err := store.ParseRepo(d.Repo)
	if err != nil {
		return nil
	}
	run := &sweepRun{d: d, repo: repo, cur: sweepCursor{Phase: "keys"}}
	if d.Cursor != "" {
		if err := json.Unmarshal([]byte(d.Cursor), &run.cur); err != nil {
			run.cur = sweepCursor{Phase: "keys"}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, sweepBudget)
	defer cancel()
	return s.objects.WithRepoLock(ctx, repo, func() error {
		defer func() { s.objects.Forget(repo, run.seen) }()
		return s.sweepLoop(ctx, run)
	})
}

func (s *Server) sweepLoop(ctx context.Context, run *sweepRun) error {
	for {
		done, err := s.sweepStep(ctx, run)
		if err != nil {
			return err
		}
		if err := s.saveSweep(ctx, run); err != nil {
			return err
		}
		if done {
			return s.endScan(ctx, run)
		}
		if run.rows || run.keys >= sweepKeys || run.spaces >= sweepWorkspaces || ctx.Err() != nil {
			return nil
		}
	}
}

func (s *Server) saveSweep(ctx context.Context, run *sweepRun) error {
	raw, err := json.Marshal(run.cur)
	if err != nil {
		return err
	}
	return s.index.AdvanceRepoDelete(ctx, run.d.Repo, string(raw))
}

func (s *Server) endScan(ctx context.Context, run *sweepRun) error {
	if run.cur.Verify && !run.cur.Dirty {
		if err := s.index.FinishRepoDelete(ctx, run.d.Repo, s.clock.Now()); err != nil {
			return err
		}
		s.finished.Add(1)
		return nil
	}
	verify := !s.clock.Now().Before(run.d.DeletedAt.Add(s.compaction.Grace))
	run.cur = sweepCursor{Phase: "keys", Verify: verify}
	return s.saveSweep(ctx, run)
}

func (s *Server) sweepStep(ctx context.Context, run *sweepRun) (bool, error) {
	switch run.cur.Phase {
	case "keys":
		last, n, err := s.objects.PurgeRepoKeys(ctx, run.repo, run.cur.After, min(sweepKeys-run.keys, 1000))
		if err != nil {
			return false, err
		}
		run.keys += n
		run.cur.Dirty = run.cur.Dirty || n > 0
		run.cur.After = last
		if n == 0 {
			run.cur.Phase, run.cur.After = "ops", ""
		}
	case "ops":
		return false, s.sweepOps(ctx, run)
	default:
		return s.sweepRows(ctx, run)
	}
	return false, nil
}

func (s *Server) sweepOps(ctx context.Context, run *sweepRun) error {
	ws, err := s.index.RepoWorkspaces(ctx, run.d.Repo, run.cur.WSAfter, min(sweepWorkspaces-run.spaces, 64))
	if err != nil {
		return err
	}
	if len(ws) == 0 {
		run.cur.Phase, run.cur.After, run.cur.WSAfter = "rows", "", ""
		return nil
	}
	for _, id := range ws {
		for run.keys < sweepKeys {
			last, n, err := s.objects.PurgeOpKeys(ctx, id, run.cur.After, min(sweepKeys-run.keys, 1000))
			if err != nil {
				return err
			}
			run.keys += n
			run.cur.Dirty = run.cur.Dirty || n > 0
			run.cur.After = last
			if n == 0 {
				break
			}
		}
		if run.keys >= sweepKeys {
			return nil
		}
		run.spaces++
		run.cur.WSAfter, run.cur.After = id, ""
		run.seen = append(run.seen, id)
	}
	return nil
}

func (s *Server) rowsPage() int {
	if n := int(s.sweepPage.Load()); n > 0 {
		return n
	}
	return sweepRows
}

func (s *Server) sweepRows(ctx context.Context, run *sweepRun) (bool, error) {
	run.rows = true
	res, err := s.index.PurgeRepo(ctx, run.d.Repo, s.rowsPage(), run.cur.Token)
	if err != nil {
		return false, err
	}
	run.cur.Dirty = run.cur.Dirty || res.Changed > 0
	run.cur.Token = res.Tokens
	return res.Changed == 0 && res.Tokens == "", nil
}

// purgeDeleted removes keys for a land leader, which cannot name the keys that PutObjects stored.
func (s *Server) purgeDeleted(ctx context.Context, repo store.Repo) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sweepBudget)
	defer cancel()
	for after, total := "", 0; total < sweepKeys; {
		last, n, err := s.objects.PurgeRepoKeys(ctx, repo, after, min(sweepKeys-total, 1000))
		if err != nil || n == 0 {
			break
		}
		after, total = last, total+n
	}
	s.objects.Forget(repo, nil)
}
