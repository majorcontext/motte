package metatest

import (
	"slices"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
)

func purgeAll(t *testing.T, s meta.Store, rt string) {
	t.Helper()
	for after := ""; ; {
		res, err := s.PurgeRepo(ctx, rt, 100, after)
		ok(t, err)
		if res.Changed == 0 && res.Tokens == "" {
			return
		}
		after = res.Tokens
	}
}

func flushAfterScrub(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	rt := text(pa)
	ids := seedRepo(t, s, pa, 1)
	ws := ids[0]
	tombstone(t, s, pa, t0)
	purgeAll(t, s, rt)
	is(t, s.Flush(ctx, ws, 1, 2, "", opB, commitB), meta.ErrRepoDeleted)
	is(t, s.Report(ctx, ws, 1, rt, 2, "", opB, commitB), meta.ErrRepoDeleted)
	if got, err := s.RepoWorkspaces(ctx, rt, "", 10); err != nil || !slices.Equal(got, ids) {
		t.Errorf("workspaces = %v, %v, want %v", got, err, ids)
	}
	_, err := s.OpHeads(ctx, ws)
	is(t, err, meta.ErrNotFound)
	is(t, s.Flush(ctx, "unknown"+sfx, 1, 1, "", opA, commitA), meta.ErrNotFound)
}

func ackAndBeginDeleteRefuse(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	rt := text(pa)
	ids := seedRepo(t, s, pa, 2)
	ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
	if got, err := s.ClaimLands(ctx, rt, landRef, "leader", t0, 1); err != nil || len(got) != 1 {
		t.Fatalf("claim lands = %v, %v", got, err)
	}
	ok(t, s.FinishLands(ctx, rt, landRef, "leader", t0, []meta.LandDone{{ID: "l0", Result: "r", Landed: true}}))
	tombstone(t, s, pa, t0)
	before := readState(s, pa, ids)
	is(t, s.AckLand(ctx, rt, "l0"), meta.ErrRepoDeleted)
	keys, err := s.BeginDelete(ctx, rt, []string{"k0", "k1"}, t0.Add(2*time.Hour), t0.Add(time.Hour), t0.Add(time.Hour))
	is(t, err, meta.ErrRepoDeleted)
	if len(keys) != 0 {
		t.Errorf("BeginDelete marked %v of a deleted repo", keys)
	}
	if after := readState(s, pa, ids); after != before {
		t.Errorf("a refused write changed a row:\nbefore %s\nafter  %s", before, after)
	}
}

func removalsAfterTombstone(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	rt := text(pa)
	ids := seedRepo(t, s, pa, 1)
	ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
	tombstone(t, s, pa, t0)
	before := readState(s, pa, ids)
	ok(t, s.ReleaseLandLease(ctx, rt, landRef, "leader"))
	ok(t, s.ReleaseLandLease(ctx, rt, "never", "leader"))
	ok(t, s.Delete(ctx, ids[0]))
	ok(t, s.Delete(ctx, "unknown"+sfx))
	if after := readState(s, pa, ids); after != before {
		t.Errorf("a removal changed a row:\nbefore %s\nafter  %s", before, after)
	}
	is(t, acquire(s, rt, landRef, "leader", t0.Add(time.Second), t0.Add(lease)), meta.ErrRepoDeleted)
}

func reassignAfterTombstone(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	seedRepo(t, s, pa, 1)
	seedRepo(t, s, pb, 1)
	seedSubscription(t, s, pa)
	id := pa + "-sub"
	tombstone(t, s, pa, t0)
	for _, to := range []string{"", text(pb)} {
		_, err := s.UpdateSubscription(ctx, meta.Subscription{ID: id, URL: "https://example.test/h2", Secret: "s", Repo: to})
		is(t, err, meta.ErrRepoDeleted)
	}
	subs, err := s.Subscriptions(ctx)
	ok(t, err)
	for _, sub := range subs {
		if sub.ID == id && (sub.Repo != text(pa) || sub.URL != "https://example.test/h") {
			t.Errorf("a refused update changed the subscription to %+v", sub)
		}
	}
}
