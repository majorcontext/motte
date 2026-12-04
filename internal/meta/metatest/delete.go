package metatest

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
)

var deleteCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"the tombstone writes two rows and touches nothing else", tombstoneTouchesNothing},
	{"a repeat of DeleteRepo returns the first tombstone and an unknown path writes nothing", deleteRepoRepeats},
	{"every fenced write answers ErrRepoDeleted after the tombstone and changes no row", fencedWritesRefuse},
	{"Repo, CreateRepo and ManifestRepos answer for a deleted repo", deletedRepoReads},
	{"PurgeRepo removes every row of the repo in pages, spares another repo and revokes an emptied token", purgeRepoRules},
	{"PurgeRepo counts the cascaded cursors of a subscription", purgeCountsCursors},
	{"FinishRepoDelete keeps the workspace ids and the tombstone", finishKeepsTombstone},
	{"tombstones list oldest first, advance a cursor, and workspaces list in byte order", deletionListing},
}

const (
	pathA = "repo_A"
	pathB = "repo_B"
)

func text(path string) string { return "native:" + path }

// seedRepo creates the repo path with its ref main, n more refs, n workspaces that hold ops, n queued lands, n retired
// files, a manifest, protected refs and a token. It returns the ids of the workspaces.
func seedRepo(t *testing.T, s meta.Store, path string, n int) []string {
	t.Helper()
	rt := text(path)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	ok(t, s.SetProtectedRefs(ctx, rt, []string{"main"}))
	_, err := s.SwapManifest(ctx, rt, 0, []byte("manifest"))
	ok(t, err)
	ok(t, s.CreateUserToken(ctx, "h-"+path, meta.UserToken{ID: "ut-" + path, Principal: "a@b", Scope: "write", Repos: []string{rt}}))
	var ids []string
	for i := range n {
		ws := fmt.Sprintf("%s-ws%d", path, i)
		ids = append(ids, ws)
		_, err := s.Claim(ctx, ws, 1, "o1", rt)
		ok(t, err)
		ok(t, s.Report(ctx, ws, 1, rt, 1, "", opA, commitA))
		_, err = s.SwapOpHeads(ctx, ws, 1, rt, 0, []string{opA})
		ok(t, err)
		_, err = s.MergeRef(ctx, rt, fmt.Sprintf("b%d", i), 0, commitB)
		ok(t, err)
		_, err = s.EnqueueLand(ctx, meta.LandRequest{ID: fmt.Sprintf("l%d", i), Repo: rt, Ref: landRef, Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
		ok(t, err)
		ok(t, s.RetireFiles(ctx, rt, []string{fmt.Sprintf("k%d", i)}, t0))
	}
	return ids
}

func seedSubscription(t *testing.T, s meta.Store, path string) {
	t.Helper()
	_, err := s.CreateSubscription(ctx, meta.Subscription{ID: path + "-sub", URL: "https://example.test/h", Secret: "s", Repo: text(path)})
	ok(t, err)
}

func tombstone(t *testing.T, s meta.Store, path string, at time.Time) meta.RepoDeletion {
	t.Helper()
	d, err := s.DeleteRepo(ctx, path, text(path), at)
	ok(t, err)
	return d
}

// readState renders every row of repo that a read of the interface reaches.
func readState(s meta.Store, path string, wsIDs []string) string {
	rt := text(path)
	var out []any
	add := func(v any, err error) { out = append(out, v, fmt.Sprint(err)) }
	add(s.Refs(ctx, rt))
	add(s.ProtectedRefs(ctx, rt))
	add(s.Manifest(ctx, rt))
	add(s.RetiredFiles(ctx, rt, t0.Add(time.Hour), t0.Add(time.Hour), 100))
	add(s.Events(ctx, meta.Partition(rt, landRef), 0, 1000))
	add(s.EventHeads(ctx))
	subs, err := s.Subscriptions(ctx)
	out = append(out, slices.DeleteFunc(subs, func(x meta.Subscription) bool { return x.Repo != rt }), fmt.Sprint(err))
	add(s.RepoWorkspaces(ctx, rt, "", 100))
	for _, ws := range wsIDs {
		add(s.OpHeads(ctx, ws))
	}
	for _, id := range []string{"l0", "l1", "l2"} {
		add(s.LandItem(ctx, rt, id))
	}
	return fmt.Sprintf("%+v", out)
}

func tombstoneTouchesNothing(t *testing.T, s meta.Store) {
	ids := seedRepo(t, s, pathA, 2)
	seedSubscription(t, s, pathA)
	before := readState(s, pathA, ids)
	tokens, err := s.UserTokens(ctx)
	ok(t, err)
	d := tombstone(t, s, pathA, t0)
	if d.Repo != text(pathA) || !d.DeletedAt.Equal(t0) || !d.FinishedAt.IsZero() || d.Cursor != "" {
		t.Errorf("tombstone = %+v, want repo %s deleted at %v, unfinished, no cursor", d, text(pathA), t0)
	}
	if after := readState(s, pathA, ids); after != before {
		t.Errorf("rows changed by the tombstone:\nbefore %s\nafter  %s", before, after)
	}
	if got, err := s.UserTokens(ctx); err != nil || fmt.Sprint(got) != fmt.Sprint(tokens) {
		t.Errorf("tokens = %v, %v after the tombstone, want %v", got, err, tokens)
	}
	list, err := s.RepoDeletions(ctx)
	ok(t, err)
	if len(list) != 1 || list[0] != d {
		t.Errorf("RepoDeletions = %+v, want only %+v", list, d)
	}
	repos, err := s.Repos(ctx)
	ok(t, err)
	if len(repos) != 0 {
		t.Errorf("Repos = %+v, want none", repos)
	}
}

func deleteRepoRepeats(t *testing.T, s meta.Store) {
	seedRepo(t, s, pathA, 0)
	first := tombstone(t, s, pathA, t0)
	if again := tombstone(t, s, pathA, t0.Add(time.Hour)); again != first {
		t.Errorf("repeat = %+v, want the first tombstone %+v", again, first)
	}
	ok(t, s.FinishRepoDelete(ctx, text(pathA), t0.Add(2*time.Hour)))
	if again := tombstone(t, s, pathA, t0.Add(3*time.Hour)); !again.DeletedAt.Equal(t0) || !again.FinishedAt.Equal(t0.Add(2*time.Hour)) {
		t.Errorf("repeat after finish = %+v, want deleted at %v and finished at %v", again, t0, t0.Add(2*time.Hour))
	}
	_, err := s.DeleteRepo(ctx, "repo_none", text("repo_none"), t0)
	is(t, err, meta.ErrNotFound)
	if errors.Is(err, meta.ErrRepoDeleted) {
		t.Error("an unknown path answered ErrRepoDeleted")
	}
	if list, _ := s.RepoDeletions(ctx); len(list) != 0 {
		t.Errorf("RepoDeletions = %+v, want none: the first is finished and the unknown path wrote nothing", list)
	}
	_, err = s.Repo(ctx, "repo_none")
	is(t, err, meta.ErrNotFound)
}

func fencedWritesRefuse(t *testing.T, s meta.Store) {
	rt := text(pathA)
	ids := seedRepo(t, s, pathA, 2)
	seedSubscription(t, s, pathA)
	ws := ids[0]
	ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
	if got, err := s.ClaimLands(ctx, rt, landRef, "leader", t0, 1); err != nil || len(got) != 1 {
		t.Fatalf("claim lands = %v, %v", got, err)
	}
	_, err := s.CreateSubscription(ctx, meta.Subscription{ID: "free", URL: "https://example.test/h", Secret: "s"})
	ok(t, err)
	tombstone(t, s, pathA, t0)
	before := readState(s, pathA, ids)
	move := meta.LandMove{Repo: rt, Ref: landRef, Old: commitA, New: commitC, Kind: meta.WriterMerge,
		Rows: []meta.LandLogRow{{Old: commitA, New: commitC}}, Results: []meta.LandDone{{ID: "l0", Result: "r", Landed: true}}}
	for _, c := range []struct {
		name string
		fn   func() error
	}{
		{"create repo of the same path", func() error { return s.CreateRepo(ctx, meta.Repo{Path: pathA, Name: "n", Owner: "o"}, rt, commitA) }},
		{"create repo of the same text", func() error { return s.CreateRepo(ctx, meta.Repo{Path: "repo_Z", Name: "n", Owner: "o"}, rt, commitA) }},
		{"claim of a workspace", func() error { _, err := s.Claim(ctx, ws, 2, "o1", rt); return err }},
		{"claim of a new workspace", func() error { _, err := s.Claim(ctx, "ws-new", 1, "o1", rt); return err }},
		{"live", func() error { return s.Live(ctx, ws, 1, rt) }},
		{"report", func() error { return s.Report(ctx, ws, 1, rt, 2, "", opB, commitB) }},
		{"flush", func() error { return s.Flush(ctx, ws, 1, 2, "", opB, commitB) }},
		{"swap op heads", func() error { _, err := s.SwapOpHeads(ctx, ws, 1, rt, 1, []string{opB}); return err }},
		{"swap op heads of a new workspace", func() error { _, err := s.SwapOpHeads(ctx, ids[1], 1, rt, 0, []string{opB}); return err }},
		{"swap ref", func() error { _, err := s.SwapRef(ctx, ws, 1, rt, "main", 1, commitB); return err }},
		{"create ref", func() error { _, err := s.SwapRef(ctx, ws, 1, rt, "new", 0, commitB); return err }},
		{"delete ref", func() error { return s.DeleteRef(ctx, ws, 1, rt, "b0", 1) }},
		{"merge ref", func() error { _, err := s.MergeRef(ctx, rt, "main", 1, commitB); return err }},
		{"merge create ref", func() error { _, err := s.MergeRef(ctx, rt, "new", 0, commitB); return err }},
		{"merge delete ref", func() error { return s.MergeDeleteRef(ctx, rt, "b0", 1) }},
		{"update ref", func() error { _, err := s.UpdateRef(ctx, rt, "main", commitA, commitB, meta.WriterMerge); return err }},
		{"update create ref", func() error { _, err := s.UpdateRef(ctx, rt, "new", "", commitB, meta.WriterMerge); return err }},
		{"update delete ref", func() error { _, err := s.UpdateRef(ctx, rt, "main", commitA, "", meta.WriterMerge); return err }},
		{"set protected refs", func() error { return s.SetProtectedRefs(ctx, rt, []string{"x"}) }},
		{"swap manifest", func() error { _, err := s.SwapManifest(ctx, rt, 1, []byte("new")); return err }},
		{"retire files", func() error { return s.RetireFiles(ctx, rt, []string{"k9"}, t0) }},
		{"enqueue land", func() error {
			_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "l9", Repo: rt, Ref: landRef, Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
			return err
		}},
		{"enqueue an accepted land again", func() error {
			_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "l0", Repo: rt, Ref: landRef, Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
			return err
		}},
		{"renew a land lease", func() error { return acquire(s, rt, landRef, "leader", t0.Add(time.Second), t0.Add(time.Minute)) }},
		{"acquire a land lease of a new ref", func() error { return acquire(s, rt, "other", "leader", t0, t0.Add(time.Minute)) }},
		{"claim lands", func() error { _, err := s.ClaimLands(ctx, rt, landRef, "leader", t0, 5); return err }},
		{"land ref", func() error { _, err := s.LandRef(ctx, move, "leader", t0); return err }},
		{"finish lands", func() error {
			return s.FinishLands(ctx, rt, landRef, "leader", t0, []meta.LandDone{{ID: "l0", Result: "r"}})
		}},
		{"create subscription with the repo", func() error {
			_, err := s.CreateSubscription(ctx, meta.Subscription{ID: "new", URL: "https://example.test/h", Secret: "s", Repo: rt})
			return err
		}},
		{"update subscription to the repo", func() error {
			_, err := s.UpdateSubscription(ctx, meta.Subscription{ID: "free", URL: "https://example.test/h", Secret: "s", Repo: rt})
			return err
		}},
		{"create user token with the repo", func() error {
			return s.CreateUserToken(ctx, "h-new", meta.UserToken{ID: "ut-new", Principal: "a@b", Scope: "read", Repos: []string{text(pathB), rt}})
		}},
	} {
		if err := c.fn(); !errors.Is(err, meta.ErrRepoDeleted) {
			t.Errorf("%s = %v, want ErrRepoDeleted", c.name, err)
		}
	}
	if after := readState(s, pathA, ids); after != before {
		t.Errorf("a refused write changed a row:\nbefore %s\nafter  %s", before, after)
	}
	if _, err := s.UserTokenByHash(ctx, "h-new"); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("token of a refused create = %v, want ErrNotFound", err)
	}
}

func deletedRepoReads(t *testing.T, s meta.Store) {
	seedRepo(t, s, pathA, 0)
	seedRepo(t, s, pathB, 0)
	if m, _ := s.ManifestRepos(ctx); !slices.Equal(m, []string{text(pathA), text(pathB)}) {
		t.Fatalf("ManifestRepos = %v before the delete", m)
	}
	tombstone(t, s, pathA, t0)
	_, err := s.Repo(ctx, pathA)
	is(t, err, meta.ErrRepoDeleted)
	is(t, err, meta.ErrNotFound)
	if r, err := s.Repo(ctx, pathB); err != nil || r.Path != pathB {
		t.Errorf("Repo(B) = %+v, %v after the delete of A", r, err)
	}
	if m, _ := s.ManifestRepos(ctx); !slices.Equal(m, []string{text(pathB)}) {
		t.Errorf("ManifestRepos = %v, want only %s", m, text(pathB))
	}
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: "repo_C", Name: "c", Owner: "o"}, text("repo_C"), commitA))
	_, err = s.MergeRef(ctx, text(pathB), "x", 0, commitB)
	ok(t, err)
}

func purgeRepoRules(t *testing.T, s meta.Store) {
	rtA, rtB := text(pathA), text(pathB)
	idsA := seedRepo(t, s, pathA, 5)
	idsB := seedRepo(t, s, pathB, 3)
	seedSubscription(t, s, pathA)
	seedSubscription(t, s, pathB)
	ok(t, s.CreateUserToken(ctx, "h-mix", meta.UserToken{ID: "ut-mix", Principal: "a@b", Scope: "write", Repos: []string{rtA, rtB}}))
	ok(t, s.CreateUserToken(ctx, "h-admin", meta.UserToken{ID: "ut-admin", Principal: "a@b", Scope: "admin"}))
	_, err := s.PurgeRepo(ctx, rtA, 10, "")
	is(t, err, meta.ErrNotFound)
	tombstone(t, s, pathA, t0)
	stateB := readState(s, pathB, idsB)

	refs, _ := s.Refs(ctx, rtA)
	res, err := s.PurgeRepo(ctx, rtA, 1, "")
	ok(t, err)
	if now, _ := s.Refs(ctx, rtA); len(refs)-len(now) != 1 || res.Changed == 0 {
		t.Errorf("a purge with limit 1 removed %d of %d refs, changed %d, want exactly one ref", len(refs)-len(now), len(refs), res.Changed)
	}
	var examined []string
	for after := res.Tokens; after != ""; {
		examined = append(examined, after)
		res, err = s.PurgeRepo(ctx, rtA, 1, after)
		ok(t, err)
		after = res.Tokens
	}
	if !slices.IsSorted(examined) || len(examined) < 2 {
		t.Errorf("token continuations = %v, want at least two in id order", examined)
	}
	for after := ""; ; after = res.Tokens {
		res, err = s.PurgeRepo(ctx, rtA, 2, after)
		ok(t, err)
		if res.Changed == 0 && res.Tokens == "" {
			break
		}
	}
	if res, err := s.PurgeRepo(ctx, rtA, 1000, ""); err != nil || res.Changed != 0 || res.Tokens != "" {
		t.Errorf("a purge of a purged repo = %+v, %v, want no change and no continuation", res, err)
	}
	assertPurged(t, s, rtA, idsA)
	if got := readState(s, pathB, idsB); got != stateB {
		t.Errorf("the purge of A changed B:\nbefore %s\nafter  %s", stateB, got)
	}
	for _, c := range []struct {
		hash   string
		repos  []string
		revoke bool
	}{{"h-" + pathA, nil, true}, {"h-mix", []string{rtB}, false}, {"h-" + pathB, []string{rtB}, false}, {"h-admin", nil, false}} {
		got, err := s.UserTokenByHash(ctx, c.hash)
		ok(t, err)
		if got.RevokedAt.IsZero() == c.revoke || !slices.Equal(got.Repos, c.repos) {
			t.Errorf("token %s = repos %v revoked %v, want repos %v revoked %v", c.hash, got.Repos, !got.RevokedAt.IsZero(), c.repos, c.revoke)
		}
	}
	subs, _ := s.Subscriptions(ctx)
	if len(subs) != 1 || subs[0].Repo != rtB {
		t.Errorf("subscriptions = %+v, want only that of B", subs)
	}
}

func assertPurged(t *testing.T, s meta.Store, rt string, wsIDs []string) {
	t.Helper()
	if refs, _ := s.Refs(ctx, rt); len(refs) != 0 {
		t.Errorf("refs = %v after the purge", refs)
	}
	if p, _ := s.ProtectedRefs(ctx, rt); len(p) != 0 {
		t.Errorf("protected refs = %v after the purge", p)
	}
	if _, err := s.Manifest(ctx, rt); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("manifest error = %v after the purge, want ErrNotFound", err)
	}
	if r, _ := s.RetiredFiles(ctx, rt, t0.Add(time.Hour), t0.Add(time.Hour), 100); len(r) != 0 {
		t.Errorf("retired files = %v after the purge", r)
	}
	for _, ws := range wsIDs {
		if _, err := s.OpHeads(ctx, ws); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("op heads of %s error = %v after the purge, want ErrNotFound", ws, err)
		}
	}
	for i := range wsIDs {
		if _, err := s.LandItem(ctx, rt, fmt.Sprintf("l%d", i)); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("land l%d error = %v after the purge, want ErrNotFound", i, err)
		}
	}
	for p := range meta.Partitions {
		evs, err := s.Events(ctx, p, 0, 1000)
		ok(t, err)
		if slices.ContainsFunc(evs, func(e meta.Event) bool { return e.Repo == rt }) {
			t.Errorf("partition %d keeps an event of %s after the purge", p, rt)
		}
	}
	if got, _ := s.RepoWorkspaces(ctx, rt, "", 100); !slices.Equal(got, wsIDs) {
		t.Errorf("workspaces = %v, want %v: the purge keeps their ids", got, wsIDs)
	}
}

func purgeCountsCursors(t *testing.T, s meta.Store) {
	seedRepo(t, s, pathA, 1)
	seedRepo(t, s, pathB, 1)
	seedSubscription(t, s, pathA)
	tombstone(t, s, pathA, t0)
	tombstone(t, s, pathB, t0)
	a, err := s.PurgeRepo(ctx, text(pathA), 1000, "")
	ok(t, err)
	b, err := s.PurgeRepo(ctx, text(pathB), 1000, "")
	ok(t, err)
	if want := 1 + meta.Partitions; a.Changed-b.Changed != want {
		t.Errorf("a repo with a subscription changed %d rows against %d, want %d more: the row and one cursor for each partition", a.Changed, b.Changed, want)
	}
}

func finishKeepsTombstone(t *testing.T, s meta.Store) {
	rt := text(pathA)
	ids := seedRepo(t, s, pathA, 2)
	is(t, s.FinishRepoDelete(ctx, rt, t0), meta.ErrNotFound)
	tombstone(t, s, pathA, t0)
	ok(t, s.FinishRepoDelete(ctx, rt, t0.Add(time.Minute)))
	ok(t, s.FinishRepoDelete(ctx, rt, t0.Add(time.Hour)))
	got, err := s.RepoWorkspaces(ctx, rt, "", 10)
	ok(t, err)
	if !slices.Equal(got, ids) {
		t.Errorf("workspaces = %v, want %v", got, ids)
	}
	if list, _ := s.RepoDeletions(ctx); len(list) != 0 {
		t.Errorf("RepoDeletions = %+v, want none: a finished tombstone leaves the list", list)
	}
	if d := tombstone(t, s, pathA, t0.Add(2*time.Hour)); !d.FinishedAt.Equal(t0.Add(time.Minute)) {
		t.Errorf("finished at %v, want the first time %v", d.FinishedAt, t0.Add(time.Minute))
	}
	is(t, s.AdvanceRepoDelete(ctx, rt, "c"), meta.ErrNotFound)
	if res, err := s.PurgeRepo(ctx, rt, 1000, ""); err != nil || res.Changed == 0 {
		t.Errorf("purge after finish = %+v, %v, want the rows to go: finish ends no work", res, err)
	}
	_, err = s.Claim(ctx, ids[0], 2, "o1", rt)
	is(t, err, meta.ErrRepoDeleted)
}

func deletionListing(t *testing.T, s meta.Store) {
	for _, p := range []string{"repo_c", "repo_b", "repo_a"} {
		seedRepo(t, s, p, 0)
	}
	tombstone(t, s, "repo_c", t0)
	tombstone(t, s, "repo_b", t0.Add(time.Second))
	tombstone(t, s, "repo_a", t0.Add(time.Second))
	ok(t, s.AdvanceRepoDelete(ctx, text("repo_c"), "cursor-1"))
	is(t, s.AdvanceRepoDelete(ctx, text("repo_none"), "x"), meta.ErrNotFound)
	list, err := s.RepoDeletions(ctx)
	ok(t, err)
	var repos, cursors []string
	for _, d := range list {
		repos, cursors = append(repos, d.Repo), append(cursors, d.Cursor)
	}
	if !slices.Equal(repos, []string{text("repo_c"), text("repo_a"), text("repo_b")}) || !slices.Equal(cursors, []string{"cursor-1", "", ""}) {
		t.Errorf("RepoDeletions repos %v cursors %v, want oldest first with ties by text and the stored cursor", repos, cursors)
	}

	rt := text(pathA)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: pathA, Name: "a", Owner: "o"}, rt, commitA))
	want := []string{"B1", "a1", "a2", "b1", "ws"}
	for _, id := range append(slices.Clone(want), "other") {
		repo := rt
		if id == "other" {
			repo = text(pathB)
		}
		_, err := s.Claim(ctx, id, 1, "o1", repo)
		ok(t, err)
	}
	var got []string
	for after := ""; ; {
		page, err := s.RepoWorkspaces(ctx, rt, after, 2)
		ok(t, err)
		if len(page) == 0 {
			break
		}
		got, after = append(got, page...), page[len(page)-1]
	}
	if !slices.Equal(got, want) {
		t.Errorf("workspaces = %v, want %v in byte order and none of another repo", got, want)
	}
}
