package metatest

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var deleteCases = []struct {
	name string
	fn   func(*testing.T, meta.Store, string)
}{
	{"the tombstone writes two rows and touches nothing else", tombstoneTouchesNothing},
	{"a repeat of DeleteRepo returns the first tombstone and an unknown path writes nothing", deleteRepoRepeats},
	{"every fenced write answers ErrRepoDeleted after the tombstone and changes no row", fencedWritesRefuse},
	{"a flush or report of a scrubbed workspace answers ErrRepoDeleted and an unknown workspace ErrNotFound", flushAfterScrub},
	{"AckLand and BeginDelete answer ErrRepoDeleted after the tombstone and change no row", ackAndBeginDeleteRefuse},
	{"a subscription of a deleted repo cannot move to another repo or to none", reassignAfterTombstone},
	{"releasing a lease and deleting a workspace after the tombstone succeed and create no row", removalsAfterTombstone},
	{"Repo, CreateRepo and ManifestRepos answer for a deleted repo", deletedRepoReads},
	{"PurgeRepo removes every row of the repo in pages, spares another repo and revokes an emptied token", purgeRepoRules},
	{"PurgeRepo pages and counts chunk list entries", purgeChunkList},
	{"PurgeRepo counts the cascaded cursors of a subscription", purgeCountsCursors},
	{"FinishRepoDelete keeps the workspace ids and the tombstone", finishKeepsTombstone},
	{"tombstones list oldest first, advance a cursor, and workspaces list in byte order", deletionListing},
}

const (
	pathA = "repo_A"
	pathB = "repo_B"
)

func text(path string) string { return "native:" + path }

func names(sfx string) (string, string) { return pathA + sfx, pathB + sfx }

func ofCase(sfx string, list []string) []string {
	return slices.DeleteFunc(slices.Clone(list), func(x string) bool { return !strings.HasSuffix(x, sfx) })
}

func caseDeletions(s meta.Store, sfx string) ([]meta.RepoDeletion, error) {
	list, err := s.RepoDeletions(ctx)
	return slices.DeleteFunc(list, func(d meta.RepoDeletion) bool { return !strings.HasSuffix(d.Repo, sfx) }), err
}

// seedRepo creates the repo path with its ref main, n more refs, n workspaces that hold ops, n queued lands, n retired
// files, a manifest, protected refs and a token. It returns the ids of the workspaces.
func seedRepo(t *testing.T, s meta.Store, path string, n int) []string {
	t.Helper()
	rt := text(path)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	ok(t, s.SetProtectedRefs(ctx, rt, []string{"main"}, inTime()))
	_, err := s.SwapManifest(ctx, rt, 0, []byte("manifest"))
	ok(t, err)
	_, err = s.SwapSearchManifest(ctx, rt, "main", 0, []byte("search"), nil, nil, t0, time.Now().Add(time.Hour))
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
		_, err = s.PutLayer(ctx, ws, 1, rt, meta.Layer{Key: layerKey(i), Tree: treeA, Files: 3, Bytes: 9})
		ok(t, err)
		ok(t, s.RetireFiles(ctx, rt, []string{layerChunk(i).Object}, t0))
		_, err = s.PutLayerChunk(ctx, ws, 1, rt, layerChunk(i))
		ok(t, err)
		_, err = s.PutLayerChunkList(ctx, ws, 1, rt, layerKey(i), "", []string{layerChunk(i).Name})
		ok(t, err)
	}
	ok(t, s.SetHistoryMark(ctx, rt, commitA, meta.HistoryMark{}))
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
	add(s.RefRules(ctx, rt))
	add(s.HistoryMark(ctx, rt))
	add(s.Manifest(ctx, rt))
	add(s.SearchManifest(ctx, rt, "main"))
	add(s.RetiredFiles(ctx, rt, t0.Add(time.Hour), t0.Add(time.Hour), 100))
	for i := range wsIDs {
		add(s.Layer(ctx, rt, layerKey(i)))
		add(s.LayerChunk(ctx, rt, layerChunk(i).Name))
		add(s.LayerChunkList(ctx, rt, layerKey(i)))
	}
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

func tombstoneTouchesNothing(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	ids := seedRepo(t, s, pa, 2)
	seedSubscription(t, s, pa)
	before := readState(s, pa, ids)
	tokens, err := s.UserTokens(ctx)
	ok(t, err)
	d := tombstone(t, s, pa, t0)
	if d.Repo != text(pa) || !d.DeletedAt.Equal(t0) || !d.FinishedAt.IsZero() || d.Cursor != "" {
		t.Errorf("tombstone = %+v, want repo %s deleted at %v, unfinished, no cursor", d, text(pa), t0)
	}
	if after := readState(s, pa, ids); after != before {
		t.Errorf("rows changed by the tombstone:\nbefore %s\nafter  %s", before, after)
	}
	if got, err := s.UserTokens(ctx); err != nil || fmt.Sprint(got) != fmt.Sprint(tokens) {
		t.Errorf("tokens = %v, %v after the tombstone, want %v", got, err, tokens)
	}
	list, err := caseDeletions(s, sfx)
	ok(t, err)
	if len(list) != 1 || list[0] != d {
		t.Errorf("RepoDeletions = %+v, want only %+v", list, d)
	}
	all, err := s.Repos(ctx)
	ok(t, err)
	repos := slices.DeleteFunc(all, func(r meta.Repo) bool { return !strings.HasSuffix(r.Path, sfx) })
	if len(repos) != 0 {
		t.Errorf("Repos = %+v, want none", repos)
	}
}

func deleteRepoRepeats(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	none := "repo_none" + sfx
	seedRepo(t, s, pa, 0)
	first := tombstone(t, s, pa, t0)
	if again := tombstone(t, s, pa, t0.Add(time.Hour)); again != first {
		t.Errorf("repeat = %+v, want the first tombstone %+v", again, first)
	}
	ok(t, s.FinishRepoDelete(ctx, text(pa), t0.Add(2*time.Hour)))
	if again := tombstone(t, s, pa, t0.Add(3*time.Hour)); !again.DeletedAt.Equal(t0) || !again.FinishedAt.Equal(t0.Add(2*time.Hour)) {
		t.Errorf("repeat after finish = %+v, want deleted at %v and finished at %v", again, t0, t0.Add(2*time.Hour))
	}
	_, err := s.DeleteRepo(ctx, none, text(none), t0)
	is(t, err, meta.ErrNotFound)
	if errors.Is(err, meta.ErrRepoDeleted) {
		t.Error("an unknown path answered ErrRepoDeleted")
	}
	if list, _ := caseDeletions(s, sfx); len(list) != 0 {
		t.Errorf("RepoDeletions = %+v, want none: the first is finished and the unknown path wrote nothing", list)
	}
	_, err = s.Repo(ctx, none)
	is(t, err, meta.ErrNotFound)
}

func fencedWritesRefuse(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	rt := text(pa)
	newWS, free, newSub, newTok, otherPath := "ws-new"+sfx, "free"+sfx, "new"+sfx, "new"+sfx, "repo_Z"+sfx
	ids := seedRepo(t, s, pa, 2)
	seedSubscription(t, s, pa)
	ws := ids[0]
	ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
	if got, err := s.ClaimLands(ctx, rt, landRef, "leader", t0, 1); err != nil || len(got) != 1 {
		t.Fatalf("claim lands = %v, %v", got, err)
	}
	_, err := s.CreateSubscription(ctx, meta.Subscription{ID: free, URL: "https://example.test/h", Secret: "s"})
	ok(t, err)
	tombstone(t, s, pa, t0)
	before := readState(s, pa, ids)
	move := meta.LandMove{Repo: rt, Ref: landRef, Old: commitA, New: commitC, Kind: meta.WriterMerge,
		Rows: []meta.LandLogRow{{Old: commitA, New: commitC}}, Results: []meta.LandDone{{ID: "l0", Result: "r", Landed: true}}}
	for _, c := range []struct {
		name string
		fn   func() error
	}{
		{"create repo of the same path", func() error { return s.CreateRepo(ctx, meta.Repo{Path: pa, Name: "n", Owner: "o"}, rt, commitA) }},
		{"create repo of the same text", func() error { return s.CreateRepo(ctx, meta.Repo{Path: otherPath, Name: "n", Owner: "o"}, rt, commitA) }},
		{"claim of a workspace", func() error { _, err := s.Claim(ctx, ws, 2, "o1", rt); return err }},
		{"claim of a new workspace", func() error { _, err := s.Claim(ctx, newWS, 1, "o1", rt); return err }},
		{"live", func() error { _, err := s.Live(ctx, ws, 1, rt); return err }},
		{"report", func() error { return s.Report(ctx, ws, 1, rt, 2, "", opB, commitB) }},
		{"flush", func() error { return s.Flush(ctx, ws, 1, 2, "", opB, commitB) }},
		{"swap op heads", func() error { _, err := s.SwapOpHeads(ctx, ws, 1, rt, 1, []string{opB}); return err }},
		{"swap op heads of a new workspace", func() error { _, err := s.SwapOpHeads(ctx, ids[1], 1, rt, 0, []string{opB}); return err }},
		{"swap ref", func() error { _, err := s.SwapRef(ctx, ws, 1, rt, "main", 1, commitB); return err }},
		{"create ref", func() error { _, err := s.SwapRef(ctx, ws, 1, rt, "new", 0, commitB); return err }},
		{"delete ref", func() error { return s.DeleteRef(ctx, ws, 1, rt, "b0", 1) }},
		{"merge ref", func() error { _, err := s.MergeRef(ctx, rt, "main", 1, commitB); return err }},
		{"merge create ref", func() error { _, err := s.MergeRef(ctx, rt, "new", 0, commitB); return err }},
		{"merge delete ref", func() error { return s.MergeDeleteRef(ctx, rt, "b0", 1, meta.WriterMerge, nil) }},
		{"update ref", func() error {
			_, err := s.UpdateRef(ctx, rt, "main", commitA, commitB, meta.WriterMerge, nil)
			return err
		}},
		{"update create ref", func() error { _, err := s.UpdateRef(ctx, rt, "new", "", commitB, meta.WriterMerge, nil); return err }},
		{"update delete ref", func() error { _, err := s.UpdateRef(ctx, rt, "main", commitA, "", meta.WriterMerge, nil); return err }},
		{"put layer", func() error {
			_, err := s.PutLayer(ctx, ws, 1, rt, meta.Layer{Key: layerKey(9), Tree: treeA})
			return err
		}},
		{"claim layer chunks", func() error {
			_, err := s.ClaimLayerChunks(ctx, ws, 1, rt, layerKey(0), time.Hour)
			return err
		}},
		{"put layer chunk", func() error { _, err := s.PutLayerChunk(ctx, ws, 1, rt, layerChunk(9)); return err }},
		{"renew layer chunk", func() error { _, err := s.RenewLayerChunk(ctx, ws, 1, rt, layerChunk(0).Name); return err }},
		{"put layer chunk list", func() error {
			_, err := s.PutLayerChunkList(ctx, ws, 1, rt, layerKey(0), "", []string{layerChunk(0).Name})
			return err
		}},
		{"drop layer chunks", func() error { _, err := s.DropLayerChunks(ctx, rt, time.Now(), time.Now(), 9); return err }},
		{"touch layer", func() error { return s.TouchLayer(ctx, rt, layerKey(0), time.Now().Add(time.Hour)) }},
		{"set protected refs", func() error { return s.SetProtectedRefs(ctx, rt, []string{"x"}, inTime()) }},
		{"set fixed refs", func() error {
			return s.SetFixedRefs(ctx, rt, []string{"x"}, inTime(), meta.RepoAudit(meta.FixedRefsRoute, meta.FixedRefsReplaced, "gh:acme/audited", "", homeActor))
		}},
		{"set history mark", func() error { return s.SetHistoryMark(ctx, rt, commitB, meta.HistoryMark{Commit: commitA}) }},
		{"invalidate history mark", func() error { return s.InvalidateHistoryMarks(ctx, rt) }},
		{"swap manifest", func() error { _, err := s.SwapManifest(ctx, rt, 1, []byte("new")); return err }},
		{"swap search manifest", func() error {
			_, err := s.SwapSearchManifest(ctx, rt, "main", 1, []byte("new"), nil, []string{"k9"}, t0, time.Now().Add(time.Hour))
			return err
		}},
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
			_, err := s.CreateSubscription(ctx, meta.Subscription{ID: newSub, URL: "https://example.test/h", Secret: "s", Repo: rt})
			return err
		}},
		{"update subscription to the repo", func() error {
			_, err := s.UpdateSubscription(ctx, meta.Subscription{ID: free, URL: "https://example.test/h", Secret: "s", Repo: rt})
			return err
		}},
		{"create user token with the repo", func() error {
			return s.CreateUserToken(ctx, "h-"+newTok, meta.UserToken{ID: "ut-" + newTok, Principal: "a@b", Scope: "read", Repos: []string{text(pb), rt}})
		}},
	} {
		if err := c.fn(); !errors.Is(err, meta.ErrRepoDeleted) {
			t.Errorf("%s = %v, want ErrRepoDeleted", c.name, err)
		}
	}
	if after := readState(s, pa, ids); after != before {
		t.Errorf("a refused write changed a row:\nbefore %s\nafter  %s", before, after)
	}
	if _, err := s.UserTokenByHash(ctx, "h-"+newTok); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("token of a refused create = %v, want ErrNotFound", err)
	}
}

func deletedRepoReads(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	pc := "repo_C" + sfx
	seedRepo(t, s, pa, 0)
	seedRepo(t, s, pb, 0)
	if m, _ := s.ManifestRepos(ctx); !slices.Equal(ofCase(sfx, m), []string{text(pa), text(pb)}) {
		t.Fatalf("ManifestRepos = %v before the delete", m)
	}
	tombstone(t, s, pa, t0)
	_, err := s.Repo(ctx, pa)
	is(t, err, meta.ErrRepoDeleted)
	is(t, err, meta.ErrNotFound)
	if r, err := s.Repo(ctx, pb); err != nil || r.Path != pb {
		t.Errorf("Repo(B) = %+v, %v after the delete of A", r, err)
	}
	if m, _ := s.ManifestRepos(ctx); !slices.Equal(ofCase(sfx, m), []string{text(pb)}) {
		t.Errorf("ManifestRepos = %v, want only %s", m, text(pb))
	}
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: pc, Name: "c", Owner: "o"}, text(pc), commitA))
	_, err = s.MergeRef(ctx, text(pb), "x", 0, commitB)
	ok(t, err)
}

func purgeRepoRules(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	mix, admin := "h-mix"+sfx, "h-admin"+sfx
	rtA, rtB := text(pa), text(pb)
	idsA := seedRepo(t, s, pa, 5)
	idsB := seedRepo(t, s, pb, 3)
	seedSubscription(t, s, pa)
	seedSubscription(t, s, pb)
	ok(t, s.CreateUserToken(ctx, mix, meta.UserToken{ID: "ut-mix" + sfx, Principal: "a@b", Scope: "write", Repos: []string{rtA, rtB}}))
	ok(t, s.CreateUserToken(ctx, admin, meta.UserToken{ID: "ut-admin" + sfx, Principal: "a@b", Scope: "admin"}))
	_, err := s.PurgeRepo(ctx, rtA, 10, "")
	is(t, err, meta.ErrNotFound)
	tombstone(t, s, pa, t0)
	stateB := readState(s, pb, idsB)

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
	if got := readState(s, pb, idsB); got != stateB {
		t.Errorf("the purge of A changed B:\nbefore %s\nafter  %s", stateB, got)
	}
	for _, c := range []struct {
		hash   string
		repos  []string
		revoke bool
	}{{"h-" + pa, nil, true}, {mix, []string{rtB}, false}, {"h-" + pb, []string{rtB}, false}, {admin, nil, false}} {
		got, err := s.UserTokenByHash(ctx, c.hash)
		ok(t, err)
		if got.RevokedAt.IsZero() == c.revoke || !slices.Equal(got.Repos, c.repos) {
			t.Errorf("token %s = repos %v revoked %v, want repos %v revoked %v", c.hash, got.Repos, !got.RevokedAt.IsZero(), c.repos, c.revoke)
		}
	}
	subs, _ := s.Subscriptions(ctx)
	subs = slices.DeleteFunc(subs, func(x meta.Subscription) bool { return !strings.HasSuffix(x.ID, sfx+"-sub") })
	if len(subs) != 1 || subs[0].Repo != rtB {
		t.Errorf("subscriptions = %+v, want only that of B", subs)
	}
}

func assertPurged(t *testing.T, s meta.Store, rt string, wsIDs []string) {
	t.Helper()
	for i := range wsIDs {
		if l, err := s.Layer(ctx, rt, layerKey(i)); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("layer %d = %+v, %v after the purge", i, l, err)
		}
	}
	if refs, _ := s.Refs(ctx, rt); len(refs) != 0 {
		t.Errorf("refs = %v after the purge", refs)
	}
	if p, _ := s.RefRules(ctx, rt); len(p.Protected)+len(p.Fixed) != 0 {
		t.Errorf("protected refs = %v after the purge", p)
	}
	if m, err := s.HistoryMark(ctx, rt); err != nil || m != (meta.HistoryMark{}) {
		t.Errorf("history mark = %+v, %v after the purge", m, err)
	}
	if _, err := s.Manifest(ctx, rt); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("manifest error = %v after the purge, want ErrNotFound", err)
	}
	if r, _ := s.RetiredFiles(ctx, rt, t0.Add(time.Hour), t0.Add(time.Hour), 100); len(r) != 0 {
		t.Errorf("retired files = %v after the purge", r)
	}
	if _, err := s.SearchManifest(ctx, rt, "main"); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("search manifest error = %v after the purge, want ErrNotFound", err)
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

func purgeChunkList(t *testing.T, s meta.Store, sfx string) {
	path, _ := names(sfx)
	rt, ws, key := text(path), path+"-ws", layerKey(0)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	_, err := s.Claim(ctx, ws, 1, "o1", rt)
	ok(t, err)
	_, err = s.PutLayer(ctx, ws, 1, rt, meta.Layer{Key: key, Tree: treeA, Files: 4, Bytes: 36})
	ok(t, err)
	var list []string
	for i := range 4 {
		c := layerChunk(i)
		ok(t, s.RetireFiles(ctx, rt, []string{c.Object}, t0))
		_, err = s.PutLayerChunk(ctx, ws, 1, rt, c)
		ok(t, err)
		list = append(list, c.Name)
	}
	_, err = s.PutLayerChunkList(ctx, ws, 1, rt, key, "", list)
	ok(t, err)
	tombstone(t, s, path, t0)
	for i := range 4 {
		page, err := s.PurgeRepo(ctx, rt, 1, "")
		ok(t, err)
		if i == 3 {
			_, err = s.Layer(ctx, rt, key)
			is(t, err, meta.ErrNotFound)
			if page.Changed != 3 {
				t.Errorf("last page changed %d rows, want the list entry, chunk and layer", page.Changed)
			}
			break
		}
		left, err := s.LayerChunkList(ctx, rt, key)
		if err != nil || len(left) != 3-i {
			t.Fatalf("page %d left %d entries, %v, want %d", i+1, len(left), err, 3-i)
		}
	}
}

func purgeCountsCursors(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	seedRepo(t, s, pa, 1)
	seedRepo(t, s, pb, 1)
	seedSubscription(t, s, pa)
	tombstone(t, s, pa, t0)
	tombstone(t, s, pb, t0)
	a, err := s.PurgeRepo(ctx, text(pa), 1000, "")
	ok(t, err)
	b, err := s.PurgeRepo(ctx, text(pb), 1000, "")
	ok(t, err)
	if want := 1 + meta.Partitions; a.Changed-b.Changed != want {
		t.Errorf("a repo with a subscription changed %d rows against %d, want %d more: the row and one cursor for each partition", a.Changed, b.Changed, want)
	}
}

func finishKeepsTombstone(t *testing.T, s meta.Store, sfx string) {
	pa, _ := names(sfx)
	rt := text(pa)
	ids := seedRepo(t, s, pa, 2)
	is(t, s.FinishRepoDelete(ctx, rt, t0), meta.ErrNotFound)
	tombstone(t, s, pa, t0)
	ok(t, s.FinishRepoDelete(ctx, rt, t0.Add(time.Minute)))
	ok(t, s.FinishRepoDelete(ctx, rt, t0.Add(time.Hour)))
	got, err := s.RepoWorkspaces(ctx, rt, "", 10)
	ok(t, err)
	if !slices.Equal(got, ids) {
		t.Errorf("workspaces = %v, want %v", got, ids)
	}
	if list, _ := caseDeletions(s, sfx); len(list) != 0 {
		t.Errorf("RepoDeletions = %+v, want none: a finished tombstone leaves the list", list)
	}
	if d := tombstone(t, s, pa, t0.Add(2*time.Hour)); !d.FinishedAt.Equal(t0.Add(time.Minute)) {
		t.Errorf("finished at %v, want the first time %v", d.FinishedAt, t0.Add(time.Minute))
	}
	is(t, s.AdvanceRepoDelete(ctx, rt, "c"), meta.ErrNotFound)
	if res, err := s.PurgeRepo(ctx, rt, 1000, ""); err != nil || res.Changed == 0 {
		t.Errorf("purge after finish = %+v, %v, want the rows to go: finish ends no work", res, err)
	}
	_, err = s.Claim(ctx, ids[0], 2, "o1", rt)
	is(t, err, meta.ErrRepoDeleted)
}

func deletionListing(t *testing.T, s meta.Store, sfx string) {
	pa, pb := names(sfx)
	rc, rb, ra := "repo_c"+sfx, "repo_b"+sfx, "repo_a"+sfx
	for _, p := range []string{rc, rb, ra} {
		seedRepo(t, s, p, 0)
	}
	tombstone(t, s, rc, t0)
	tombstone(t, s, rb, t0.Add(time.Second))
	tombstone(t, s, ra, t0.Add(time.Second))
	ok(t, s.AdvanceRepoDelete(ctx, text(rc), "cursor-1"))
	is(t, s.AdvanceRepoDelete(ctx, text("repo_none"+sfx), "x"), meta.ErrNotFound)
	list, err := caseDeletions(s, sfx)
	ok(t, err)
	var repos, cursors []string
	for _, d := range list {
		repos, cursors = append(repos, d.Repo), append(cursors, d.Cursor)
	}
	if !slices.Equal(repos, []string{text(rc), text(ra), text(rb)}) || !slices.Equal(cursors, []string{"cursor-1", "", ""}) {
		t.Errorf("RepoDeletions repos %v cursors %v, want oldest first with ties by text and the stored cursor", repos, cursors)
	}

	rt := text(pa)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: pa, Name: "a", Owner: "o"}, rt, commitA))
	want := []string{"B1" + sfx, "a1" + sfx, "a2" + sfx, "b1" + sfx, "ws" + sfx}
	for _, id := range append(slices.Clone(want), "other"+sfx) {
		repo := rt
		if id == "other"+sfx {
			repo = text(pb)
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
