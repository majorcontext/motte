package metatest

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

type SmallBackend interface {
	meta.Store
	smallstore.Store
}

var (
	bigLimits = smallstore.Limits{WorkspaceBodies: 100, WorkspaceBytes: 1 << 30, RepoBodies: 1000, RepoBytes: 1 << 30}
	smallNow  = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
)

const smallBody = "0123456789abcdefghij"

func smallCommit(ws string, epoch uint64, expect int64, id string) smallstore.Commit {
	return smallstore.Commit{
		Workspace: ws, Epoch: epoch, Repo: repoText, ID: id, Digest: "d-" + id, Expect: expect,
		Heads:  []string{fmt.Sprintf("%016x", expect+1)},
		Body:   []byte(smallBody),
		Items:  []smallstore.Item{{Key: smallstore.Key{Kind: "git", ID: "g-" + id}, Offset: 0, Length: 5}, {Key: smallstore.Key{Workspace: true, Kind: "op", ID: "o-" + id}, Offset: 5, Length: 5}},
		Limits: bigLimits, Now: smallNow, Expires: smallNow.Add(24 * time.Hour),
	}
}

func RunSmall(t *testing.T, newStore func(t *testing.T) SmallBackend) {
	for _, c := range []struct {
		name string
		fn   func(*testing.T, SmallBackend)
	}{
		{"a commit publishes heads, body and locators together", smallCommitPublishes},
		{"a commit with heads and no items lists, repeats and retires like any other", smallHeadsOnly},
		{"a repeat of a decision returns its receipt and changes nothing", smallRepeat},
		{"a repeat wins over a higher claim and a tombstone wins over a repeat", smallRepeatPrecedence},
		{"a losing commit leaves no row, charge or decision", smallLoserLeaksNothing},
		{"one racer of many commits at one generation", smallOneRacerWins},
		{"two writers commit one object name and both succeed with one row", smallSameName},
		{"a claim and a commit race to one outcome", smallClaimRace},
		{"a commit of an earlier placement leaves nothing", smallPlacement},
		{"the body and item bounds hold at the exact limit", smallBounds},
		{"the quota refuses at the cap and leaves nothing", smallQuota},
		{"reads are scoped to the repo and the workspace", smallScopes},
		{"retire removes bodies and charges once", smallRetire},
		{"overlapping retires in opposite orders both finish and charge once", smallRetireRace},
		{"pending bodies list in commit order, whatever the time of the caller", smallPendingOrder},
		{"an expired decision is refused and pruned", smallExpiry},
		{"a purge removes every small row", smallPurge},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.fn(t, newStore(t))
		})
	}
}

func smallPending(t *testing.T, s SmallBackend) int64 {
	t.Helper()
	v, err := s.SmallRead(ctx, repoText, "ws1", nil)
	ok(t, err)
	return v.Pending
}

func smallCommitPublishes(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	r, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "c1"))
	if err != nil || r.Generation != 1 || r.Repeat || r.Epoch != 1 {
		t.Fatalf("commit = %+v, %v", r, err)
	}
	if h, err := s.OpHeads(ctx, "ws1"); err != nil || h.Generation != 1 || h.Heads[0] != r.Heads[0] {
		t.Fatalf("op heads = %+v, %v", h, err)
	}
	r2, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 1, "c2"))
	if err != nil || r2.Generation != 2 {
		t.Fatalf("second commit = %+v, %v", r2, err)
	}
	v, err := s.SmallRead(ctx, repoText, "ws1", []smallstore.Key{{Kind: "git", ID: "g-c1"}, {Workspace: true, Kind: "op", ID: "o-c2"}, {Kind: "git", ID: "missing"}})
	ok(t, err)
	if v.Pending != 2 || len(v.Hits) != 2 || !bytes.Equal(v.Hits[0].Data, []byte("01234")) && !bytes.Equal(v.Hits[1].Data, []byte("01234")) {
		t.Fatalf("view = %+v", v)
	}
	for _, h := range v.Hits {
		want := "01234"
		if h.Workspace {
			want = "56789"
		}
		if string(h.Data) != want {
			t.Errorf("hit %+v = %q, want %q", h.Key, h.Data, want)
		}
	}
	out, err := s.SmallOutcome(ctx, "ws1", "c1")
	if err != nil || out.Generation != 1 || out.Digest != "d-c1" {
		t.Errorf("outcome = %+v, %v", out, err)
	}
	_, err = s.SmallOutcome(ctx, "ws1", "nope")
	is(t, err, meta.ErrNotFound)
	_, err = s.SwapManifest(ctx, repoText, 0, []byte("m"))
	ok(t, err)
	if m, err := s.Manifest(ctx, repoText); err != nil || m.Pending != 2 {
		t.Errorf("manifest pending = %+v, %v, want 2", m, err)
	}
}

func smallHeadsOnly(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	c := smallCommit("ws1", 1, 0, "c1")
	c.Body, c.Items = nil, nil
	for _, repeat := range []bool{false, true} {
		if r, err := s.CommitSmall(ctx, c); err != nil || r.Generation != 1 || r.Repeat != repeat {
			t.Fatalf("commit = %+v, %v, want generation 1 and repeat %v", r, err, repeat)
		}
	}
	if out, err := s.SmallOutcome(ctx, "ws1", "c1"); err != nil || out.Generation != 1 || !slices.Equal(out.Heads, c.Heads) {
		t.Errorf("outcome = %+v, %v", out, err)
	}
	bodies, err := s.SmallPending(ctx, repoText, 10)
	ok(t, err)
	if len(bodies) != 1 || len(bodies[0].Body) != 0 || len(bodies[0].Items) != 0 {
		t.Fatalf("pending = %+v, want one empty body", bodies)
	}
	ok(t, s.SmallRetire(ctx, repoText, []smallstore.Ref{bodies[0].Ref}))
	if n := smallPending(t, s); n != 0 {
		t.Errorf("pending = %d after the retire, want 0", n)
	}
}

func smallRepeat(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	first, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "c1"))
	ok(t, err)
	again, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "c1"))
	if err != nil || !again.Repeat || again.Generation != first.Generation || fmt.Sprint(again.Heads) != fmt.Sprint(first.Heads) {
		t.Fatalf("repeat = %+v, %v, want the first receipt", again, err)
	}
	if n := smallPending(t, s); n != 1 {
		t.Errorf("pending = %d after a repeat, want 1", n)
	}
	if h, _ := s.OpHeads(ctx, "ws1"); h.Generation != 1 {
		t.Errorf("a repeat moved the heads to generation %d", h.Generation)
	}
	other := smallCommit("ws1", 1, 0, "c1")
	other.Digest = "different"
	_, err = s.CommitSmall(ctx, other)
	is(t, err, smallstore.ErrRefused)
	body := smallCommit("ws1", 1, 0, "c1")
	body.Epoch = 2
	_, err = s.CommitSmall(ctx, body)
	is(t, err, smallstore.ErrRefused)
}

func smallRepeatPrecedence(t *testing.T, s SmallBackend) {
	path := "smallprec"
	rt := text(path)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	_, err := s.Claim(ctx, "ws1", 1, "o1", rt)
	ok(t, err)
	c := smallCommit("ws1", 1, 0, "c1")
	c.Repo = rt
	first, err := s.CommitSmall(ctx, c)
	ok(t, err)
	_, err = s.Claim(ctx, "ws1", 2, "o1", rt)
	ok(t, err)
	again, err := s.CommitSmall(ctx, c)
	if err != nil || !again.Repeat || again.Generation != first.Generation {
		t.Fatalf("repeat after a higher claim = %+v, %v, want the committed receipt", again, err)
	}
	fresh := smallCommit("ws1", 1, 1, "c2")
	fresh.Repo = rt
	_, err = s.CommitSmall(ctx, fresh)
	is(t, err, meta.ErrClaimLost)
	_, err = s.CommitSmall(ctx, c)
	ok(t, err)
	tombstone(t, s, path, smallNow)
	_, err = s.CommitSmall(ctx, c)
	is(t, err, meta.ErrRepoDeleted)
	_, err = s.CommitSmall(ctx, fresh)
	is(t, err, meta.ErrRepoDeleted)
}

func smallLoserLeaksNothing(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 3, "lost"))
	opHeadsConflict(t, err)
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "c1"))
	ok(t, err)
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "lost2"))
	if c := opHeadsConflict(t, err); c.Current == nil || c.Current.Generation != 1 {
		t.Errorf("conflict = %+v", c.Current)
	}
	claim(t, s, "ws1", 2)
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 1, "lost3"))
	is(t, err, meta.ErrClaimLost)
	wrong := smallCommit("ws1", 2, 1, "lost4")
	wrong.Repo = "gh:acme/other"
	_, err = s.CommitSmall(ctx, wrong)
	is(t, err, meta.ErrWrongRepo)
	for _, id := range []string{"lost", "lost2", "lost3", "lost4"} {
		if _, err := s.SmallOutcome(ctx, "ws1", id); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("a decision exists for %s: %v", id, err)
		}
	}
	v, err := s.SmallRead(ctx, repoText, "ws1", []smallstore.Key{{Kind: "git", ID: "g-lost"}, {Kind: "git", ID: "g-lost2"}, {Kind: "git", ID: "g-lost3"}})
	ok(t, err)
	if v.Pending != 1 || len(v.Hits) != 0 {
		t.Errorf("view = %+v, want one body and no loser's locator", v)
	}
	ok(t, s.Delete(ctx, "ws1"))
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 2, 1, "c9"))
	is(t, err, meta.ErrGone)
	_, err = s.CommitSmall(ctx, smallCommit("nobody", 1, 0, "c9"))
	is(t, err, meta.ErrClaimLost)
}

func smallOneRacerWins(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	errs := race(func(i int) error {
		_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 0, fmt.Sprintf("r%d", i)))
		return err
	})
	onlyOneWins(t, errs, func(err error) bool { var c *meta.OpHeadsConflict; return errors.As(err, &c) })
	if n := smallPending(t, s); n != 1 {
		t.Errorf("pending = %d, want 1: a loser left a body or a charge", n)
	}
	for i, err := range errs {
		_, outErr := s.SmallOutcome(ctx, "ws1", fmt.Sprintf("r%d", i))
		if (err == nil) != (outErr == nil) {
			t.Errorf("racer %d: commit %v, outcome %v", i, err, outErr)
		}
	}
}

func smallClaimRace(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	errs := race(func(i int) error {
		if i%2 == 0 {
			_, err := s.Claim(ctx, "ws1", 2, "o1", repoText)
			return err
		}
		_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, 0, fmt.Sprintf("r%d", i)))
		return err
	})
	committed := 0
	for i, err := range errs {
		if i%2 == 0 {
			ok(t, err)
			continue
		}
		var c *meta.OpHeadsConflict
		switch {
		case err == nil:
			committed++
		case errors.Is(err, meta.ErrClaimLost), errors.As(err, &c):
		default:
			t.Errorf("committer %d got %v", i, err)
		}
	}
	if n := smallPending(t, s); n != int64(committed) || committed > 1 {
		t.Errorf("pending = %d with %d commits", n, committed)
	}
	_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, int64(committed), "late"))
	is(t, err, meta.ErrClaimLost)
}

func smallBounds(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	at := smallCommit("ws1", 1, 0, "max")
	at.Body = bytes.Repeat([]byte{'x'}, smallstore.MaxBody)
	at.Items = nil
	for i := range smallstore.MaxItems {
		at.Items = append(at.Items, smallstore.Item{Key: smallstore.Key{Kind: "git", ID: fmt.Sprintf("i%03d", i)}, Offset: i, Length: 1})
	}
	_, err := s.CommitSmall(ctx, at)
	ok(t, err)
	over := smallCommit("ws1", 1, 1, "over")
	over.Body = bytes.Repeat([]byte{'x'}, smallstore.MaxBody+1)
	over.Items = nil
	_, err = s.CommitSmall(ctx, over)
	is(t, err, smallstore.ErrTooLarge)
	many := smallCommit("ws1", 1, 1, "many")
	many.Items = nil
	for i := range smallstore.MaxItems + 1 {
		many.Items = append(many.Items, smallstore.Item{Key: smallstore.Key{Kind: "git", ID: fmt.Sprintf("m%03d", i)}, Offset: 0, Length: 1})
	}
	_, err = s.CommitSmall(ctx, many)
	is(t, err, smallstore.ErrTooLarge)
	for name, mutate := range map[string]func(*smallstore.Commit){
		"item past the body": func(c *smallstore.Commit) { c.Items[0].Length = len(c.Body) + 1 },
		"duplicate item":     func(c *smallstore.Commit) { c.Items[1].Key = c.Items[0].Key },
		"empty length":       func(c *smallstore.Commit) { c.Items[0].Length = 0 },
		"no heads":           func(c *smallstore.Commit) { c.Heads = nil },
		"no limits":          func(c *smallstore.Commit) { c.Limits = smallstore.Limits{} },
		"offset overflow":    func(c *smallstore.Commit) { c.Items[0].Offset, c.Items[0].Length = math.MaxInt, 1 },
		"length overflow":    func(c *smallstore.Commit) { c.Items[0].Offset, c.Items[0].Length = 1, math.MaxInt },
	} {
		c := smallCommit("ws1", 1, 1, "bad")
		mutate(&c)
		if _, err := s.CommitSmall(ctx, c); !errors.Is(err, smallstore.ErrInvalid) {
			t.Errorf("%s: error = %v, want ErrSmallInvalid", name, err)
		}
	}
	if n := smallPending(t, s); n != 1 {
		t.Errorf("pending = %d, want 1", n)
	}
}

func smallQuota(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	tight := func(id string, expect int64, l smallstore.Limits) error {
		c := smallCommit("ws1", 1, expect, id)
		c.Limits = l
		_, err := s.CommitSmall(ctx, c)
		return err
	}
	ok(t, tight("a", 0, smallstore.Limits{WorkspaceBodies: 2, WorkspaceBytes: 40, RepoBodies: 9, RepoBytes: 400}))
	ok(t, tight("b", 1, smallstore.Limits{WorkspaceBodies: 2, WorkspaceBytes: 40, RepoBodies: 9, RepoBytes: 400}))
	is(t, tight("c", 2, smallstore.Limits{WorkspaceBodies: 2, WorkspaceBytes: 40, RepoBodies: 9, RepoBytes: 400}), smallstore.ErrFull)
	is(t, tight("d", 2, smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 39, RepoBodies: 9, RepoBytes: 400}), smallstore.ErrFull)
	is(t, tight("e", 2, smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 400, RepoBodies: 2, RepoBytes: 400}), smallstore.ErrFull)
	is(t, tight("f", 2, smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 400, RepoBodies: 9, RepoBytes: 39}), smallstore.ErrFull)
	is(t, tight("g", 2, smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 19, RepoBodies: 9, RepoBytes: 400}), smallstore.ErrFull)
	if h, _ := s.OpHeads(ctx, "ws1"); h.Generation != 2 {
		t.Errorf("a refused commit moved the heads to generation %d", h.Generation)
	}
	if n := smallPending(t, s); n != 2 {
		t.Errorf("pending = %d, want 2", n)
	}
	ok(t, tight("h", 2, smallstore.Limits{WorkspaceBodies: 3, WorkspaceBytes: 60, RepoBodies: 3, RepoBytes: 60}))
}

func smallScopes(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	_, err := s.Claim(ctx, "ws2", 1, "o1", repoText)
	ok(t, err)
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 0, "c1"))
	ok(t, err)
	keys := []smallstore.Key{{Kind: "git", ID: "g-c1"}, {Workspace: true, Kind: "op", ID: "o-c1"}}
	v, err := s.SmallRead(ctx, repoText, "ws2", keys)
	ok(t, err)
	if len(v.Hits) != 1 || v.Hits[0].Workspace || v.Hits[0].ID != "g-c1" {
		t.Errorf("another workspace of the repo reads %+v, want the repo object only", v.Hits)
	}
	v, err = s.SmallRead(ctx, "gh:acme/other", "ws1", keys)
	ok(t, err)
	if len(v.Hits) != 0 || v.Pending != 0 {
		t.Errorf("another repo reads %+v pending %d, want nothing", v.Hits, v.Pending)
	}
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 1, "c2"))
	ok(t, err)
	dup := smallCommit("ws2", 1, 0, "c3")
	dup.Items[0].ID = "g-c1"
	_, err = s.CommitSmall(ctx, dup)
	ok(t, err)
	v, err = s.SmallRead(ctx, repoText, "ws1", keys[:1])
	ok(t, err)
	if len(v.Hits) != 1 || v.Pending != 3 {
		t.Errorf("view = %+v, want one hit of a duplicated object and 3 pending", v)
	}
}

func smallRetire(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	for i := range 3 {
		_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, int64(i), fmt.Sprintf("c%d", i)))
		ok(t, err)
	}
	repos, err := s.SmallRepos(ctx)
	ok(t, err)
	if len(repos) != 1 || repos[0] != repoText {
		t.Fatalf("repos = %v", repos)
	}
	bodies, err := s.SmallPending(ctx, repoText, 2)
	ok(t, err)
	if len(bodies) != 2 || bodies[0].Generation != 1 || len(bodies[0].Items) != 2 || string(bodies[0].Body) != smallBody {
		t.Fatalf("pending = %+v", bodies)
	}
	refs := []smallstore.Ref{bodies[0].Ref, bodies[1].Ref}
	ok(t, s.SmallRetire(ctx, repoText, refs))
	ok(t, s.SmallRetire(ctx, repoText, refs))
	if n := smallPending(t, s); n != 1 {
		t.Errorf("pending = %d, want 1 after retiring two once and again", n)
	}
	v, err := s.SmallRead(ctx, repoText, "ws1", []smallstore.Key{{Kind: "git", ID: "g-c0"}, {Kind: "git", ID: "g-c2"}})
	ok(t, err)
	if len(v.Hits) != 1 || v.Hits[0].ID != "g-c2" {
		t.Errorf("hits = %+v, want only the body that stayed", v.Hits)
	}
	last, err := s.SmallPending(ctx, repoText, 10)
	ok(t, err)
	ok(t, s.SmallRetire(ctx, repoText, []smallstore.Ref{last[0].Ref}))
	if repos, _ := s.SmallRepos(ctx); len(repos) != 0 {
		t.Errorf("repos = %v after the last body", repos)
	}
	c := smallCommit("ws1", 1, 3, "c3")
	c.Limits = smallstore.Limits{WorkspaceBodies: 1, WorkspaceBytes: 20, RepoBodies: 1, RepoBytes: 20}
	_, err = s.CommitSmall(ctx, c)
	ok(t, err)
}

func smallExpiry(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	c := smallCommit("ws1", 1, 0, "c1")
	_, err := s.CommitSmall(ctx, c)
	ok(t, err)
	late := c
	late.Now = c.Expires
	_, err = s.CommitSmall(ctx, late)
	is(t, err, smallstore.ErrExpired)
	n, err := s.PruneSmallDecisions(ctx, c.Expires.Add(-time.Second), 10)
	if err != nil || n != 0 {
		t.Fatalf("early prune = %d, %v", n, err)
	}
	n, err = s.PruneSmallDecisions(ctx, c.Expires, 10)
	if err != nil || n != 1 {
		t.Fatalf("prune = %d, %v", n, err)
	}
	_, err = s.SmallOutcome(ctx, "ws1", "c1")
	is(t, err, meta.ErrNotFound)
}

func smallPurge(t *testing.T, s SmallBackend) {
	path := "smallpurge"
	rt := text(path)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	_, err := s.Claim(ctx, "ws1", 1, "o1", rt)
	ok(t, err)
	for i := range 3 {
		c := smallCommit("ws1", 1, int64(i), fmt.Sprintf("c%d", i))
		c.Repo = rt
		_, err := s.CommitSmall(ctx, c)
		ok(t, err)
	}
	tombstone(t, s, path, smallNow)
	for after := ""; ; {
		res, err := s.PurgeRepo(ctx, rt, 1, after)
		ok(t, err)
		if res.Changed == 0 && res.Tokens == "" {
			break
		}
		after = res.Tokens
	}
	if repos, err := s.SmallRepos(ctx); err != nil || len(repos) != 0 {
		t.Errorf("repos = %v, %v", repos, err)
	}
	if bodies, err := s.SmallPending(ctx, rt, 10); err != nil || len(bodies) != 0 {
		t.Errorf("bodies = %v, %v", bodies, err)
	}
	_, err = s.SmallOutcome(ctx, "ws1", "c0")
	is(t, err, meta.ErrNotFound)
	_, err = s.SmallRead(ctx, rt, "ws1", nil)
	is(t, err, meta.ErrRepoDeleted)
	is(t, s.SmallRetire(ctx, rt, []smallstore.Ref{{Workspace: "ws1", Generation: 1}}), meta.ErrRepoDeleted)
	is(t, s.SmallRetire(ctx, rt, nil), meta.ErrRepoDeleted)
}

func smallRetireRace(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	var refs []smallstore.Ref
	for i := range 6 {
		_, err := s.CommitSmall(ctx, smallCommit("ws1", 1, int64(i), fmt.Sprintf("c%d", i)))
		ok(t, err)
		refs = append(refs, smallstore.Ref{Workspace: "ws1", Generation: int64(i + 1)})
	}
	errs := race(func(i int) error {
		order := slices.Clone(refs)
		if i%2 == 1 {
			slices.Reverse(order)
		}
		return s.SmallRetire(ctx, repoText, order)
	})
	for _, err := range errs {
		ok(t, err)
	}
	if n := smallPending(t, s); n != 0 {
		t.Errorf("pending = %d, want 0", n)
	}
	c := smallCommit("ws1", 1, 6, "after")
	c.Limits = smallstore.Limits{WorkspaceBodies: 1, WorkspaceBytes: 20, RepoBodies: 1, RepoBytes: 20}
	_, err := s.CommitSmall(ctx, c)
	ok(t, err)
}

func smallPendingOrder(t *testing.T, s SmallBackend) {
	for i, ws := range []string{"a1", "B1"} {
		_, err := s.Claim(ctx, ws, 1, "o1", repoText)
		ok(t, err)
		c := smallCommit(ws, 1, 0, "c-"+ws)
		c.Now = smallNow.Add(-time.Duration(i) * time.Hour)
		_, err = s.CommitSmall(ctx, c)
		ok(t, err)
	}
	for i, want := range []string{"a1", "B1"} {
		bodies, err := s.SmallPending(ctx, repoText, 1)
		ok(t, err)
		if len(bodies) != 1 || bodies[0].Workspace != want {
			t.Fatalf("round %d lists %+v, want %s first: a body listed before the body that it depends on", i, bodies, want)
		}
		ok(t, s.SmallRetire(ctx, repoText, []smallstore.Ref{bodies[0].Ref}))
	}
}

func smallSameName(t *testing.T, s SmallBackend) {
	claim(t, s, "ws1", 1)
	claim(t, s, "ws2", 1)
	errs := race(func(i int) error {
		ws := fmt.Sprintf("ws%d", i%2+1)
		c := smallCommit(ws, 1, 0, fmt.Sprintf("n%d", i))
		c.Items[0].ID = "same"
		_, err := s.CommitSmall(ctx, c)
		return err
	})
	committed := map[string]bool{}
	for i, err := range errs {
		ws := fmt.Sprintf("ws%d", i%2+1)
		var c *meta.OpHeadsConflict
		switch {
		case err == nil:
			committed[ws] = true
		case errors.As(err, &c):
		default:
			t.Fatalf("writer %d got %v", i, err)
		}
	}
	if len(committed) != 2 {
		t.Fatalf("committed workspaces = %v, want both", committed)
	}
	v, err := s.SmallRead(ctx, repoText, "ws1", []smallstore.Key{{Kind: "git", ID: "same"}})
	ok(t, err)
	if len(v.Hits) != 1 {
		t.Errorf("hits for the shared name = %d, want 1", len(v.Hits))
	}
}
