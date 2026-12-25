package homemoves_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/testserver"
)

func (r rig) must(errs ...error) {
	r.T.Helper()
	for _, err := range errs {
		if err != nil {
			r.T.Fatal(err)
		}
	}
}

// back takes the repository with so many refs back to near, and leaves a closed copy at home.
func (r rig) back(refs int) {
	r.T.Helper()
	ctx, near, east := r.T.Context(), r.Operator(), r.homeOperator()
	_, err := east.StartHomeReturn(ctx, hometest.Path, r.Key.Kid)
	r.must(err)
	r.returned(refs)
	r.must(east.HoldHomeMove(ctx, hometest.Path, api.HoldHomeMove{Token: run, Seconds: 60}),
		near.CloseHomeReturn(ctx, hometest.Path, run), near.OpenHomeReturn(ctx, hometest.Path))
}

func (r rig) startAgain() api.PermitHomeOpen {
	r.T.Helper()
	m, err := r.Operator().StartHomeMoveToCopy(r.T.Context(), hometest.Path, "east")
	if err != nil || m.Closed == nil || m.Closed.Kid != r.Key.Kid || m.Closed.HomeID == "" {
		r.T.Fatalf("start = %+v, %v, want the closed copy", m, err)
	}
	return api.PermitHomeOpen{Kid: m.Closed.Kid, HomeID: m.Closed.HomeID, Seconds: 600}
}

func (r rig) permit(p api.PermitHomeOpen) {
	r.T.Helper()
	r.must(r.homeOperator().PermitHomeOpen(r.T.Context(), hometest.Path, p))
}

func (r rig) switchAgain(rules api.RefRules) error {
	r.T.Helper()
	near := r.Operator()
	r.must(near.HoldHomeMove(r.T.Context(), hometest.Path, api.HoldHomeMove{Token: run, Seconds: 60}))
	return near.SwitchHomeMove(r.T.Context(), hometest.Path, api.SwitchHomeMove{Home: "east", Token: run, Rules: rules, Guards: api.HomeGuards{Forward: []string{"main"}, Fixed: []string{}}})
}

func (r rig) openAt(open api.OpenHomeCopy) error {
	r.T.Helper()
	_, err := r.asWest(r.Key, grant.ScopeWrite).OpenHomeCopy(r.T.Context(), open)
	return err
}

func (r rig) homeHas(sha string) bool {
	r.T.Helper()
	held, err := client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(r.T, hometest.Repo)), hometest.Patient).Has(r.T.Context(), []string{sha})
	r.must(err)
	return held[0]
}

// TestAPushAfterASecondMoveStartsFromNoCommitOfTheFirst covers a replica that sent a commit before the way back and takes no
// part in it. The home has a hole below that commit, and no ref names it when the copy opens again.
func TestAPushAfterASecondMoveStartsFromNoCommitOfTheFirst(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newRig(t, testserver.WithReplicas(1))
	first, one := hometest.CommitOn("one")
	second, two := hometest.CommitOn("two", one)
	r.left(slices.Concat(first, second))
	r.Push(first[1:], "topic", one)
	r.Node(2)
	other := client.New(r.Near.Replicas[0], client.StaticGrant(r.Near.NodeGrant(t, "ws1", 2, hometest.Repo)), hometest.Patient)
	ref, err := other.SwapRef(ctx, "late", 0, two)
	r.must(err)
	r.must(other.DeleteRef(ctx, "late", ref.Generation), other.DeleteRef(ctx, "topic", r.AtHome("topic").Generation))
	r.back(1)
	r.permit(r.startAgain())
	_, err = r.Operator().PassHomeMove(ctx, hometest.Path, api.PassHomeMove{})
	r.must(err, r.switchAgain(api.RefRules{}), r.Operator().OpenHomeMove(ctx, hometest.Path))
	lost := gitpack.Hash(first[0].Type, first[0].Data).String()
	if r.homeHas(lost) || !r.homeHas(two) {
		t.Fatal("the home has no hole below the commit")
	}
	_, err = other.SwapRef(ctx, "late", 0, two)
	r.must(err)
	if !r.homeHas(lost) {
		t.Error("a push after the second move left the hole of the first time")
	}
}

// TestASecondMoveRepairsAHoleOfTheClosedCopy covers a commit that a client left at the first home without an object. The
// other server got the object from elsewhere, so the way back passed and the copy closed with its hole. A second move that took
// the commit for a whole one would lose the object.
func TestASecondMoveRepairsAHoleOfTheClosedCopy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newRig(t)
	base := r.Line(3, "")
	first, one := hometest.CommitOn("one", base)
	second, two := hometest.CommitOn("two", one)
	objs := slices.Concat(first, second)
	r.left(objs)
	r.Push(objs[1:], "topic", two)
	r.back(2)
	lost := gitpack.Hash(first[0].Type, first[0].Data).String()
	has := r.homeHas
	if has(lost) || !has(two) {
		t.Fatal("the closed copy has no hole")
	}

	p := r.startAgain()
	r.permit(p)
	refs, err := r.Reader().Refs(ctx)
	r.must(err)
	open := api.OpenHomeCopy{HomeID: p.HomeID, Refs: refs, Check: true}
	refusedFor(t, r.openAt(open), api.MoveNotProven)
	open.NextID, open.Check = "hm_00000000000000000000", false
	refusedFor(t, r.openAt(open), api.MoveNotProven)
	refusedFor(t, r.switchAgain(api.RefRules{}), api.MoveNotProven)

	r.Set(nil)
	got, err := r.Operator().PassHomeMove(ctx, hometest.Path, api.PassHomeMove{})
	if want := (api.HomeMovePass{Refs: 2, Set: 1, Complete: true}); err != nil || got != want {
		t.Fatalf("pass = %+v, %v, want %+v", got, err, want)
	}
	if sent := r.Sent(); !slices.Contains(sent, lost) || slices.Contains(sent, base) || !has(lost) {
		t.Errorf("the pass sent %v, want %s and nothing that the copy has proven", sent, lost)
	}
	r.must(r.switchAgain(api.RefRules{}), r.Operator().OpenHomeMove(ctx, hometest.Path))
	r.At("topic", two)
}

// TestASecondMoveOpensTheClosedCopy covers the time between the switch and the open, in which nobody writes and a run can stop, and
// each late call of an earlier time.
func TestASecondMoveOpensTheClosedCopy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newGuardedRig(t)
	near, east := r.Operator(), r.homeOperator()
	base := r.Line(2, "")
	r.must(east.SetProtectedRefs(ctx, hometest.Repo, []string{"main"}))
	r.back(2)
	node := r.Node(2)
	cur, err := r.Reader().Ref(ctx, "topic")
	r.must(err)
	tip := r.Store(node, "after", base)[2]
	_, err = node.SwapRef(ctx, "topic", cur.Generation, tip)
	r.must(err)
	fresh := r.Store(node, "branch", tip)[2]
	_, err = node.SwapRef(ctx, "new", 0, fresh)
	r.must(err)

	_, err = near.StartHomeMove(ctx, hometest.Path, "east")
	r.must(err)
	if _, err := near.StartHomeMoveToCopy(ctx, hometest.Path, "east"); err == nil {
		t.Error("a move without the copy became one to it")
	}
	_, err = near.AbandonHomeMove(ctx, hometest.Path)
	r.must(err)
	p := r.startAgain()
	pass := func() (api.HomeMovePass, error) { return near.PassHomeMove(ctx, hometest.Path, api.PassHomeMove{}) }
	_, err = pass()
	refusedFor(t, err, api.MoveNoPermit)
	objs, _ := hometest.CommitOn("no permit")
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	if err := r.asWest(r.Key, grant.ScopeWrite).ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); !errors.Is(err, client.ErrHomeElsewhere) {
		t.Errorf("objects without a permit = %v, want ErrHomeElsewhere", err)
	}
	bad := p
	bad.HomeID = "hm_other"
	refusedFor(t, east.PermitHomeOpen(ctx, hometest.Path, bad), api.MoveCopyChanged)
	r.permit(p)
	if got, err := pass(); err != nil || got != (api.HomeMovePass{Refs: 3, Set: 2, Complete: true}) {
		t.Fatalf("pass = %+v, %v", got, err)
	}
	r.Set(nil)
	if got, err := pass(); err != nil || got != (api.HomeMovePass{Refs: 3, Complete: true}) || len(r.Sent()) > 0 {
		t.Fatalf("a pass with nothing left = %+v, %v, and it sent %v", got, err, r.Sent())
	}
	rules := api.RefRules{Protected: []string{"main"}}
	end := p
	end.Seconds = 0
	r.permit(end)
	refusedFor(t, r.switchAgain(rules), api.MoveNoPermit)
	r.permit(p)
	r.must(r.switchAgain(rules))
	r.permit(end)

	row, err := near.Repo(ctx, hometest.Path)
	if err != nil || row.Home != "east" || row.Opening == nil || *row.Opening != (api.ClosedCopy{HomeID: p.HomeID, Kid: p.Kid}) || row.Guards != nil {
		t.Fatalf("repo after the switch = %+v, %v", row, err)
	}
	r.At("topic", tip)
	r.At("new", fresh)
	opening := map[string]string{"reason": "opening", "home": "east"}
	next := r.Store(node, "next", fresh)[2]
	now, err := r.Reader().Ref(ctx, "new")
	r.must(err)
	_, err = node.SwapRef(ctx, "new", now.Generation, next)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, opening)
	refusedFor(t, near.SetHomeGuards(ctx, hometest.Path, api.HomeGuards{}), api.MoveOpening)
	_, err = near.HomeReturn(ctx, hometest.Path)
	refusedFor(t, err, api.MoveOpening)

	refusedFor(t, near.OpenHomeMove(ctx, hometest.Path), api.MoveNoPermit)
	r.permit(p)
	var late api.OpenHomeCopy
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/home/open" {
			return false
		}
		text, _ := io.ReadAll(q.Body)
		_ = json.Unmarshal(text, &late)
		q.Body = io.NopCloser(bytes.NewReader(text))
		r.Drop(q)
		return hometest.AnswerNothing(w, q)
	})
	hometest.FailsWith(t, near.OpenHomeMove(ctx, hometest.Path), 503, api.CodeHomeUnavailable, nil)
	r.Set(nil)
	r.must(near.OpenHomeMove(ctx, hometest.Path), near.OpenHomeMove(ctx, hometest.Path))
	r.At("topic", tip)
	at := r.AtHome("new")
	if at.Commit != fresh || at.Generation <= now.Generation {
		t.Errorf("new at the home = %+v, want %s above %d", at, fresh, now.Generation)
	}
	if got, err := east.ProtectedRefs(ctx, hometest.Repo); err != nil || !slices.Equal(got, rules.Protected) {
		t.Errorf("protected refs of the home = %v, %v", got, err)
	}
	if ref, err := node.SwapRef(ctx, "new", at.Generation, next); err != nil || ref.Commit != next {
		t.Errorf("a push after the open = %+v, %v", ref, err)
	}

	r.back(3)
	r.permit(r.startAgain())
	refusedFor(t, r.openAt(late), api.MoveCopyChanged)
	if row, err := east.Repo(ctx, hometest.Path); err != nil || row.Home != "west" {
		t.Errorf("the closed copy after a late open = %+v, %v", row, err)
	}
}
