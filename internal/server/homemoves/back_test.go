package homemoves_test

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
)

const tag = "refs/tags/v1"

// goesBack requires that err names exactly the refs of want, as "name from to reason", each with the command that accepts it.
func goesBack(t *testing.T, err error, want ...string) {
	t.Helper()
	refusedFor(t, err, api.MoveRefGoesBack)
	var ce *client.Error
	_ = errors.As(err, &ce)
	refs, more := ce.RefsBack()
	got := backLines(refs)
	for _, ref := range refs {
		to := "--to " + ref.To
		if ref.To == "" {
			to = "--gone"
		}
		if command := "motte repo accept --from " + ref.From + " " + to + " -- " + hometest.Path + " " + ref.Name; ref.Accept != command {
			t.Errorf("accept of %s = %q, want %q", ref.Name, ref.Accept, command)
		}
	}
	if !slices.Equal(got, want) || more != 0 {
		t.Fatalf("refs = %q and %d more, want %q", got, more, want)
	}
}

func backLines(refs []api.RefBack) (lines []string) {
	for _, ref := range refs {
		lines = append(lines, strings.Join([]string{ref.Name, ref.From, ref.To, ref.Reason}, " "))
	}
	return lines
}

func (r rig) accept(at *client.Client, ref, from, to string) error {
	return at.AcceptHomeRef(r.T.Context(), hometest.Path, api.AcceptHomeRef{Ref: ref, From: from, To: to, Gone: to == ""})
}

// TestAWayBackNeverLosesAGuardedRefUnseen covers a home that came back from a backup of the time when it was closed: its
// last list is older than what this server accepted since.
func TestAWayBackNeverLosesAGuardedRefUnseen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newGuardedRig(t)
	near, east := r.Operator(), r.homeOperator()
	one := r.Grow("one", "main")
	newer, two := hometest.CommitOn("two", one)
	other, side := hometest.CommitOn("side", one)
	r.left(slices.Concat(newer, other))
	r.Push(nil, "topic", one)
	r.At("main", one)
	_, err := east.StartHomeReturn(ctx, hometest.Path, r.Key.Kid)
	r.must(err)
	r.returned(2)
	if out, err := near.CheckHomeReturn(ctx, hometest.Path); err != nil || len(out.Refs) > 0 {
		t.Errorf("check of a way back that loses nothing = %+v, %v", out, err)
	}
	db, there := testhook.Of(r.Near).Meta, testhook.Of(r.Home).Meta
	row, err := db.Repo(ctx, hometest.Path)
	r.must(err)
	_, err = db.AddHomeRefs(ctx, hometest.Repo, row.HomeID, map[string]string{tag: one})
	r.must(err)
	fresh, err := there.MergeRef(ctx, hometest.Repo, tag+"0", 0, one)
	r.must(err)
	was, err := db.HomeRefs(ctx, hometest.Repo)
	r.must(err)
	_, err = near.CheckHomeReturn(ctx, hometest.Path)
	goesBack(t, err, tag+" "+one+"  gone")
	if got, err := db.HomeRefs(ctx, hometest.Repo); err != nil || !maps.Equal(got, was) {
		t.Errorf("accepted commits after a check = %v, %v, want %v", got, err, was)
	}
	r.must(there.MergeDeleteRef(ctx, hometest.Repo, tag+"0", fresh.Generation, meta.WriterMerge, nil), r.accept(near, tag, one, ""))
	r.must(east.HoldHomeMove(ctx, hometest.Path, api.HoldHomeMove{Token: run, Seconds: 60}), near.CloseHomeReturn(ctx, hometest.Path, run))
	r.must(db.MoveHomeRef(ctx, meta.HomeRefMove{Repo: hometest.Repo, HomeID: row.HomeID, Name: "main", Old: one, Commit: two}))
	_, err = db.AddHomeRefs(ctx, hometest.Repo, row.HomeID, map[string]string{tag: one})
	r.must(err, db.AddHomeTips(ctx, hometest.Repo, row.HomeID, []meta.HomeTip{{Name: tag, Commit: two, Generation: 1 << 40}, {Name: "topic", Commit: two, Generation: 1 << 40}}))

	gone := tag + " " + one + "  gone"
	_, err = near.CheckHomeReturn(ctx, hometest.Path)
	goesBack(t, err, "main "+two+" "+one+" not_descended", gone)
	var ce *client.Error
	_ = errors.As(err, &ce)
	if refs, _ := ce.RefsBack(); refs[1].Last != two || refs[1].SeenAt == nil {
		t.Errorf("a ref that is gone = %+v, want its last tip %s and the time", refs[1], two)
	}
	goesBack(t, near.OpenHomeReturn(ctx, hometest.Path), "main "+two+" "+one+" not_descended", gone)
	if at, err := near.HomeReturn(ctx, hometest.Path); err != nil || !at.Closed {
		t.Errorf("state after a refused open = %+v, %v", at, err)
	}
	r.must(r.accept(near, "main", two, side), r.accept(near, tag, one, ""))
	goesBack(t, near.OpenHomeReturn(ctx, hometest.Path), "main "+side+" "+one+" not_descended")
	r.must(r.accept(near, "main", side, one))
	out, err := near.CheckHomeReturn(ctx, hometest.Path)
	if got := backLines(out.Refs); err != nil || !slices.Equal(got, []string{"topic " + two + " " + one + " not_descended"}) {
		t.Errorf("refs without a guard that go back = %q, %v", got, err)
	}
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path == "/v1/vcs/home/last" {
			_ = db.MoveHomeRef(ctx, meta.HomeRefMove{Repo: hometest.Repo, HomeID: row.HomeID, Name: "main", Old: one, Commit: two})
		}
		return false
	})
	if err := near.OpenHomeReturn(ctx, hometest.Path); !errors.Is(err, client.ErrBusy) {
		t.Errorf("an open while a read accepts a newer commit = %v, want a refusal", err)
	}
	r.Set(nil)
	goesBack(t, near.OpenHomeReturn(ctx, hometest.Path), "main "+two+" "+one+" not_descended")
	r.must(r.accept(near, "main", two, one), near.OpenHomeReturn(ctx, hometest.Path))
	r.At("main", one)
	replaced, err := db.ReplacedRefs(ctx, hometest.Repo, meta.ReplacedRef{}, 1000)
	if !slices.ContainsFunc(replaced, func(ref meta.ReplacedRef) bool { return ref.Name == tag && ref.Commit == two }) {
		t.Errorf("replaced refs = %+v, %v, want the tip %s", replaced, err, two)
	}
}

// TestASecondMoveNeverLosesAGuardedRefUnseen covers a server that came back from a backup of the time before the first
// move: the last list of the closed copy is newer than its refs. An accept can come before, between and after the calls of
// people who push.
func TestASecondMoveNeverLosesAGuardedRefUnseen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newGuardedRig(t)
	near, east := r.Operator(), r.homeOperator()
	one := r.Grow("one", "main")
	two := r.Grow("two", "main", one)
	r.Push(nil, tag, one)
	r.Push(nil, "topic", two)
	r.must(east.SetProtectedRefs(ctx, hometest.Repo, []string{"release"}), east.SetFixedRefs(ctx, hometest.Repo, []string{"refs/tags/*"}))
	r.back(3)
	r.must(near.SetFixedRefs(ctx, hometest.Repo, []string{}))
	node := r.Node(2)
	side, three := r.Store(node, "side", one)[2], r.Store(node, "three", two)[2]
	rules := api.RefRules{Protected: []string{"release"}}
	set := func(ref, commit string) {
		t.Helper()
		cur, err := r.Reader().Ref(ctx, ref)
		r.must(err)
		if commit == "" {
			err = node.DeleteRef(ctx, ref, cur.Generation)
		} else {
			_, err = node.SwapRef(ctx, ref, cur.Generation, commit)
		}
		r.must(err)
	}
	set("topic", one)
	set("main", one)
	set(tag, "")
	p := r.startAgain()
	r.permit(p)
	check := func() (api.HomeOpenCheck, error) {
		t.Helper()
		_, err := near.PassHomeMove(ctx, hometest.Path, api.PassHomeMove{})
		r.must(err)
		return near.CheckHomeMove(ctx, hometest.Path, api.CheckHomeMove{Guards: api.HomeGuards{Forward: []string{"main"}}})
	}
	back, gone := "main "+two+" "+one+" not_descended", tag+" "+one+"  gone"
	_, err := check()
	goesBack(t, err, back, gone)
	goesBack(t, r.switchAgain(rules), back, gone)
	r.must(near.HoldHomeMove(ctx, hometest.Path, api.HoldHomeMove{Token: run}))
	if row, err := near.Repo(ctx, hometest.Path); err != nil || row.Home != "" {
		t.Fatalf("repo after a refused switch = %+v, %v", row, err)
	}
	hometest.FailsWith(t, r.accept(east, "main", one, one), 409, api.CodeGenerationConflict, map[string]string{"commit": two})
	r.must(r.accept(east, tag, one, ""), r.accept(east, "main", two, side))
	_, err = check()
	goesBack(t, err, "main "+side+" "+one+" not_descended")
	if row, err := east.Repo(ctx, hometest.Path); err != nil || row.Home != "west" {
		t.Errorf("the closed copy after an accept = %+v, %v", row, err)
	}
	if _, err := client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(t, hometest.Repo)), hometest.Patient).Refs(ctx); !errors.Is(err, client.ErrHomeElsewhere) {
		t.Errorf("a read at the closed copy after an accept = %v", err)
	}

	set("main", three)
	out, err := check()
	if got := backLines(out.Refs); err != nil || !slices.Equal(got, []string{"topic " + two + " " + one + " not_descended"}) {
		t.Errorf("refs without a guard that go back = %q, %v", got, err)
	}
	set("main", one)
	r.must(r.accept(east, "main", side, one))
	_, err = check()
	r.must(err)
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		older := q.URL.Path == "/v1/vcs/home/open"
		if older {
			http.Error(w, `{"error":{"code":"invalid_body","message":"m"}}`, http.StatusBadRequest)
		}
		return older
	})
	refusedFor(t, r.switchAgain(rules), api.MoveHomeOlder)
	r.Set(nil)
	r.must(r.switchAgain(rules), r.accept(east, "main", one, side))
	goesBack(t, near.OpenHomeMove(ctx, hometest.Path), "main "+side+" "+one+" not_descended")
	r.must(r.accept(east, "main", side, one), near.OpenHomeMove(ctx, hometest.Path))
	r.At("main", one)
	r.At("topic", one)
}
