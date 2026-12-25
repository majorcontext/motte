package homereads_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/testserver"
)

const run = "run_0000000000000001"

// mover is a repository of near, which east holds as its create left it.
type mover struct {
	*rig
	op, node *client.Client
}

func newMover(t *testing.T, opts ...testserver.Option) *mover {
	t.Helper()
	r := newRigWith(t, testserver.InMemory(), api.PutRepoRequest{Name: "n", Owner: "o"}, opts...)
	m := &mover{rig: r, op: r.operator(), node: r.node(1)}
	if _, err := m.op.StartHomeMove(t.Context(), path, "east"); err != nil {
		t.Fatal(err)
	}
	return m
}

// to moves a ref of near to a new commit and returns the commit. An empty content removes the ref.
func (m *mover) to(ref, content string, parents ...string) string {
	m.t.Helper()
	cur, err := m.reader().Ref(m.t.Context(), ref)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		m.t.Fatal(err)
	}
	if content == "" {
		if err := m.node.DeleteRef(m.t.Context(), ref, cur.Generation); err != nil {
			m.t.Fatal(err)
		}
		return ""
	}
	sha := m.store(m.node, content, parents...)[2]
	if _, err := m.node.SwapRef(m.t.Context(), ref, cur.Generation, sha); err != nil {
		m.t.Fatal(err)
	}
	return sha
}

func (m *mover) pass(want api.HomeMovePass) {
	m.t.Helper()
	if got, err := m.op.PassHomeMove(m.t.Context(), path, api.PassHomeMove{}); err != nil || got != want {
		m.t.Fatalf("pass = %+v, %v, want %+v", got, err, want)
	}
}

// refusedPass requires a pass that names the reason and the ref, and that writes nothing at home.
func (m *mover) refusedPass(reason api.MoveReason, ref string, how api.PassHomeMove) {
	m.t.Helper()
	m.set(nil)
	_, err := m.op.PassHomeMove(m.t.Context(), path, how)
	failsWith(m.t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(reason), "ref": ref})
	calls, _ := m.seen()
	for _, c := range calls {
		if strings.HasPrefix(c, "PUT ") || strings.HasPrefix(c, "DELETE ") {
			m.t.Errorf("a refused pass sent %s", c)
		}
	}
}

// homeRefs requires the refs of home.
func (m *mover) homeRefs(want map[string]string) {
	m.t.Helper()
	refs, err := client.New(m.home.URL, client.StaticGrant(m.home.ReadGrant(m.t, repo)), patient).Refs(m.t.Context())
	got := map[string]string{}
	for _, ref := range refs {
		got[ref.Name] = ref.Commit
	}
	if err != nil || len(got) != len(want) {
		m.t.Fatalf("refs at home = %v, %v, want %v", got, err, want)
	}
	for name, commit := range want {
		if got[name] != commit {
			m.t.Errorf("%s at home = %s, want %s", name, got[name], commit)
		}
	}
}

// TestAMoveCopiesTheRefsAndThenTheRepoLivesAtTheHome covers a private commit that leaves with a move, a ref that the
// home keeps after its delete here, a switch to rules or refs that the home lacks, and a write after the switch that
// stays here.
func TestAMoveCopiesTheRefsAndThenTheRepoLivesAtTheHome(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := newMover(t)
	base := m.to("main", "base")
	topic := m.to("topic", "topic", base)
	tag := m.to("refs/tags/v1", "tag", base)
	private := m.store(m.node, "snapshot", topic)
	m.set(nil)
	m.pass(api.HomeMovePass{Refs: 3, Set: 3, Complete: true})
	m.homeRefs(map[string]string{"main": base, "topic": topic, "refs/tags/v1": tag})
	m.mu.Lock()
	leaked := slices.ContainsFunc(private, func(name string) bool { return slices.Contains(m.sent, name) })
	m.mu.Unlock()
	if leaked {
		t.Error("the move sent an object that no ref reaches")
	}
	main := m.to("main", "next", base)
	m.to("topic", "")
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Removed: 1, Complete: true})
	m.pass(api.HomeMovePass{Refs: 2, Complete: true})
	m.homeRefs(map[string]string{"main": main, "refs/tags/v1": tag})

	change := api.SwitchHomeMove{Home: "east", Token: run, Rules: api.RefRules{Protected: []string{"main"}, Fixed: []string{}}, Guards: api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}}
	refused := func(reason api.MoveReason, ref string) {
		t.Helper()
		failsWith(t, m.op.SwitchHomeMove(ctx, path, change), 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(reason), "ref": ref})
	}
	hold := func(token string, seconds int) error {
		return m.op.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: token, Seconds: seconds})
	}
	refused(api.MoveHoldLost, "<nil>")
	failsWith(t, hold(run, 61), 400, api.CodeInvalidBody, nil)
	if err := hold(run, 60); err != nil {
		t.Fatal(err)
	}
	failsWith(t, hold("run_0000000000000002", 60), 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveHoldLost)})
	if _, err := m.node.SwapRef(ctx, "late", 0, main); !errors.Is(err, client.ErrBusy) {
		t.Errorf("a push in the hold = %v, want ErrBusy", err)
	}
	rules, err := testhook.Of(m.near).Meta.RefRules(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	change.Rules.Protected = append(slices.Clone(rules.Protected), "other")
	refused(api.MoveRefsMoved, "<nil>")
	change.Rules = api.RefRules{Protected: rules.Protected, Fixed: rules.Fixed}
	if err := hold(run, 0); err != nil {
		t.Fatal(err)
	}
	late := m.to("late", "late", main)
	if err := hold(run, 60); err != nil {
		t.Fatal(err)
	}
	refused(api.MoveRefsMoved, "late")
	m.pass(api.HomeMovePass{Refs: 3, Set: 1, Complete: true})
	for range 2 {
		if err := m.op.SwitchHomeMove(ctx, path, change); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.op.HomeMove(ctx, path); !errors.Is(err, client.ErrHomeElsewhere) {
		t.Errorf("the move after the switch = %v, want ErrHomeElsewhere", err)
	}
	got, err := m.reader().Ref(ctx, "late")
	if err != nil || got.Home != "east" || got.Commit != late || got.Generation != m.atHome("late").Generation {
		t.Fatalf("a read after the switch = %+v, %v", got, err)
	}
	after := m.store(m.node, "after", late)[2]
	if _, err := m.node.SwapRef(ctx, "late", got.Generation, after); err != nil || m.atHome("late").Commit != after {
		t.Errorf("a push after the switch: %v, and the home has %+v", err, m.atHome("late"))
	}
	fork := m.grow("fork", "main", base)
	m.refused("main", api.CodeHomeRefRewritten, "not_descended", main, fork, "main")
}

// TestAMoveTouchesNoRefAtTheHomeThatItDidNotPut covers the loss of the work of another writer at the home.
func TestAMoveTouchesNoRefAtTheHomeThatItDidNotPut(t *testing.T) {
	t.Parallel()
	for name, before := range map[string]func(m *mover) string{
		"a branch before the first pass":  func(m *mover) string { m.grow("x", "other"); return "other" },
		"a commit before the first pass":  func(m *mover) string { m.grow("x", "main"); return "main" },
		"another commit of a moved ref":   func(m *mover) string { m.pass(first); m.grow("x", "topic"); return "topic" },
		"a new ref after the first pass":  func(m *mover) string { m.pass(first); m.grow("x", "other"); return "other" },
		"a delete of a ref that it moved": func(m *mover) string { m.pass(first); m.deleteAtHome("topic"); return "topic" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newMover(t)
			m.to("main", "main")
			m.to("topic", "topic")
			ref := before(m)
			reason := api.MoveForeignRef
			if strings.Contains(name, "before") {
				reason = api.MoveHomeNotNew
			}
			m.to("topic", "")
			m.refusedPass(reason, ref, api.PassHomeMove{})
			m.refusedPass(reason, ref, api.PassHomeMove{})
		})
	}
}

var first = api.HomeMovePass{Refs: 2, Set: 2, Complete: true}

func (m *mover) deleteAtHome(ref string) {
	m.t.Helper()
	c := client.New(m.home.URL, client.StaticGrant(m.home.MergeGrant(m.t, repo)), patient)
	if err := c.DeleteRef(m.t.Context(), ref, m.atHome(ref).Generation); err != nil {
		m.t.Fatal(err)
	}
}

// TestAPassThatWasCutKnowsItsOwnWrites covers a pass that takes its own write for the one of another writer, because
// the answer or the write itself was lost, or the write arrived twice, and a move that is given up then.
func TestAPassThatWasCutKnowsItsOwnWrites(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := newMover(t)
	main := m.to("main", "main")
	one := m.to("topic", "one")
	cut := func(arrives bool) {
		t.Helper()
		sent := false
		m.set(func(w http.ResponseWriter, q *http.Request) bool {
			write := strings.HasPrefix(q.URL.Path, "/v1/vcs/refs/topic") && q.Method != http.MethodGet
			if write && arrives {
				m.forward(&bytesOnly{header: http.Header{}}, q, nil)
			}
			sent = sent || write
			return sent && answerNothing(w, q)
		})
		_, err := m.op.PassHomeMove(ctx, path, api.PassHomeMove{})
		failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east"})
		m.set(nil)
		m.skip(stepTime)
	}
	cut(true)
	two := m.to("topic", "two", one)
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
	three := m.to("topic", "three", two)
	cut(false)
	four := m.to("topic", "four", three)
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
	m.homeRefs(map[string]string{"main": main, "topic": four})
	m.to("topic", "twin", four)
	m.set(func(w http.ResponseWriter, q *http.Request) bool {
		if isSwap(q) {
			body, _ := io.ReadAll(q.Body)
			q.Body = io.NopCloser(bytes.NewReader(body))
			m.forward(&bytesOnly{header: http.Header{}}, q, nil)
			q.Body = io.NopCloser(bytes.NewReader(body))
		}
		return false
	})
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
	m.to("topic", "")
	cut(true)
	m.pass(api.HomeMovePass{Refs: 1, Complete: true})
	m.homeRefs(map[string]string{"main": main})
	five := m.to("topic", "five")
	cut(true)
	left, err := m.op.AbandonHomeMove(ctx, path)
	if err != nil || left.Home != "east" || !slices.Equal(left.Left, []string{"main", "topic"}) {
		t.Errorf("abandon = %+v, %v", left, err)
	}
	if _, err := m.op.HomeMove(ctx, path); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("an abandoned move = %v, want ErrNotFound", err)
	}
	m.homeRefs(map[string]string{"main": main, "topic": five})
}

// stepTime is how long a step has the move after its last write, as the contract says.
const stepTime = 2 * time.Minute

// skip moves the clock of both servers. A client from before it has a grant that is over.
func (m *mover) skip(d time.Duration) {
	m.t.Helper()
	m.skipped.Add(int64(d))
	if err := m.keys.Reload(m.t.Context()); err != nil {
		m.t.Fatal(err)
	}
	m.op = m.operator()
}

var noRules = api.SwitchHomeMove{Home: "east", Token: run, Rules: api.RefRules{Protected: []string{}, Fixed: []string{}}}

func untilOf(t *testing.T, refused error) time.Time {
	t.Helper()
	var ce *client.Error
	_ = errors.As(refused, &ce)
	at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(ce.Details["until"]))
	if err != nil {
		t.Fatal(err)
	}
	return at
}

// taken requires that another step has the move, so each kind of step is refused with one time and sends nothing to the
// home. It returns the time.
func (m *mover) taken() (until time.Time) {
	m.t.Helper()
	before, _ := m.seen()
	_, pass := m.op.PassHomeMove(m.t.Context(), path, api.PassHomeMove{})
	_, abandon := m.op.AbandonHomeMove(m.t.Context(), path)
	for _, err := range []error{pass, abandon, m.op.SwitchHomeMove(m.t.Context(), path, noRules)} {
		failsWith(m.t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveStepRuns), "home": "east"})
		at := untilOf(m.t, err)
		if !until.IsZero() && !at.Equal(until) {
			m.t.Fatalf("until = %v, want %v", at, until)
		}
		until = at
	}
	if after, _ := m.seen(); len(after) != len(before) {
		m.t.Errorf("the refused steps sent %v", after[len(before):])
	}
	return until
}

// TestOneStepOfAMoveRunsAtATime covers a second step between the write of a pass and its answer.
func TestOneStepOfAMoveRunsAtATime(t *testing.T) {
	t.Parallel()
	m := newMover(t)
	m.to("main", "main")
	one := m.to("topic", "one")
	arrived, answer := make(chan struct{}), make(chan struct{})
	m.set(func(w http.ResponseWriter, q *http.Request) bool {
		if !isSwap(q) || !strings.HasSuffix(q.URL.Path, "/topic") {
			return false
		}
		m.forward(w, q, nil)
		close(arrived)
		<-answer
		return true
	})
	slow := make(chan error)
	go func() {
		got, err := client.New(m.near.URL, client.StaticGrant(m.near.OperatorGrant(t)), patient).PassHomeMove(t.Context(), path, api.PassHomeMove{})
		if err == nil && got != first {
			err = fmt.Errorf("pass = %+v, want %+v", got, first)
		}
		slow <- err
	}()
	<-arrived
	m.to("topic", "two", one)
	m.taken()
	close(answer)
	if err := <-slow; err != nil {
		t.Fatal(err)
	}
	m.set(nil)
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
}

// lose has a pass whose write of topic gets no answer, and returns what sends that write to the home after all.
func (m *mover) lose(end func(cancel func(), w http.ResponseWriter, q *http.Request)) func() int {
	m.t.Helper()
	var late *http.Request
	var body []byte
	ctx, cancel := context.WithCancel(m.t.Context())
	defer cancel()
	m.set(func(w http.ResponseWriter, q *http.Request) bool {
		if late != nil || q.Method == http.MethodGet || !strings.HasPrefix(q.URL.Path, "/v1/vcs/refs/topic") {
			return false
		}
		late = q.Clone(m.t.Context())
		body, _ = io.ReadAll(q.Body)
		end(cancel, w, q)
		return true
	})
	if _, err := m.op.PassHomeMove(ctx, path, api.PassHomeMove{}); err == nil {
		m.t.Fatal("a pass whose write got no answer succeeded")
	}
	m.set(nil)
	return func() int {
		w := httptest.NewRecorder()
		late.Body = io.NopCloser(bytes.NewReader(body))
		m.forward(w, late, nil)
		return w.Code
	}
}

func badGateway(_ func(), w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusBadGateway)
}

// TestAWriteWithoutAnAnswerKeepsTheMove covers a write that reaches the home after a later step: it could move a ref
// back, or bring back one that is deleted, also after the switch or in the next move.
func TestAWriteWithoutAnAnswerKeepsTheMove(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(cancel func(), w http.ResponseWriter, q *http.Request){
		"a 5xx":               badGateway,
		"a broken connection": func(func(), http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"a cancelled call":    func(cancel func(), _ http.ResponseWriter, q *http.Request) { cancel(); <-q.Context().Done() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			m := newMover(t)
			main := m.to("main", "main")
			m.to("topic", "one")
			late := map[string]func() int{"create": m.lose(end)}
			until := m.taken()
			m.skip(time.Minute)
			if again := m.taken(); !again.Equal(until) {
				t.Errorf("the time after refused steps = %v, want %v", again, until)
			}
			m.skip(until.Sub(m.now()))
			m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
			two := m.to("topic", "two")
			late["move"] = m.lose(end)
			m.taken()
			m.skip(stepTime)
			m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
			m.homeRefs(map[string]string{"main": main, "topic": two})
			m.to("topic", "")
			late["removal"] = m.lose(end)
			m.taken()
			m.skip(stepTime)
			m.pass(api.HomeMovePass{Refs: 1, Removed: 1, Complete: true})
			if err := m.op.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: run, Seconds: 60}); err != nil {
				t.Fatal(err)
			}
			if err := m.op.SwitchHomeMove(ctx, path, noRules); err != nil {
				t.Fatal(err)
			}
			for what, send := range late {
				if got := send(); got != http.StatusUnauthorized {
					t.Errorf("a late %s = %d, want 401", what, got)
				}
			}
			m.homeRefs(map[string]string{"main": main})
		})
	}
}

// TestAnAbandonWaitsForAWriteWithoutAnAnswer covers the next move to the same home, which does not know the writes of
// the abandoned one.
func TestAnAbandonWaitsForAWriteWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := newMover(t)
	m.to("topic", "one")
	create := m.lose(badGateway)
	m.taken()
	m.skip(stepTime)
	if left, err := m.op.AbandonHomeMove(ctx, path); err != nil || !slices.Equal(left.Left, []string{"main", "topic"}) {
		t.Fatalf("abandon = %+v, %v", left, err)
	}
	if _, err := m.op.StartHomeMove(ctx, path, "east"); err != nil {
		t.Fatal(err)
	}
	m.pass(api.HomeMovePass{Refs: 2, Set: 1, Complete: true})
	m.to("topic", "")
	m.pass(api.HomeMovePass{Refs: 1, Removed: 1, Complete: true})
	if got := create(); got != http.StatusUnauthorized {
		t.Errorf("a create of the abandoned move = %d, want 401", got)
	}
}

// TestASwitchThatLostTheMoveChangesNothing covers a switch that stops after its reads until a later pass has a write on
// its way: that write would arrive after the switch.
func TestASwitchThatLostTheMoveChangesNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := newMover(t)
	base := m.to("main", "base")
	m.to("topic", "one")
	m.pass(first)
	if err := m.op.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: run, Seconds: 60}); err != nil {
		t.Fatal(err)
	}
	reads, resume := make(chan struct{}), make(chan struct{})
	var seen atomic.Bool
	m.set(func(w http.ResponseWriter, q *http.Request) bool {
		if seen.Swap(true) {
			return false
		}
		m.forward(w, q, nil)
		close(reads)
		<-resume
		return true
	})
	old := make(chan error)
	op := m.op
	go func() { old <- op.SwitchHomeMove(ctx, path, noRules) }()
	<-reads
	m.skip(stepTime)
	if err := m.op.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: run}); err != nil {
		t.Fatal(err)
	}
	m.to("topic", "two")
	m.lose(badGateway)
	m.to("topic", "one")
	if err := m.op.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: run, Seconds: 60}); err != nil {
		t.Fatal(err)
	}
	close(resume)
	failsWith(t, <-old, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveStepLost)})
	m.taken()
	m.skip(stepTime)
	m.pass(api.HomeMovePass{Refs: 2, Complete: true})
	if got := m.atHome("main").Commit; got != base {
		t.Errorf("main at home = %s, want %s", got, base)
	}
}

// stepStore runs put before each store of a write that a pass is about to send.
type stepStore struct {
	meta.Store
	put func(refs []meta.MovedRef) error
}

func (s stepStore) PutMovedRefs(ctx context.Context, repo string, step meta.MoveStep, refs []meta.MovedRef) error {
	if !step.Until.IsZero() {
		if err := s.put(refs); err != nil {
			return err
		}
	}
	return s.Store.PutMovedRefs(ctx, repo, step, refs)
}

// TestAPassSendsNoWriteWithoutTheStore covers a write that no later step knows, because the store failed, and a write
// with a grant that outlives the step, because the store was slow.
func TestAPassSendsNoWriteWithoutTheStore(t *testing.T) {
	t.Parallel()
	const slow = 10 * time.Second
	for name, c := range map[string]struct {
		wait  time.Duration
		err   error
		sends bool
	}{"a failure": {err: errors.New("the store is down")}, "a late answer": {wait: 2 * slow}, "a slow answer": {wait: slow, sends: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var m *mover
			var stored time.Time
			m = newMover(t, testserver.WithMetaWrap(func(s meta.Store) meta.Store {
				return stepStore{s, func([]meta.MovedRef) error {
					stored = m.now()
					m.skipped.Add(int64(c.wait))
					return c.err
				}}
			}))
			m.to("topic", "one")
			var exp int64
			m.set(func(_ http.ResponseWriter, q *http.Request) bool {
				if isSwap(q) {
					payload, _, _ := strings.Cut(strings.TrimPrefix(q.Header.Get("Authorization"), "Bearer mg1."), ".")
					raw, _ := base64.RawURLEncoding.DecodeString(payload)
					var claims grant.Claims
					_ = json.Unmarshal(raw, &claims)
					exp = claims.Exp
				}
				return false
			})
			_, err := m.op.PassHomeMove(t.Context(), path, api.PassHomeMove{})
			if (err == nil) != c.sends || (exp != 0) != c.sends {
				t.Errorf("pass = %v, and the grant of its write ends at %d", err, exp)
			}
			if c.sends {
				if end := stored.Add(time.Minute); exp > end.Unix() {
					t.Errorf("the grant ends at %d, want at most %d", exp, end.Unix())
				}
				return
			}
			until := m.taken()
			if c.err == nil {
				failsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveStepLost)})
				if at := untilOf(t, err); !at.Truncate(time.Microsecond).Equal(until) {
					t.Errorf("the lost step says %v, want %v", at, until)
				}
			}
		})
	}
}

// TestAMoveNamesWhatStandsInItsWay covers a move that changes the home and only then finds that it cannot end.
func TestAMoveNamesWhatStandsInItsWay(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := newMover(t)
	_, err := m.op.StartHomeMove(ctx, path, "west")
	failsWith(t, err, 400, api.CodeInvalidBody, nil)
	m.to("main", "main")
	if _, err := testhook.Of(m.near).Meta.MergeRef(ctx, repo, "refs/upstream/main", 0, m.store(m.node, "up")[2]); err != nil {
		t.Fatal(err)
	}
	m.refusedPass(api.MoveUpstreamRefs, "refs/upstream/main", api.PassHomeMove{})
	got, err := m.op.PassHomeMove(ctx, path, api.PassHomeMove{WithoutUpstream: true})
	if want := (api.HomeMovePass{Refs: 1, Set: 1, Complete: true}); err != nil || got != want {
		t.Errorf("a pass without the upstream tips = %+v, %v, want %+v", got, err, want)
	}
	protect := func(refs ...string) {
		if err := client.New(m.home.URL, client.StaticGrant(m.home.OperatorGrant(t)), patient).SetProtectedRefs(ctx, repo, append([]string{}, refs...)); err != nil {
			t.Error(err)
		}
	}
	m.to("main", "next")
	m.set(func(_ http.ResponseWriter, q *http.Request) bool {
		if isSwap(q) {
			protect("main")
		}
		return false
	})
	_, err = m.op.PassHomeMove(ctx, path, api.PassHomeMove{WithoutUpstream: true})
	failsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveHomeRules), "ref": "main"})
	m.refusedPass(api.MoveHomeRules, "main", api.PassHomeMove{WithoutUpstream: true})
	protect()
	if got, err := m.op.PassHomeMove(ctx, path, api.PassHomeMove{WithoutUpstream: true}); err != nil || got.Set != 1 {
		t.Errorf("a pass after the rules are gone = %+v, %v", got, err)
	}
}

// TestAMoveRefusesAHistoryThatCouldNotComeBack covers a history over the limit of the proof of a move back, which would
// strand the repository at the home. Its commits name one parent many times, so three objects pass the limit.
func TestAMoveRefusesAHistoryThatCouldNotComeBack(t *testing.T) {
	t.Parallel()
	m := newMover(t)
	base := m.to("main", "base")
	var objs []gitpack.Object
	tip := base
	for n := range 3 {
		add, _ := commitOn(fmt.Sprint(n))
		head, rest, _ := bytes.Cut(add[2].Data, []byte("\n"))
		var data bytes.Buffer
		fmt.Fprintf(&data, "%s\nparent %s\n", head, tip)
		data.Write(bytes.Repeat([]byte("parent "+base+"\n"), 340_000))
		data.Write(rest)
		add[2].Data = data.Bytes()
		tip = gitpack.Hash(gitpack.Commit, add[2].Data).String()
		objs = append(objs, add...)
	}
	m.importTo(client.New(m.near.URL, client.StaticGrant(m.near.ImportGrant(t, repo)), patient), objs)
	if _, err := testhook.Of(m.near).Meta.MergeRef(t.Context(), repo, "wide", 0, tip); err != nil {
		t.Fatal(err)
	}
	_, err := m.op.PassHomeMove(t.Context(), path, api.PassHomeMove{})
	failsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveHistoryLarge), "ref": "wide"})
}
