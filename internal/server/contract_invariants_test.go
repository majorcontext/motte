package server_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
)

func TestContractInvariants(t *testing.T) {
	t.Parallel()
	runOn(t, sharedEvery, map[string]func(*testing.T, backend){
		"op heads compare and swap": contractOpHeadsAreACompareAndSwap,
		"racing ref creates":        contractRacingRefCreatesHaveOneWinner,
		"racing op head swaps":      contractRacingOpHeadSwapsHaveOneWinner,
		"higher claim fences":       contractHigherClaimFencesOlderWrites,
		"land id and lost response": contractLandIDGivesOneLandAfterALostResponse,
		"land id after ack":         contractLandIDStaysUsedAfterTheAck,
	})
}

// Pruning the events and reserving the identifier of a deleted repository act on the whole server, so each case runs on a
// server of its own.
func TestContractInvariantsOnServersOfTheirOwn(t *testing.T) {
	onEveryBackend(t, map[string]func(*testing.T, backend){
		"events cursor pruned":       contractPrunedEventCursorAnswersGone,
		"repo delete and id reserve": contractDeletedRepoIDIsNeverUsedAgain,
	})
}

func contractOpHeadsAreACompareAndSwap(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	e.want(e.claim(e.nameOf("ws1"), 1, e.repoName()), 200, "")
	node := e.Client(e.nodeGrant(e.nameOf("ws1"), 1))
	ctx := context.Background()
	first, err := node.SwapOpHeads(ctx, 0, []string{opA})
	if err != nil {
		t.Fatal(err)
	}
	for _, expect := range []int64{0, first.Generation + 5} {
		_, err := node.SwapOpHeads(ctx, expect, []string{opB})
		refuses(t, err, client.ErrGenerationConflict, 409)
	}
	if got, err := node.OpHeads(ctx); err != nil || got.Generation != first.Generation || len(got.Heads) != 1 || got.Heads[0] != opA {
		t.Errorf("heads after refused swaps = %+v, %v; want the first heads at generation %d", got, err, first.Generation)
	}
	second, err := node.SwapOpHeads(ctx, first.Generation, []string{opB})
	if err != nil || second.Generation <= first.Generation {
		t.Errorf("swap at the stored generation = %+v, %v; want a higher generation", second, err)
	}
}

const (
	opA = "aaaaaaaaaaaaaaaa"
	opB = "bbbbbbbbbbbbbbbb"
)

func race(n int, fn func(i int) error) (won int, lost []error) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := fn(i)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				won++
			} else {
				lost = append(lost, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	return won, lost
}

func contractRacingRefCreatesHaveOneWinner(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	e.want(e.claim(e.nameOf("ws1"), 1, e.repoName()), 200, "")
	node := e.Client(e.nodeGrant(e.nameOf("ws1"), 1))
	won, lost := race(8, func(i int) error {
		commit := commitA
		if i%2 == 1 {
			commit = commitB
		}
		_, err := node.SwapRef(context.Background(), "race", 0, commit)
		return err
	})
	if won != 1 {
		t.Errorf("%d creates of one ref won, want exactly 1", won)
	}
	for _, err := range lost {
		refuses(t, err, client.ErrGenerationConflict, 409)
	}
}

func contractRacingOpHeadSwapsHaveOneWinner(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	e.want(e.claim(e.nameOf("ws1"), 1, e.repoName()), 200, "")
	node := e.Client(e.nodeGrant(e.nameOf("ws1"), 1))
	won, lost := race(8, func(int) error {
		_, err := node.SwapOpHeads(context.Background(), 0, []string{opA})
		return err
	})
	if won != 1 {
		t.Errorf("%d swaps at generation 0 won, want exactly 1", won)
	}
	for _, err := range lost {
		refuses(t, err, client.ErrGenerationConflict, 409)
	}
}

func contractHigherClaimFencesOlderWrites(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	e.want(e.claim(e.nameOf("ws1"), 1, e.repoName()), 200, "")
	old := e.Client(e.nodeGrant(e.nameOf("ws1"), 1))
	const writers, afterClaim = 4, 3
	var raised atomic.Bool
	var names atomic.Int64
	var started, done sync.WaitGroup
	var mu sync.Mutex
	var problems []string
	for range writers {
		started.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			first, after := true, 0
			for after < afterClaim {
				fenced := raised.Load()
				_, err := old.SwapRef(context.Background(), fmt.Sprintf("w%d", names.Add(1)), 0, commitA)
				if first {
					first = false
					started.Done()
				}
				if !fenced {
					continue
				}
				after++
				if !errors.Is(err, client.ErrClaimLost) {
					mu.Lock()
					problems = append(problems, fmt.Sprintf("a write that began after the higher claim returned = %v, want vcs_claim_lost", err))
					mu.Unlock()
				}
			}
		}()
	}
	started.Wait()
	e.want(e.claim(e.nameOf("ws1"), 2, e.repoName()), 200, "")
	raised.Store(true)
	done.Wait()
	for _, p := range problems {
		t.Error(p)
	}
}

type lostResponse struct{ base http.RoundTripper }

func (l lostResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := l.base.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	resp.Body.Close()
	return nil, errors.New("the response was lost")
}

func contractLandIDGivesOneLandAfterALostResponse(t *testing.T, on backend) {
	t.Parallel()
	l := newLandEnv(t, newEnvOn(t, on))
	ctx := context.Background()
	var o objSet
	first := o.commit(map[string]string{"a": "1"}, "", "a", l.root)
	second := o.commit(map[string]string{"a": "1", "b": "1"}, "", "b", first)
	o.upload(t, l.env, l.repo)
	req := api.LandRequest{ID: "lost-response-1", Ref: "main", Base: l.root, Head: first}
	lossy := l.Client(l.MergeGrant(t, l.repo), client.WithHTTPClient(&http.Client{Transport: lostResponse{http.DefaultTransport}}))
	if _, err := lossy.Land(ctx, l.repo, req); err == nil {
		t.Fatal("the land through a lost response returned no error")
	}
	landed := l.tip("main")
	if landed.Commit != first {
		t.Fatalf("main = %+v after the land whose response was lost, want %s", landed, first)
	}
	if _, err := l.merge.Land(ctx, l.repo, api.LandRequest{ID: "advance-main-1", Ref: "main", Base: first, Head: second}); err != nil {
		t.Fatal(err)
	}
	moved := l.tip("main")
	got, err := l.merge.Land(ctx, l.repo, req)
	if err != nil || got.Tip != first || got.Generation != landed.Generation {
		t.Errorf("retry after the ref moved = %+v, %v; want the first outcome, tip %s at generation %d", got, err, first, landed.Generation)
	}
	if tip := l.tip("main"); tip.Commit != second || tip.Generation != moved.Generation {
		t.Errorf("main = %+v after the retry; want it unchanged at %+v", tip, moved)
	}
}

func contractLandIDStaysUsedAfterTheAck(t *testing.T, on backend) {
	t.Parallel()
	l := newLandEnv(t, newEnvOn(t, on))
	var o objSet
	head := o.commit(map[string]string{"a": "1"}, "", "a", l.root)
	o.upload(t, l.env, l.repo)
	req := api.LandRequest{ID: "acked-land-1", Ref: "main", Base: l.root, Head: head}
	if _, err := l.merge.Land(context.Background(), l.repo, req); err != nil {
		t.Fatal(err)
	}
	if err := l.merge.AckLand(context.Background(), l.repo, req.ID); err != nil {
		t.Fatal(err)
	}
	_, err := l.merge.Land(context.Background(), l.repo, req)
	refuses(t, err, client.ErrLandAcknowledged, 410)
}

func contractPrunedEventCursorAnswersGone(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	ctx := context.Background()
	op := e.Client(e.operator())
	node := e.Client(e.MergeGrant(t, repoText))
	if _, err := node.SwapRef(ctx, "main", 0, commitA); err != nil {
		t.Fatal(err)
	}
	_, cursor, err := op.Events(ctx, "", 1000)
	if err != nil || cursor == "" {
		t.Fatalf("events = %q, %v", cursor, err)
	}
	if _, err := node.SwapRef(ctx, "dev", 0, commitA); err != nil {
		t.Fatal(err)
	}
	e.PruneEvents(t, time.Now().Add(time.Hour))
	_, _, err = op.Events(ctx, cursor, 0)
	refuses(t, err, client.ErrEventsPruned, 410)
	if _, fresh, err := op.Events(ctx, client.FromLatest, 0); err != nil || fresh == "" {
		t.Errorf("from latest after the prune = %q, %v; want a usable cursor", fresh, err)
	}
}

func contractDeletedRepoIDIsNeverUsedAgain(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	ctx := context.Background()
	op := e.Client(e.operator())
	path, err := op.CreateRepoWithID(ctx, "delete-key-1", "widgets", "o1")
	if err != nil {
		t.Fatal(err)
	}
	text := "native:" + path
	e.want(e.call(http.MethodPut, "/v1/workspaces/ws1/claim", e.operator(), map[string]any{"epoch": 1, "owner": "o1", "repo": text}), 200, "")
	node, merge, read := e.Client(e.NodeGrant(t, "ws1", 1, text)), e.Client(e.MergeGrant(t, text)), e.Client(e.readGrant(text))
	if refs, err := read.Refs(ctx); err != nil || len(refs) != 1 {
		t.Fatalf("refs before the delete = %v, %v; want the main ref of the root commit", refs, err)
	}
	first := e.call(http.MethodDelete, "/v1/repos/"+path, e.operator(), nil)
	if first.status != http.StatusAccepted || first.body["state"] != "deleting" || first.body["path"] != path {
		t.Fatalf("first delete = %d %v, want 202 with the path and state deleting", first.status, first.body)
	}
	if again := e.call(http.MethodDelete, "/v1/repos/"+path, e.operator(), nil); again.status != http.StatusAccepted && again.status != http.StatusNoContent {
		t.Errorf("repeat of the delete answered %d, want 202 or 204", again.status)
	}
	_, err = read.Refs(ctx)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = merge.SwapRef(ctx, "main", 0, commitA)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = node.SwapRef(ctx, "x", 0, commitA)
	refuses(t, err, client.ErrUnauthorized, 401)
	e.want(e.call(http.MethodPut, "/v1/workspaces/ws2/claim", e.operator(), map[string]any{"epoch": 1, "owner": "o1", "repo": text}), 403, "vcs_repo_forbidden")
	_, err = op.CreateRepoWithID(ctx, "delete-key-1", "widgets", "o1")
	refuses(t, err, client.ErrRepoDeleted, 410)
	renamed, err := op.CreateRepo(ctx, "widgets", "o1")
	if err != nil || renamed == path {
		t.Errorf("a new repository of the same name = %q, %v; want a new path", renamed, err)
	}
	_, err = op.DeleteRepo(ctx, "repo_00000000000000000000000000")
	refuses(t, err, client.ErrNotFound, 404)
	r := e.call(http.MethodPost, "/v1/repos/"+path+"/restore", e.operator(), map[string]any{})
	if r.status != http.StatusNotFound && r.status != http.StatusMethodNotAllowed {
		t.Errorf("restore answered %d %q; the spec has no restore, the ID stays reserved", r.status, r.code)
	}
}
