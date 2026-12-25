package server_test

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

// TestAMoveHoldsTheRefWritesAndKeepsTheLandResults repeats a land whose answer was lost across the switch. A repeat
// that got the refusal of the home would make the caller land the same change again there.
func TestAMoveHoldsTheRefWritesAndKeepsTheLandResults(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	path := fmt.Sprintf("repo_%026d", 7)
	repo := repos.Text(path)
	e := newEnvFrom(t, testserver.Start(t, testserver.WithMeta(db), testserver.WithHomes("east")))
	e.want(e.call("PUT", "/v1/repos/"+path, e.operator(), map[string]any{"name": "n", "owner": "o1"}), 201, "")
	l := &landEnv{env: e, repo: repo, merge: e.Client(e.MergeGrant(t, repo), client.WithBudget(0)), reader: e.Client(e.ReadGrant(t, repo), client.WithBudget(0))}
	l.root = l.tip("main").Commit
	e.want(e.claim("ws1", 1, repo), 200, "")
	node := e.NodeGrant(t, "ws1", 1, repo)
	var o objSet
	head := o.commit(map[string]string{"f": "1"}, "", "c", l.root)
	o.upload(t, e, repo)
	req := api.LandRequest{ID: "land_00000001", Ref: "main", Base: l.root, Head: head}
	first, err := l.merge.Land(ctx, repo, req)
	if err != nil {
		t.Fatal(err)
	}
	next := api.LandRequest{ID: "land_00000002", Ref: "main", Base: l.root, Head: head}

	_, err = db.StartMove(ctx, repo, "east", "", "")
	if err := errors.Join(err, db.HoldMove(ctx, repo, "run", time.Hour)); err != nil {
		t.Fatal(err)
	}
	send := func(method, path string, auth func(*http.Request), body string) (*http.Response, string) {
		r, _ := http.NewRequestWithContext(ctx, method, e.url+path, strings.NewReader(body))
		auth(r)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		text, _ := io.ReadAll(resp.Body)
		return resp, string(text)
	}
	resp, text := send("PUT", "/v1/vcs/refs/topic", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+node) }, `{"expect":0,"commit":"`+head+`"}`)
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" || !strings.Contains(text, string(api.CodeBusy)) {
		t.Errorf("a push in a hold = %d %v %s, want 503 vcs_busy with Retry-After", resp.StatusCode, resp.Header, text)
	}
	line := strings.Repeat("0", 40) + " " + head + " refs/heads/topic\x00report-status"
	pack := "PACK\x00\x00\x00\x02\x00\x00\x00\x00"
	sum := sha1.Sum([]byte(pack))
	push := fmt.Sprintf("%04x%s0000%s%s", len(line)+4, line, pack, sum[:])
	resp, text = send("POST", "/git/native/"+path+".git/git-receive-pack", func(r *http.Request) { r.SetBasicAuth("x", e.WriteGrant(t, repo)) }, push)
	if resp.StatusCode != 200 || !strings.Contains(text, "ng refs/heads/topic the repository is moving") {
		t.Errorf("a git push in a hold = %d %q", resp.StatusCode, text)
	}
	if _, err := l.merge.Land(ctx, repo, next); !errors.Is(err, client.ErrBusy) {
		t.Errorf("a new land in a hold = %v, want ErrBusy", err)
	}
	if again, err := l.merge.Land(ctx, repo, req); err != nil || !reflect.DeepEqual(again, first) {
		t.Errorf("a repeat in a hold = %+v, %v, want %+v", again, err, first)
	}

	refs, err := db.Refs(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	step := meta.MoveStep{Name: "step", Now: time.Now(), Until: time.Now().Add(time.Hour)}
	if _, err := db.TakeMove(ctx, repo, step); err != nil {
		t.Fatal(err)
	}
	if err := db.SwitchHome(ctx, meta.HomeSwitch{Repo: repo, Home: "east", Token: "run", Step: step, Refs: refs}, meta.AuditEntry{ID: "e1", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	if again, err := l.merge.Land(ctx, repo, req); err != nil || !reflect.DeepEqual(again, first) {
		t.Errorf("a repeat after the switch = %+v, %v, want %+v", again, err, first)
	}
	if err := l.merge.AckLand(ctx, repo, req.ID); err != nil {
		t.Errorf("the acknowledgement after the switch = %v", err)
	}
	if _, err := l.merge.Land(ctx, repo, next); !strings.Contains(fmt.Sprint(err), "vcs_home_elsewhere") {
		t.Errorf("a new land after the switch = %v, want vcs_home_elsewhere", err)
	}
}
