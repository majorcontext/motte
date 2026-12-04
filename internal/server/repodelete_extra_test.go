package server_test

import (
	"bytes"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/pktline"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/meta"
)

func (s *delShared) overtakenClaim(t *testing.T) {
	r := s.rig(t, "claim")
	r.text = r.repo(true)
	ctx := t.Context()
	g := holdOn(t, &s.sw.claimGate)
	claimed := make(chan error, 1)
	go func() {
		_, err := r.op.Claim(ctx, "ws-overtaken", api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: r.text})
		claimed <- err
	}()
	<-g.entered
	r.deleteRoute(false)
	close(g.release)
	refuses(t, <-claimed, client.ErrRepoForbidden, 403)
	r.pass(sweepEvery)
	r.assertGone()
	r.finish()
}

func (s *delShared) stuckList(t *testing.T) {
	x, y := s.rig(t, "lx"), s.rig(t, "ly")
	before := x.keys()
	x.text = x.repo(true)
	xKeys := slices.DeleteFunc(x.keys(), func(k string) bool { return slices.Contains(before, k) })
	y.text = y.repo(true)
	const root = "repos/native/"
	xKeys = slices.DeleteFunc(xKeys, func(k string) bool { return !strings.HasPrefix(k, "repos/") })
	prefix := xKeys[0][:len(root)+strings.Index(xKeys[0][len(root):], "/")+1]
	s.sw.failList.Store(&prefix)
	defer s.sw.failList.Store(nil)
	x.deleteRoute(false)
	y.deleteRoute(false)
	x.pass(sweepEvery)
	for _, k := range x.keys() {
		if strings.HasPrefix(k, prefix) {
			continue
		}
		if strings.Contains(k, y.path) || strings.Contains(k, "ws-ly") {
			t.Errorf("key %s of the second repository is left while the first list is stuck", k)
		}
	}
	if got := len(x.keys()); got <= len(s.keep) {
		t.Fatalf("keys = %d with a stuck list, want the keys of the first repository left", got)
	}
	s.sw.failList.Store(nil)
	x.pass(sweepEvery)
	if got := x.keys(); !slices.Equal(got, s.keep) {
		t.Errorf("keys after the list recovered = %v, want %v", got, s.keep)
	}
	x.finish()
	y.deleteRoute(true)
}

// finishElsewhere is the delete and cleanup of the repository on another replica, which leaves this replica's caches.
func (r *delRig) finishElsewhere() {
	t, ctx := r.t, r.t.Context()
	if _, err := r.Meta.DeleteRepo(ctx, r.path, r.text, r.clk.Now()); err != nil {
		t.Fatal(err)
	}
	for res := (meta.PurgeResult{Changed: 1}); res.Changed > 0 || res.Tokens != ""; {
		var err error
		if res, err = r.Meta.PurgeRepo(ctx, r.text, 100, res.Tokens); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Meta.FinishRepoDelete(ctx, r.text, r.clk.Now()); err != nil {
		t.Fatal(err)
	}
	for _, k := range r.keys() {
		if !slices.Contains(r.keep, k) {
			v, err := r.Bucket.Version(ctx, k)
			if err == nil {
				err = r.Bucket.Delete(ctx, k, v)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func (r *delRig) gitFetch() int {
	var body bytes.Buffer
	pw := pktline.NewWriter(&body)
	pw.Linef("command=fetch\n")
	pw.Delim()
	pw.Linef("want %s\n", r.main)
	pw.Linef("done\n")
	pw.Flush()
	req, _ := http.NewRequestWithContext(r.t.Context(), http.MethodPost, r.url+"/git/native/"+r.path+".git/git-upload-pack", &body)
	req.Header.Set("Git-Protocol", "version=2")
	req.Header.Set("Authorization", "Bearer "+r.ReadGrant(r.t, r.text))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// evictsAfterElsewhere loads the caches with load, finishes the delete elsewhere, and requires that meet leaves the
// caches with fewer entries.
func (s *delShared) evictsAfterElsewhere(t *testing.T, id string, load func(r *delRig), meet func(r *delRig)) {
	r := s.rig(t, id)
	r.text = r.repo(true)
	load(r)
	loaded, ops := server.CacheStats(s.srv), server.OpCacheUsed(s.srv)
	if loaded.OpenPacks == 0 && loaded.IndexResident == 0 && ops == 0 {
		t.Fatal("the load left no local cache entry")
	}
	r.finishElsewhere()
	meet(r)
	got := server.CacheStats(s.srv)
	if got.OpenPacks >= loaded.OpenPacks && got.IndexResident >= loaded.IndexResident && server.OpCacheUsed(s.srv) >= ops {
		t.Errorf("caches after the tombstone hit = %+v and %d op bytes, want fewer entries than %+v and %d", got, server.OpCacheUsed(s.srv), loaded, ops)
	}
}

func (s *delShared) otherReplicaFinished(t *testing.T) {
	var read *client.Client
	s.evictsAfterElsewhere(t, "other", func(r *delRig) {
		read = r.Client(r.ReadGrant(t, r.text))
		if _, err := read.File(t.Context(), r.text, r.child, "a"); err != nil {
			t.Fatal(err)
		}
	}, func(r *delRig) {
		_, err := read.File(t.Context(), r.text, r.child, "a")
		refuses(t, err, client.ErrNotFound, 404)
	})
}

func (s *delShared) gitFinishedElsewhere(t *testing.T) {
	s.evictsAfterElsewhere(t, "git", func(r *delRig) {
		if code := r.gitFetch(); code != http.StatusOK {
			t.Fatalf("fetch = %d", code)
		}
	}, func(r *delRig) {
		if code := r.gitFetch(); code != http.StatusNotFound {
			t.Errorf("fetch of a deleted repo = %d, want 404", code)
		}
	})
}

func (s *delShared) nodeFinishedElsewhere(t *testing.T) {
	var node *client.Client
	s.evictsAfterElsewhere(t, "nodeops", func(r *delRig) {
		node = r.Client(r.NodeGrant(t, r.ws, 1, r.text))
		if _, err := node.Op(t.Context(), "operations", delOp); err != nil {
			t.Fatal(err)
		}
	}, func(r *delRig) {
		before := server.OpCacheUsed(s.srv)
		_, err := node.OpHeads(t.Context())
		refuses(t, err, client.ErrUnauthorized, 401)
		if before == 0 || server.OpCacheUsed(s.srv) >= before {
			t.Errorf("op cache = %d after the tombstone hit, want less than %d", server.OpCacheUsed(s.srv), before)
		}
	})
}

func (s *delShared) foreignWorkspaceGrant(t *testing.T) {
	a := s.rig(t, "grant")
	a.text = a.repo(true)
	a.deleteRoute(false)
	ctx := t.Context()
	node := a.Client(a.NodeGrant(t, a.ws, 1, s.otherText))
	_, err := node.OpHeads(ctx)
	refuses(t, err, client.ErrUnauthorized, 401)
	events, _, err := a.op.Events(ctx, "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(events, func(e api.Event) bool { return e.Repo == s.otherText }) {
		t.Error("the events of the live repository are gone after a grant that names a deleted workspace")
	}
	a.pass(sweepEvery)
	a.finish()
}
