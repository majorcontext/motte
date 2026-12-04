package server_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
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

func (s *delShared) otherReplicaFinished(t *testing.T) {
	r := s.rig(t, "other")
	r.text = r.repo(true)
	ctx := t.Context()
	read := r.Client(r.ReadGrant(t, r.text))
	if _, err := read.File(ctx, r.text, r.child, "a"); err != nil {
		t.Fatal(err)
	}
	loaded := server.CacheStats(s.srv)
	if loaded.OpenPacks == 0 && loaded.IndexResident == 0 {
		t.Fatal("a read left no local cache entry")
	}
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
		if !slices.Contains(s.keep, k) {
			v, err := r.Bucket.Version(ctx, k)
			if err == nil {
				err = r.Bucket.Delete(ctx, k, v)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	_, err := read.File(ctx, r.text, r.child, "a")
	refuses(t, err, client.ErrNotFound, 404)
	if got := server.CacheStats(s.srv); got.OpenPacks >= loaded.OpenPacks && got.IndexResident >= loaded.IndexResident {
		t.Errorf("cache after the tombstone hit = %+v, want fewer entries than %+v", got, loaded)
	}
}
