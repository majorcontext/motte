package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/gitpack"
)

const (
	visiblePoll    = 2 * time.Millisecond
	visibleTimeout = 30 * time.Second
)

// writer is one client of the scenario writers: it pushes small unique commits, one after the other, to a branch of its
// own, and measures when each commit becomes readable.
type writer struct {
	e    *env
	w    *worker
	run  context.Context
	rec  func(op string, d time.Duration, err error, conflict bool)
	node *client.Client
	ref  string
	head string
	gen  int64
}

func (e *env) writerLoop(run, ctx context.Context, w *worker, rec func(string, time.Duration, error, bool)) {
	wr := &writer{e: e, w: w, run: run, rec: rec, head: e.m.Tip, ref: fmt.Sprintf("lt/w/%d-%d", w.id, time.Now().UnixNano()%1e9)}
	if e.f.via == "node" && !wr.claim(ctx) {
		return
	}
	for n := 0; run.Err() == nil; n++ {
		wr.step(ctx, n)
		if e.f.think > 0 {
			pause(run, time.Duration(float64(e.f.think)*(0.5+w.rng.Float64())))
		}
	}
}

func (wr *writer) claim(ctx context.Context) bool {
	ws := fmt.Sprintf("ws-lt-w-%d-%d", wr.w.id, time.Now().UnixNano())
	op := wr.e.sg.client(wr.e.f.url, grant.ScopeOperator)
	err := wr.timed(ctx, "claim", func(c context.Context) error {
		_, err := op.Claim(c, ws, api.ClaimRequest{Epoch: 1, Owner: "loadtest", Repo: wr.e.m.Repo})
		return err
	})
	wr.node = wr.e.sg.nodeClient(wr.e.f.url, ws, 1)
	return err == nil
}

func (wr *writer) timed(ctx context.Context, op string, fn func(context.Context) error) error {
	if err := wr.run.Err(); err != nil {
		return err
	}
	c, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	t0 := time.Now()
	err := fn(c)
	if wr.run.Err() == nil || err == nil {
		wr.rec(op, time.Since(t0), err, false)
	}
	return err
}

// commit builds the objects of one unique commit of a few KiB: a blob, a tree of one entry and the commit, on the last
// head of the branch.
func (wr *writer) commit(n int) (objs []gitpack.Object, head string) {
	name := fmt.Sprintf("w%d.txt", wr.w.id)
	body := fmt.Sprintf("writer %d push %d at %d\n%s\n", wr.w.id, n, time.Now().UnixNano(), strings.Repeat("z", 1024+wr.w.rng.IntN(2048)))
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte(body)}
	sha := gitpack.Hash(blob.Type, blob.Data)
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 "+name+"\x00"), sha[:]...)}
	who := fmt.Sprintf("writer <writer@motte.invalid> %d +0000", time.Now().Unix())
	msg := fmt.Sprintf("tree %s\nparent %s\nauthor %s\ncommitter %s\n\npush %d of writer %d\n", gitpack.Hash(tree.Type, tree.Data), wr.head, who, who, n, wr.w.id)
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(msg)}
	return []gitpack.Object{blob, tree, commit}, gitpack.Hash(commit.Type, commit.Data).String()
}

func (wr *writer) push(ctx context.Context, objs []gitpack.Object, head string) error {
	if wr.e.f.via == "node" {
		batch := make([]client.Object, len(objs))
		for i, o := range objs {
			batch[i] = client.Object{Type: o.Type.String(), Data: o.Data}
		}
		if _, err := wr.node.PutObjects(ctx, batch); err != nil {
			return err
		}
		r, err := wr.node.SwapRef(ctx, wr.ref, wr.gen, head)
		if err == nil {
			wr.gen = r.Generation
		}
		return err
	}
	old := wr.head
	if wr.gen == 0 {
		old = zeroSHA
	}
	pack, _, _ := gitpack.Build(objs)
	err := wr.e.http.push(ctx, "refs/heads/"+wr.ref, old, head, pack)
	if err == nil {
		wr.gen = 1
	}
	return err
}

// step pushes one commit, then waits until an independent reader gets it by name, and fetches it as a git client does.
func (wr *writer) step(ctx context.Context, n int) {
	objs, head := wr.commit(n)
	if wr.timed(ctx, "push", func(c context.Context) error { return wr.push(c, objs, head) }) != nil {
		wr.reconcile(ctx)
		return
	}
	prev := wr.head
	wr.head = head
	ack := time.Now()
	err := wr.timed(ctx, "visible", func(c context.Context) error { return wr.visible(c, head, ack) })
	if err != nil {
		return
	}
	_ = wr.timed(ctx, "fetch", func(c context.Context) error {
		_, err := wr.e.http.fetchN(c, head, prev, false)
		return err
	})
}

// visible polls until the reader gets the commit. The time of the call is the time from the answer of the push.
func (wr *writer) visible(ctx context.Context, head string, _ time.Time) error {
	deadline := time.Now().Add(visibleTimeout)
	for {
		if _, err := wr.e.read.Commit(ctx, head); err == nil {
			return nil
		} else if time.Now().After(deadline) || ctx.Err() != nil {
			return err
		}
		pause(ctx, visiblePoll)
	}
}

// pause waits for d, or less when ctx ends.
func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// reconcile reads the branch of the writer back after a push that failed, because the failure may hide a push that the
// service took: the branch then holds a commit and generation that the writer does not know.
func (wr *writer) reconcile(ctx context.Context) {
	c, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	switch r, err := wr.e.read.Ref(c, wr.ref); {
	case err == nil:
		wr.head, wr.gen = r.Commit, r.Generation
	case errors.Is(err, client.ErrNotFound):
		wr.head, wr.gen = wr.e.m.Tip, 0
	}
}

// lander lands a commit on the main ref after another, as a land train does while the writers push.
func (e *env) lander(run, ctx context.Context, w *worker, rec func(string, time.Duration, error, bool)) {
	for ; run.Err() == nil; w.iter++ {
		c, cancel := context.WithTimeout(ctx, stepTimeout)
		t0 := time.Now()
		r, err := e.merge.Ref(c, e.f.mainRef)
		if err == nil {
			err = e.land(c, w, e.f.mainRef, r.Commit, false)
		}
		cancel()
		conflict := err != nil && (isLandConflict(err))
		if run.Err() == nil || err == nil {
			rec("land", time.Since(t0), err, conflict)
		}
	}
}

func isLandConflict(err error) bool {
	return errors.Is(err, client.ErrLandConflict) || errors.Is(err, client.ErrLandStale)
}
