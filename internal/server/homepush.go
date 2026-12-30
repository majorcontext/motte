package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// homePushObjects bounds the objects in the sets of a push that has no place of homePeer.bigPush. A push holds
	// fetchPerObject for each, and a pack of a copy, its objects and its text for the call, which is under 96 MiB.
	homePushObjects = 1 << 18
	// homeHaves bounds the commits that a push takes as held by the home, and homeArrived the ones that it remembers.
	homeHaves   = 256
	homeArrived = 64
)

// writeRefOrHome is writeRefAs for the ref routes. A write of a node on a repository with a home elsewhere goes on to
// the home. The check for it is the refusal of the write here, so any other repository takes no step more.
func (s *Server) writeRefOrHome(r *http.Request, c call, w refWrite) (api.Ref, error) {
	ref, err := s.writeRefAs(r.Context(), c, w)
	var elsewhere *meta.HomeElsewhere
	if c.claims.Scope != grant.ScopeNode || !errors.As(err, &elsewhere) {
		return refView(ref), err
	}
	hr, err := s.homeOf(r.Context(), c.repo, err)
	if hr == nil {
		return api.Ref{}, err
	}
	hr.wait = hr.h.patience()
	defer hr.wait.Stop()
	return s.pushHome(r, c, hr, w)
}

// pushHome sends the commit of w to the home and then moves the ref there. The ref moves last, so a push that ends at
// any point before leaves only commits that no ref names.
func (s *Server) pushHome(r *http.Request, c call, hr *homeRead, w refWrite) (api.Ref, error) {
	ctx, repo := r.Context(), c.claims.Repo
	live := func() error {
		_, err := s.fenced(c).Live(ctx, c.claims.WS, c.claims.Epoch, repo)
		return authError(err)
	}
	if err := live(); err != nil {
		return api.Ref{}, err
	}
	if !w.Remove {
		if err := s.drainBefore(ctx, repo, w.SHA); err != nil {
			return api.Ref{}, err
		}
		switch err := s.requireCommit(ctx, c, w.SHA); {
		case errors.Is(err, errNotFastForward):
			return api.Ref{}, &meta.HomeElsewhere{Home: hr.h.name}
		case err != nil:
			return api.Ref{}, err
		}
	}
	cur, err := s.homeRef(r, hr, w.Name)
	absent := errors.Is(err, store.ErrNotFound)
	switch {
	case err != nil && !absent:
		return api.Ref{}, err
	case cur.Closed:
		return api.Ref{}, &homeError{code: api.CodeHomeUnavailable, home: hr.h.name, reason: homeClosed}
	case cur.Protected:
		return api.Ref{}, errProtected
	case cur.Fixed:
		return api.Ref{}, meta.ErrRefFixed
	case absent && w.Expect != 0:
		return api.Ref{}, &meta.RefConflict{}
	case !absent && cur.Generation != w.Expect:
		return api.Ref{}, &meta.RefConflict{Current: &meta.Ref{Name: cur.Name, Commit: cur.Commit, Generation: cur.Generation}}
	}
	accepted, guarded, err := s.guardPush(r, hr, w, absent)
	if err != nil {
		return api.Ref{}, err
	}
	id, err := s.index.HomeActorID(ctx, hr.h.name, c.claims.WS)
	if err != nil {
		return api.Ref{}, err
	}
	actor := &grant.OnBehalf{Principal: id}
	if !w.Remove {
		if err := s.waitPush(ctx, hr, w, actor); err != nil {
			return api.Ref{}, err
		}
	}
	if err := live(); err != nil {
		return api.Ref{}, err
	}
	ref, err := hr.h.swap(ctx, repo, w, actor)
	switch {
	case err == nil && w.Remove:
		s.sawRefs(hr, false, nil, w.Name)
	case err == nil:
		s.sawRefs(hr, false, []api.Ref{{Name: ref.Name, Commit: ref.Commit, Generation: ref.Generation}})
	}
	if err != nil || !guarded {
		return refView(ref), err
	}
	out := refView(ref)
	if accepted == "" {
		n, err := s.index.AddHomeRefs(ctx, repo, hr.id, map[string]string{w.Name: w.SHA})
		out.RecordPending = err != nil || n != 1
	} else {
		err = s.index.MoveHomeRef(ctx, meta.HomeRefMove{Repo: repo, HomeID: hr.id, Name: w.Name, Old: accepted, Commit: w.SHA, Under: &hr.guards})
		out.RecordPending = err != nil
	}
	return out, nil
}

func (s *Server) guardPush(r *http.Request, hr *homeRead, w refWrite, absent bool) (accepted string, guarded bool, err error) {
	fixed := refname.MatchAny(hr.guards.Fixed, w.Name)
	switch {
	case !fixed && !refname.MatchAny(hr.guards.Forward, w.Name):
		return "", false, nil
	case fixed && !absent:
		return "", true, meta.ErrRefFixed
	case w.Remove:
		return "", true, errProtected
	}
	if accepted, err = s.index.HomeRef(r.Context(), hr.repo.String(), w.Name); err != nil || accepted == "" || accepted == w.SHA {
		return accepted, true, err
	}
	if fixed {
		return accepted, true, meta.ErrRefFixed
	}
	reason, err := s.descendsFrom(r, hr, api.Ref{Name: w.Name, Commit: w.SHA}, accepted)
	if err == nil && reason != "" {
		err = errHomeNotForward
	}
	return accepted, true, err
}

// swap moves or removes the ref at the home for actor. An answer can be lost after the home made the write, so the
// answer is then what the home has.
func (h *homePeer) swap(ctx context.Context, repo string, w refWrite, actor *grant.OnBehalf) (meta.Ref, error) {
	ref, err := h.write(ctx, repo, w, actor)
	var lost *homeError
	switch {
	case errors.Is(err, store.ErrNotFound):
		h.forget(repo)
		return meta.Ref{}, &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeFailed, commit: w.SHA}
	case errors.As(err, &lost) && lost.reason != homeRefused:
		now := h.call(ctx, repo, "ref", nil, func(ctx context.Context, cl *client.Client) (err error) {
			ref, err = cl.Ref(ctx, w.Name)
			return err
		})
		if w.Remove && errors.Is(now, store.ErrNotFound) || !w.Remove && now == nil && ref.Commit == w.SHA && ref.Generation > w.Expect {
			err = nil
		}
	}
	if err != nil {
		return meta.Ref{}, err
	}
	return meta.Ref{Name: w.Name, Commit: ref.Commit, Generation: ref.Generation}, nil
}

// write sends the write of w once. An error can come after the home made the write.
func (h *homePeer) write(ctx context.Context, repo string, w refWrite, actor *grant.OnBehalf) (ref api.Ref, err error) {
	op := "swap"
	if w.Remove {
		op = "delete"
	}
	err = h.call(ctx, repo, op, actor, func(ctx context.Context, cl *client.Client) (err error) {
		if w.Remove {
			return cl.DeleteRef(ctx, w.Name, w.Expect)
		}
		ref, err = cl.SwapRef(ctx, w.Name, w.Expect, w.SHA)
		return err
	})
	return ref, err
}

func homeConflict(err error) error {
	cur, ok := client.CurrentRef(err)
	if !ok {
		return &meta.RefConflict{}
	}
	return &meta.RefConflict{Current: &meta.Ref{Name: cur.Name, Commit: cur.Commit, Generation: cur.Generation}}
}

// waitPush joins the push of the commit, or starts it, and waits for it until hr.wait fires. The push goes on when the
// request ends.
func (s *Server) waitPush(ctx context.Context, hr *homeRead, w refWrite, actor *grant.OnBehalf) error {
	want, err := gitpack.ParseSHA(w.SHA)
	if err != nil {
		return err
	}
	if hr.h.sentBefore(hr.key(), want) {
		return nil
	}
	return hr.h.join(ctx, &hr.h.pushes, "push", hr.key(), hr.wait, want, func() error { return nil }, func() error {
		return s.runPush(&commitPush{h: hr.h, repo: hr.repo.String(), key: hr.key(), name: w.Name}, hr.repo, want, actor)
	})
}

// homeArrival is a commit that a push sent to a home with all that it reaches. A home that came back from a backup can
// lack it. The swap of a ref finds that out for the commit itself. A later push may start from it only when it is
// checked: the home then refuses a pack whose parents it lacks.
type homeArrival struct {
	sha     gitpack.SHA
	checked bool
}

func (h *homePeer) sentBefore(key string, want gitpack.SHA) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.ContainsFunc(h.arrived[key], func(a homeArrival) bool { return a.sha == want })
}

// starts are the commits that a push can start from, oldest first.
func (h *homePeer) starts(key string) (starts []gitpack.SHA) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, a := range h.arrived[key] {
		if a.checked {
			starts = append(starts, a.sha)
		}
	}
	return starts
}

func (h *homePeer) forget(repo string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	maps.DeleteFunc(h.arrived, func(key string, _ []homeArrival) bool { return strings.HasPrefix(key, repo+" ") })
}

func (s *Server) runPush(p *commitPush, repo store.Repo, want gitpack.SHA, actor *grant.OnBehalf) error {
	h := p.h
	busy := &homeError{code: api.CodeHomePushing, home: h.name, commit: want.String()}
	if !h.enter(&h.pushes) {
		return busy
	}
	defer func() { <-h.pushes.slots }()
	p.ctx, p.client = h.ctx, h.client(repo.String(), h.limits.HomeIdle, actor)
	defer p.release()
	err := p.run(s, repo, want)
	if errors.Is(err, errHomeLacksStart) {
		h.forget(p.repo)
		p.fromRefs = true
		if !p.proven {
			err = p.run(s, repo, want)
		}
	}
	if errors.Is(err, errHomeLacksStart) {
		err = &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeFailed, commit: want.String()}
	}
	if h.ctx.Err() != nil {
		return busy
	}
	var fail *homeError
	if errors.As(err, &fail) {
		return err
	}
	return s.copyFailed(h.ctx, repo, want, err)
}

// errHomeLacksStart is a push that started from a commit which the home lacks, or can lack.
var errHomeLacksStart = errors.New("server: the home does not show that it has the commits that the push started from")

// commitPush sends one commit and what it reaches to the home, less what a ref of the home reaches. Only gitproto.Copy
// names an object that leaves this server.
type commitPush struct {
	h    *homePeer
	repo string
	// key names the commits in homePeer.arrived that this push can start from, and name is the ref that moves after it.
	key, name string
	// proven says that the home answered for each commit of have, so the push starts from these alone.
	proven bool
	// fromRefs says that the push starts from no commit that this process remembers, and remembered that it does.
	fromRefs, remembered bool
	// unchecked says that the home took a pack and did not check its parents.
	unchecked bool
	have      []gitpack.SHA
	ctx       context.Context
	client    *client.Client
	rd        *store.Reader
	tip       gitpack.SHA
	big       bool
	done      bool
}

func (p *commitPush) run(s *Server, repo store.Repo, want gitpack.SHA) error {
	if !p.proven {
		if err := p.haveRefs(); err != nil {
			return p.failed(err)
		}
	}
	var err error
	if p.rd, err = s.objects.Reader(p.ctx, repo); err != nil {
		return err
	}
	have, err := p.held(p.have)
	if err != nil {
		return err
	}
	for !p.done {
		p.tip = gitpack.SHA{}
		src := &gitproto.Copy{Objects: pushReader{reader{p.rd, func(int64) error { return nil }, func(int, int) (int64, error) { return fetchAhead, nil }}}, Track: p.track, Want: want, Have: have, Most: p.h.limits.HomeHistory, BlobsOnly: true}
		if err := src.Serve(p.ctx, p); err != nil {
			return err
		}
		have = append(have, p.tip)
	}
	return nil
}

// haveRefs takes the commits that the home surely has: the ref that moves first.
func (p *commitPush) haveRefs() error {
	p.have = nil
	if !p.fromRefs {
		p.have = p.h.starts(p.key)
	}
	p.remembered = len(p.have) > 0
	return p.h.call(p.ctx, p.repo, "refs", nil, func(ctx context.Context, cl *client.Client) error {
		refs, err := cl.Refs(ctx)
		for _, ref := range refs {
			sha, err := gitpack.ParseSHA(ref.Commit)
			switch {
			case err != nil:
			case ref.Name == p.name:
				p.have = slices.Insert(p.have, 0, sha)
			default:
				p.have = append(p.have, sha)
			}
		}
		return err
	})
}

// held are the first ones of names that this server holds.
func (p *commitPush) held(names []gitpack.SHA) ([]gitpack.SHA, error) {
	held, err := p.rd.Has(p.ctx, names)
	if err != nil {
		return nil, err
	}
	var have []gitpack.SHA
	for i, ok := range held {
		if ok && len(have) < homeHaves {
			have = append(have, names[i])
		}
	}
	return have, nil
}

// failed names an error of a call. The home has the repository when it answers for its refs, so a miss is a fault of it.
func (p *commitPush) failed(err error) error {
	var fail *homeError
	if errors.As(err, &fail) {
		return err
	}
	if err = p.h.failed(p.ctx, err); errors.As(err, &fail) || p.ctx.Err() != nil {
		return err
	}
	return &homeError{code: api.CodeHomeUnavailable, home: p.h.name, reason: homeFailed}
}

// track takes the place of the big push when the sets pass homePushObjects.
func (p *commitPush) track(objects int) error {
	if p.big || objects <= homePushObjects {
		return nil
	}
	select {
	case p.h.bigPush <- struct{}{}:
		p.big = true
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

func (p *commitPush) release() {
	if p.big {
		<-p.h.bigPush
	}
}

func (p *commitPush) Chain([]gitpack.SHA) error { return nil }

func (p *commitPush) Pack(pack []byte) error {
	idx, _, err := gitpack.IndexPack(p.ctx, pack)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(pack)
	whole, err := p.client.ImportWhole(p.ctx, hex.EncodeToString(sum[:]), idx, pack)
	if errors.Is(err, client.ErrHistoryIncomplete) {
		return errHomeLacksStart
	}
	if err != nil {
		return p.failed(err)
	}
	p.h.sent.Add(float64(len(pack)))
	p.unchecked = p.unchecked || !whole
	if !whole && p.remembered {
		// A replica of an older release answered. It took the pack also when the home lost a commit that the pack starts from.
		return errHomeLacksStart
	}
	return nil
}

func (p *commitPush) Large(blobs []gitpack.SHA) error {
	for _, sha := range blobs {
		if err := p.large(sha); err != nil {
			return err
		}
	}
	return nil
}

func (p *commitPush) large(sha gitpack.SHA) error {
	ctx, cancel := context.WithCancel(p.ctx)
	defer cancel()
	idle := time.AfterFunc(p.h.limits.HomeIdle, cancel)
	defer idle.Stop()
	size, body, err := p.rd.OpenBlob(ctx, sha, func(int64) error { return nil })
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	in := &homeBody{r: body, progress: func() { idle.Reset(p.h.limits.HomeIdle) }}
	if err := p.client.PutBlob(ctx, sha.String(), size, in); err != nil {
		if in.err != nil && ctx.Err() == nil {
			return in.err
		}
		return p.failed(err)
	}
	p.h.sent.Add(float64(size))
	return nil
}

func (p *commitPush) Window(tip gitpack.SHA, _ int, complete bool) error {
	p.tip, p.done = tip, complete
	p.h.mu.Lock()
	defer p.h.mu.Unlock()
	now := append(p.h.arrived[p.key], homeArrival{sha: tip, checked: !p.unchecked})
	p.h.arrived[p.key] = now[max(0, len(now)-homeArrived):]
	return nil
}

// pushReader plans the read of at most gitproto.CopyPackObjects at once, because a push has no reservation that grows
// with its list.
type pushReader struct{ reader }

func (o pushReader) Copy(ctx context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, *gitpack.Raw) error) error {
	for part := range slices.Chunk(shas, gitproto.CopyPackObjects) {
		if err := o.reader.Copy(ctx, part, fn); err != nil {
			return err
		}
	}
	return nil
}
