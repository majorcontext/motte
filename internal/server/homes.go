package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/quartz"
	"github.com/prometheus/client_golang/prometheus"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// homeRefCalls and homeCopies bound the calls to one home at once. A copy holds one pack of at most
	// gitproto.CopyFrameBytes, its objects and the pack that the store makes of them, which is under 64 MiB, so the
	// copies from one home hold under 128 MiB beside the memory budget of requests.
	homeRefCalls  = 16
	homeCopies    = 2
	homePushes    = 2
	homeCopyQueue = 8
	homeQueueWait = 30 * time.Second
	homeRetry     = 3 * time.Second
	// homeBadFirst and homeBadMost are the pause after a copy that failed its check. It doubles with each such copy of
	// the repository in a row.
	homeBadFirst = 30 * time.Second
	homeBadMost  = time.Hour
	homeGrant    = time.Minute
	homeResumes  = 4
)

// The reasons of a homeError.
const (
	homeTimeout     = "timeout"
	homeUnreachable = "unreachable"
	homeRefused     = "refused"
	homeFailed      = "failed"
	homeBadContent  = "bad_content"
	// homeClosed is a home that took no write because it is the home no more.
	homeClosed = "closed"
	// homeOpening is a home whose closed copy did not open yet.
	homeOpening = "opening"
)

// homeError is a request that needs the home of a repository and has no answer from it yet, or none at all.
type homeError struct {
	code           api.Code
	home           string
	reason         string
	commit, object string
}

func (e *homeError) Error() string {
	switch e.code {
	case api.CodeHomeCopying:
		return "the commit is on its way from the server \"" + e.home + "\": ask again"
	case api.CodeHomePushing:
		return "the commit is on its way to the server \"" + e.home + "\", and the ref has not moved: ask again"
	}
	if e.reason == homeClosed {
		return "the server \"" + e.home + "\" is the home of the repository no more, and this server is not yet. A person must finish the move of the repository"
	}
	if e.reason == homeOpening {
		return "the server \"" + e.home + "\", the home of the repository, did not open its copy yet, so nobody can write the repository. A person must finish the move of the repository"
	}
	return "the server \"" + e.home + "\", the home of the repository, gave no answer that this server can use: " + e.reason
}

func (e *homeError) details() map[string]any {
	d := map[string]any{"home": e.home, "retry_after_ms": homeRetry.Milliseconds()}
	for k, v := range map[string]string{"reason": e.reason, "commit": e.commit, "object": e.object} {
		if v != "" {
			d[k] = v
		}
	}
	return d
}

// homePeers are the calls of this server to the homes of its repositories.
type homePeers struct {
	byName map[string]*homePeer
	// own has the proofs of the closed copies of this server, which call no home. holes are what they found, under own.mu.
	own    *homePeer
	holes  map[string]*copyHole
	cancel context.CancelFunc
	work   sync.WaitGroup
}

type homePeer struct {
	Home
	name   string
	limits Limits
	http   *http.Client
	now    func() time.Time
	clock  clock.Clock
	ctx    context.Context
	work   *sync.WaitGroup
	refs   chan struct{}
	copies homeQueue
	pushes homeQueue
	proofs homeQueue
	// bigPush is the place of the one push at a time whose sets hold more than homePushObjects.
	bigPush chan struct{}

	mu  sync.Mutex
	bad map[string]badHome
	// last is the commit that the last copy of a repository brought, which saves the next copy one round trip.
	last map[string]gitpack.SHA
	// arrived are commits that pushes of this process sent there, under homeRead.key.
	arrived map[string][]homeArrival
	// tips are the answers that wait for their record, tipsHeld is their size, and recording is true while a recorder runs.
	tips      map[store.Repo]*homeSeen
	tipsHeld  int
	recording bool

	calls *prometheus.CounterVec
	bytes prometheus.Counter
	sent  prometheus.Counter
	wrong prometheus.Counter
}

// homeQueue is the work of one kind for a home: at most cap(slots) at once, homeCopyQueue that wait, and one for each
// repository and commit.
type homeQueue struct {
	code    api.Code
	slots   chan struct{}
	queued  atomic.Int64
	flights map[string]*homeFlight
}

type badHome struct {
	times  int
	until  time.Time
	object string
}

// homeFlight is one copy or one push of a commit, which every request for the commit waits for.
type homeFlight struct {
	done chan struct{}
	err  error
}

func newHomePeers(cfg Config, limits Limits, registry *prometheus.Registry, now func() time.Time, clk clock.Clock) *homePeers {
	calls := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_home_calls_total", Help: "Calls to the homes of repositories, by home, call and result."}, []string{"home", "call", "result"})
	copied := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_home_copied_bytes_total", Help: "Bytes of the packs that copies from a home stored."}, []string{"home"})
	wrong := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_home_bad_content_total", Help: "Copies from a home that failed the check of their objects."}, []string{"home"})
	pushed := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_home_pushed_bytes_total", Help: "Bytes of the packs and the large blobs that pushes sent to a home."}, []string{"home"})
	registry.MustRegister(calls, copied, pushed, wrong)
	ctx, cancel := context.WithCancel(context.Background())
	p := &homePeers{byName: map[string]*homePeer{}, cancel: cancel}
	proofs := make(chan struct{}, 1)
	p.holes = map[string]*copyHole{}
	p.own = &homePeer{limits: limits, now: now, clock: clk, ctx: ctx, work: &p.work, calls: calls, proofs: homeQueue{code: api.CodeHomeCopying, slots: proofs, flights: map[string]*homeFlight{}}}
	for name, h := range cfg.Homes {
		p.byName[name] = &homePeer{
			Home: h, name: name, limits: limits, now: now, clock: clk, ctx: ctx, work: &p.work,
			http: &http.Client{Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: limits.HomeCall}).DialContext, TLSHandshakeTimeout: limits.HomeCall,
				MaxConnsPerHost: homeRefCalls + homeCopies + homePushes, MaxIdleConnsPerHost: homeRefCalls + homeCopies + homePushes, IdleConnTimeout: 90 * time.Second, ForceAttemptHTTP2: true,
			}},
			refs: make(chan struct{}, homeRefCalls), bigPush: make(chan struct{}, 1), bad: map[string]badHome{}, last: map[string]gitpack.SHA{}, arrived: map[string][]homeArrival{}, tips: map[store.Repo]*homeSeen{},
			copies: homeQueue{code: api.CodeHomeCopying, slots: make(chan struct{}, homeCopies), flights: map[string]*homeFlight{}},
			pushes: homeQueue{code: api.CodeHomePushing, slots: make(chan struct{}, homePushes), flights: map[string]*homeFlight{}},
			proofs: homeQueue{code: api.CodeHomeCopying, slots: proofs, flights: map[string]*homeFlight{}},
			calls:  calls, bytes: copied.WithLabelValues(name), sent: pushed.WithLabelValues(name), wrong: wrong.WithLabelValues(name),
		}
	}
	return p
}

// close ends the copies and the pushes that run and waits for them.
func (p *homePeers) close() {
	p.cancel()
	p.work.Wait()
	for _, h := range p.byName {
		h.http.CloseIdleConnections()
	}
}

// homeOf returns the home that this server reads repo from when err, the answer of a read of refs or commits, is
// HomeElsewhere or a miss, and else err. HomeElsewhere stays for a home that this server does not know, and for a
// repository with no guards yet: nobody said which of its refs may move freely.
func (s *Server) homeOf(ctx context.Context, repo store.Repo, err error) (*homeRead, error) {
	var elsewhere *meta.HomeElsewhere
	if !errors.As(err, &elsewhere) && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errHistoryIncomplete) {
		return nil, err
	}
	row, rowErr := s.index.Repo(ctx, repo.Path)
	if rowErr != nil && !errors.Is(rowErr, meta.ErrNotFound) {
		return nil, rowErr
	}
	if rowErr != nil || row.Home == "" {
		return nil, err
	}
	if row.Opening != nil {
		return nil, &openingError{homeError: &homeError{code: api.CodeHomeUnavailable, home: row.Home, reason: homeOpening}, homeID: row.HomeID}
	}
	h := s.homes.byName[row.Home]
	if h == nil || row.Guards == nil {
		return nil, &meta.HomeElsewhere{Home: row.Home}
	}
	return &homeRead{h: h, id: row.HomeID, guards: *row.Guards, repo: repo}, nil
}

// resumeFrom lets the next copy of repo start from commit when this process has copied nothing of repo yet.
func (h *homePeer) resumeFrom(repo store.Repo, commit gitpack.SHA) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.last[repo.String()]; !ok {
		h.last[repo.String()] = commit
	}
}

// grantFrom is the key of the time at which the life of the grants of a call to a home begins, else at the call.
type grantFrom struct{}

// client calls the home for repo: it reads, or writes for actor when that is not nil.
func (h *homePeer) client(repo string, budget time.Duration, actor *grant.OnBehalf) *client.Client {
	return client.New(h.URL, func(ctx context.Context) (string, error) {
		from, fixed := ctx.Value(grantFrom{}).(time.Time)
		if !fixed {
			from = h.now()
		}
		claims := grant.Claims{Scope: grant.ScopeRead, Repo: repo, Aud: h.URL, Exp: from.Add(homeGrant).Unix()}
		if actor != nil {
			claims.Scope, claims.OnBehalf = grant.ScopeWrite, actor
		}
		return h.Signer.Mint(claims)
	}, client.WithHTTPClient(h.http), client.WithBudget(budget))
}

// failed is the error of a call that has no useful answer. What the home does not have is store.ErrNotFound.
func (h *homePeer) failed(ctx context.Context, err error) error {
	var answer *client.Error
	var timeout net.Error
	reason := homeUnreachable
	switch {
	case errors.Is(err, client.ErrNotFound):
		return store.ErrNotFound
	case errors.Is(err, client.ErrRefProtected):
		return errProtected
	case errors.Is(err, client.ErrRefFixed):
		return meta.ErrRefFixed
	case errors.Is(err, client.ErrGenerationConflict):
		return homeConflict(err)
	case errors.Is(err, client.ErrHomeMoveRefused) && errors.As(err, &answer):
		why, _ := answer.Details["reason"].(string)
		refs, more := answer.RefsBack()
		return &moveRefused{reason: api.MoveReason(why), home: h.name, back: backOfPeer(refs), more: more}
	case errors.Is(err, client.ErrHomeElsewhere):
		reason = homeClosed
	case errors.As(err, &answer) && (answer.Status == http.StatusUnauthorized || answer.Status == http.StatusForbidden):
		reason = homeRefused
	case errors.As(err, &answer):
		reason = homeFailed
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.As(err, &timeout) && timeout.Timeout():
		reason = homeTimeout
	}
	return &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: reason}
}

func (h *homePeer) count(call string, err error) {
	result := "ok"
	var fail *homeError
	switch {
	case errors.As(err, &fail) && fail.reason != "":
		result = fail.reason
	case errors.Is(err, store.ErrNotFound):
		result = "not_found"
	case err != nil:
		result = "error"
	}
	h.calls.WithLabelValues(h.name, call, result).Inc()
}

// call runs one call for refs at the home, with at most homeRefCalls at once. The wait for a place is part of its time.
// It reads, or writes for actor when that is not nil.
func (h *homePeer) call(ctx context.Context, repo, op string, actor *grant.OnBehalf, do func(context.Context, *client.Client) error) error {
	cctx, cancel := context.WithTimeout(ctx, h.limits.HomeCall)
	defer cancel()
	err := func() error {
		select {
		case h.refs <- struct{}{}:
		case <-cctx.Done():
			return cctx.Err()
		}
		defer func() { <-h.refs }()
		return do(cctx, h.client(repo, 0, actor))
	}()
	if err != nil {
		err = h.failed(ctx, err)
	}
	h.count(op, err)
	return err
}

func (s *Server) listHomeRefs(w http.ResponseWriter, r *http.Request, hr *homeRead) error {
	hr.wait = hr.h.patience()
	defer hr.wait.Stop()
	refs, err := s.homeRefs(r, hr)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.Refs{Refs: append([]api.Ref{}, refs...)})
	return nil
}

// getHomeRef answers with the tip that the home has now, and only when this server holds the commit.
func (s *Server) getHomeRef(w http.ResponseWriter, r *http.Request, c call, hr *homeRead, name string) error {
	hr.wait = hr.h.patience()
	defer hr.wait.Stop()
	ref, err := s.homeRef(r, hr, name)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, api.CodeNotFound, "not found", map[string]any{"home": hr.h.name})
		return nil
	}
	if err != nil {
		return err
	}
	tip, err := gitpack.ParseSHA(ref.Commit)
	if err != nil {
		return err
	}
	if err := s.copyMissing(r.Context(), c.repo, hr.h, hr.wait, tip); err != nil {
		return homeLacks(err, hr.h, tip)
	}
	s.writeJSON(w, http.StatusOK, api.Ref{Name: ref.Name, Commit: ref.Commit, Generation: ref.Generation, Home: hr.h.name})
	return nil
}

// ref reads one ref at the home. The ref says whether the home would refuse a write of it, also with store.ErrNotFound.
func (h *homePeer) ref(ctx context.Context, repo, name string) (ref api.Ref, err error) {
	err = h.call(ctx, repo, "ref", nil, func(ctx context.Context, cl *client.Client) (err error) {
		ref, err = cl.Ref(ctx, name)
		var answer *client.Error
		if errors.As(err, &answer) {
			ref.Protected, _ = answer.Details["protected"].(bool)
			ref.Closed, _ = answer.Details["closed"].(bool)
		}
		return err
	})
	return ref, err
}

// homeRef reads one ref at the home and checks it. When the home has no such ref, the answer is store.ErrNotFound with a
// ref that still says whether the home would refuse a write of it.
func (s *Server) homeRef(r *http.Request, hr *homeRead, name string) (api.Ref, error) {
	var ref api.Ref
	_, err := s.readHome(r, hr, func(ctx context.Context) (map[string]string, error) {
		commit, err := s.index.HomeRef(ctx, hr.repo.String(), name)
		return map[string]string{name: commit}, err
	}, func(ctx context.Context) ([]api.Ref, error) {
		var err error
		ref, err = hr.h.ref(ctx, hr.repo.String(), name)
		if err == nil && ref.Name != name {
			err = &homeError{code: api.CodeHomeUnavailable, home: hr.h.name, reason: homeFailed}
		}
		return []api.Ref{ref}, err
	})
	switch {
	case err == nil:
		s.sawRefs(hr, false, []api.Ref{ref})
	case errors.Is(err, store.ErrNotFound):
		s.sawRefs(hr, false, nil, name)
	}
	return ref, err
}

// fromHome is a read that names commits. When it misses in a repository with a home elsewhere, the server copies the
// commits that it lacks from there and reads again. It reads again also when it lacks none, because a copy can end
// after the first read. The first read has given back its memory before the wait.
func (s *Server) fromHome(read handlerFunc, named func(r *http.Request, body []byte) []string) handlerFunc {
	return func(w http.ResponseWriter, r *http.Request, c call) error {
		if len(s.homes.byName) == 0 || c.repo.Prefix != repos.Prefix {
			return read(w, r, c)
		}
		var body []byte
		if r.Method == http.MethodPost {
			var err error
			if body, err = s.requestBody(w, r, smallBodyMax); err != nil {
				return err
			}
			r.Body = storedBody{bytes.NewReader(body)}
		}
		err := read(w, r, c)
		hr, err := s.homeOf(r.Context(), c.repo, err)
		if hr == nil {
			return err
		}
		var commits []gitpack.SHA
		for _, name := range named(r, body) {
			if sha, perr := gitpack.ParseSHA(name); perr == nil {
				commits = append(commits, sha)
			}
		}
		wait := hr.h.patience()
		defer wait.Stop()
		if err := s.copyMissing(r.Context(), c.repo, hr.h, wait, commits...); err != nil {
			return err
		}
		if body != nil {
			r.Body = storedBody{bytes.NewReader(body)}
		}
		return read(w, r, c)
	}
}

func pathCommit(r *http.Request, _ []byte) []string {
	return []string{r.PathValue("sha"), r.PathValue("commit")}
}

func queryCommits(r *http.Request, _ []byte) []string {
	q := r.URL.Query()
	return []string{q.Get("from"), q.Get("to")}
}

func bodyCommit(_ *http.Request, body []byte) []string {
	var req struct{ Commit string }
	_ = json.Unmarshal(body, &req)
	return []string{req.Commit}
}

func bodyCommits(_ *http.Request, body []byte) []string {
	var req struct{ Commits []string }
	_ = json.Unmarshal(body, &req)
	return req.Commits
}

// patience is the timer of the longest wait of one request for copies.
func (h *homePeer) patience() *quartz.Timer { return h.clock.NewTimer(h.limits.HomeWait, "home") }

// copyMissing copies the commits that this server lacks. It waits until wait fires.
func (s *Server) copyMissing(ctx context.Context, repo store.Repo, h *homePeer, wait *quartz.Timer, commits ...gitpack.SHA) error {
	has, err := s.objects.Has(ctx, repo, commits)
	if err != nil {
		return err
	}
	for i, ok := range has {
		if ok {
			continue
		}
		if err := s.waitCopy(ctx, repo, h, wait, commits[i]); err != nil {
			return err
		}
	}
	return nil
}

// waitCopy joins the copy of the commit, or starts it, and waits for it until wait fires. The copy goes on when the
// request ends.
func (s *Server) waitCopy(ctx context.Context, repo store.Repo, h *homePeer, wait *quartz.Timer, want gitpack.SHA) error {
	paused := func() error {
		if b := h.bad[repo.String()]; h.now().Before(b.until) {
			return &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeBadContent, commit: want.String(), object: b.object}
		}
		return nil
	}
	return h.join(ctx, &h.copies, "copy", repo.String(), wait, want, paused, func() error { return s.runCopy(h, repo, want) })
}

// join waits for the work of q on the commit under key until wait fires, and starts it when none runs. refused, which runs under
// the lock of h, can refuse a start.
func (h *homePeer) join(ctx context.Context, q *homeQueue, op, key string, wait *quartz.Timer, want gitpack.SHA, refused, run func() error) error {
	key += " " + want.String()
	h.mu.Lock()
	f := q.flights[key]
	if f == nil {
		if err := refused(); err != nil {
			h.mu.Unlock()
			return err
		}
		if h.ctx.Err() != nil {
			h.mu.Unlock()
			return store.ErrBusy
		}
		f = &homeFlight{done: make(chan struct{})}
		q.flights[key] = f
		h.work.Go(func() {
			err := run()
			h.count(op, err)
			h.mu.Lock()
			delete(q.flights, key)
			h.mu.Unlock()
			f.err = err
			close(f.done)
		})
	}
	h.mu.Unlock()
	select {
	case <-f.done:
		return f.err
	case <-wait.C:
		return &homeError{code: q.code, home: h.name, commit: want.String()}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// enter waits for a place of q. It is false when there is none for the work.
func (h *homePeer) enter(q *homeQueue) bool {
	defer q.queued.Add(-1)
	if q.queued.Add(1) > homeCopyQueue {
		return false
	}
	timer := h.clock.NewTimer(homeQueueWait, "home")
	defer timer.Stop()
	select {
	case q.slots <- struct{}{}:
		return true
	case <-timer.C:
	case <-h.ctx.Done():
	}
	return false
}

func (s *Server) runCopy(h *homePeer, repo store.Repo, want gitpack.SHA) error {
	err := s.runCopyOf(h, &commitCopy{s: s, h: h, repo: repo, want: want})
	var hole *holeError
	if !errors.As(err, &hole) {
		return err
	}
	// The proof repairs what the held commits lack, and copies only that. It stores what it proved, so a history is read
	// once and not for each read.
	err = s.runProof(h, repo, []gitpack.SHA{want})
	var bad *homeError
	var refused *moveRefused
	if errors.As(err, &refused) || errors.As(err, &bad) && bad.reason == homeBadContent {
		return s.pauseCopies(h, repo, want, hole.object, err)
	}
	return err
}

// holeError is a plain copy that missed an object below the held commit that it started from.
type holeError struct{ object string }

func (e *holeError) Error() string { return "server: a held commit lacks the object " + e.object }

func (s *Server) runCopyOf(h *homePeer, c *commitCopy) error {
	repo, want := c.repo, c.want
	busy := &homeError{code: api.CodeHomeCopying, home: h.name, commit: want.String()}
	if !h.enter(&h.copies) {
		return busy
	}
	defer func() { <-h.copies.slots }()
	err := c.run(h.ctx)
	if h.ctx.Err() != nil {
		return busy
	}
	object, bad := badObject(err)
	var missing *store.MissingError
	switch {
	case errors.As(err, &missing) && !c.proven && !c.lacks && len(c.have) > 0:
		return &holeError{object}
	case bad:
		return s.pauseCopies(h, repo, want, object, err)
	case err == nil:
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.bad, repo.String())
		h.last[repo.String()] = want
	}
	return err
}

// pauseCopies refuses new copies of repo for a time, longer after each failure in a row. A copy of a proof can have
// begun the pause of the same failure.
func (s *Server) pauseCopies(h *homePeer, repo store.Repo, want gitpack.SHA, object string, err error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	b := h.bad[repo.String()]
	pause := min(homeBadFirst<<min(b.times, 10), homeBadMost)
	if h.now().Before(b.until) {
		return &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeBadContent, commit: want.String(), object: object}
	}
	h.bad[repo.String()] = badHome{times: b.times + 1, until: h.now().Add(pause), object: object}
	h.wrong.Inc()
	s.logger.WarnContext(h.ctx, "a copy from the home of a repository failed its check", "home", h.name, "repo", repo.String(), "commit", want.String(), "object", object, "pause", pause, "error", logSafe(err))
	return &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeBadContent, commit: want.String(), object: object}
}

// badObject reports whether err says that the content of a copy is wrong, and the object that it names.
func badObject(err error) (string, bool) {
	var attack *gitpack.CollisionError
	var missing *store.MissingError
	switch {
	case errors.As(err, &attack):
		return attack.Name.String(), true
	case errors.As(err, &missing):
		return missing.Object.String(), true
	}
	return "", errors.Is(err, store.ErrInvalid) || errors.Is(err, store.ErrDuplicateName) || errors.Is(err, store.ErrTooLarge) || errors.Is(err, errCopyShort) || errors.Is(err, errHomeBroken) || errors.Is(err, api.ErrFrame)
}

var (
	errCopyShort  = errors.New("server: the home ended a copy without the commit")
	errHomeBroken = errors.New("server: the home lacks or cannot read an object that the commit reaches")
	errCopyResume = errors.New("server: the copy starts from a commit that this server holds")
)

// commitCopy stores one commit and what it reaches. The store refuses a pack of a copy that names an object which is not
// here, so a commit that the store holds is complete, and a copy that was cut goes on from the newest commit of the
// chain that the store holds.
type commitCopy struct {
	s    *Server
	h    *homePeer
	repo store.Repo
	want gitpack.SHA
	have []string
	// proven is a copy that starts only from have, which is proven, because a commit that a client stored can lack what it
	// reaches. It ends with an unprovenError at a held commit that is not in have.
	proven bool
	// lacks is true when the home itself does not have an object.
	lacks  bool
	ctx    context.Context
	client *client.Client
	// resumed counts the new starts since the copy last stored a pack.
	resumed int
	stored  bool
	// again is true after an answer that stored a part of the copy.
	again bool
	done  bool
}

func (c *commitCopy) run(ctx context.Context) error {
	c.ctx, c.client = ctx, c.h.client(c.repo.String(), c.h.limits.HomeIdle, nil)
	c.h.mu.Lock()
	last, ok := c.h.last[c.repo.String()]
	c.h.mu.Unlock()
	if ok && !c.proven {
		has, err := c.s.objects.Has(ctx, c.repo, []gitpack.SHA{last})
		if err != nil {
			return err
		}
		if has[0] {
			c.have = []string{last.String()}
		}
	}
	for again := false; !c.done; {
		c.stored, c.again = false, again
		err := c.client.CopyCommit(ctx, c.want.String(), c.have, c)
		switch {
		case errors.Is(err, errCopyResume):
			continue
		case err != nil:
			return c.failed(err)
		case !c.stored && !c.done:
			return errCopyShort
		}
		again = true
	}
	has, err := c.s.objects.Has(ctx, c.repo, []gitpack.SHA{c.want})
	if err == nil && !has[0] {
		return errCopyShort
	}
	return err
}

// failed keeps an error of the store and names an error of the call.
func (c *commitCopy) failed(err error) error {
	var own *storeFailure
	if errors.As(err, &own) {
		return own.err
	}
	if errors.Is(err, client.ErrHistoryIncomplete) || errors.Is(err, client.ErrObjectInvalid) {
		return errHomeBroken
	}
	if errors.Is(err, api.ErrFrame) {
		return err
	}
	return c.h.failed(c.ctx, err)
}

// unprovenError names a commit that the store holds and that a copy could start from when it is proven.
type unprovenError struct{ commit string }

func (e *unprovenError) Error() string {
	return "server: the held commit " + e.commit + " is not proven"
}

// storeFailure marks an error that a sink made, so it is not taken for an answer of the home.
type storeFailure struct{ err error }

func (e *storeFailure) Error() string { return e.err.Error() }

func own(err error) error {
	if err == nil {
		return nil
	}
	return &storeFailure{err}
}

// Chain looks for the newest commit that the store holds. The commits below a held one are held too, so it halves the
// chain.
func (c *commitCopy) Chain(commits []string) error {
	if c.proven {
		commits = slices.DeleteFunc(commits, func(name string) bool { return name == c.want.String() })
	}
	lo, hi := 0, len(commits)
	for lo < hi {
		mid := (lo + hi) / 2
		sha, err := gitpack.ParseSHA(commits[mid])
		if err != nil {
			return own(store.ErrInvalid)
		}
		has, err := c.s.objects.Has(c.ctx, c.repo, []gitpack.SHA{sha})
		if err != nil {
			return own(err)
		}
		if has[0] {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	switch {
	case lo == len(commits) && c.proven && c.again:
		return own(errCopyShort)
	case lo == len(commits):
		return nil
	case c.proven:
		return own(&unprovenError{commits[lo]})
	}
	if c.resumed++; c.resumed > homeResumes {
		return own(errCopyShort)
	}
	c.have = []string{commits[lo]}
	return errCopyResume
}

func (c *commitCopy) Pack(pack []byte) error {
	if len(pack) > gitproto.CopyFrameBytes {
		return own(store.ErrTooLarge)
	}
	err := c.s.objects.ReceiveClosed(c.ctx, c.repo, pack, c.want, func(n int64) error {
		if n > gitproto.CopyPackBytes {
			return store.ErrTooLarge
		}
		return nil
	})
	if err != nil {
		return own(err)
	}
	c.stored, c.resumed = true, 0
	c.h.bytes.Add(float64(len(pack)))
	return nil
}

func (c *commitCopy) Large(blobs []string) error {
	for _, name := range blobs {
		sha, err := gitpack.ParseSHA(name)
		if err != nil {
			return own(store.ErrInvalid)
		}
		if err := c.large(sha); err != nil {
			return err
		}
	}
	return nil
}

func (c *commitCopy) large(sha gitpack.SHA) error {
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	idle := time.AfterFunc(c.h.limits.HomeIdle, cancel)
	defer idle.Stop()
	size, body, err := c.client.OpenBlob(ctx, sha.String())
	if errors.Is(err, client.ErrNotFound) {
		c.lacks = true
		return own(&store.MissingError{Object: sha})
	}
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	in := &homeBody{r: body, progress: func() { idle.Reset(c.h.limits.HomeIdle) }}
	err = c.s.objects.PutBlob(ctx, c.repo, sha, size, in)
	switch {
	case err == nil:
		c.h.bytes.Add(float64(size))
		return nil
	case in.err != nil:
		return in.err
	}
	return own(err)
}

// homeBody is the body of a blob from a home. It keeps the failure of a read, which is one of the call and not of the
// store that reads it.
type homeBody struct {
	r        io.Reader
	progress func()
	err      error
}

func (b *homeBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if n > 0 {
		b.progress()
	}
	if err != nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	return n, err
}

func (c *commitCopy) Window(w api.CopyWindow) error {
	c.done = w.Complete
	return nil
}
