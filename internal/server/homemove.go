package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

// maxHold bounds the time in which one request can stop the writes of a repository.
const maxHold = 60

// moveActor is the principal of the writes of a move at the home, which no person of this server is named for.
const moveActor = "home-move"

var moveToken = regexp.MustCompile(`^[0-9A-Za-z_-]{16,64}$`)

// stepTime is how long a step has the move after it last stored something. No write of the step reaches the home later:
// its grant is over after homeGrant, one Skew is for the clock of the home and one for those of the replicas.
const stepTime = homeGrant + 2*grant.Skew

// renewWait is the longest that a step waits for the store and then still sends its write. It leaves the rest of the
// grant to the write.
const renewWait = homeGrant / 4

// moveRefused is a step of a move that changes nothing before a person or a later step changes the cause.
type moveRefused struct {
	reason   api.MoveReason
	home     string
	ref      string
	until    time.Time
	want, at string
	// back are the guarded refs that an open would move back or remove, and more counts the ones that it does not name.
	back []api.RefBack
	more int
}

var moveTexts = map[api.MoveReason]string{
	api.MoveHomeHere:     "the home of the repository is this server",
	api.MoveHistoryLarge: "the history has too many commits, or one commit adds too many files, for a move",
	api.MoveBadKey:       "the key is no live key of the server that takes the repository back, with read and write for this repository",
	api.MoveNone:         "no move back of the repository runs at its home",
	api.MoveNotClosed:    "the home of the repository is not closed",
	api.MoveOtherKey:     "the move back or the closed repository belongs to another key",
	api.MoveNotProven:    "this server does not hold all that a ref at the home reaches: run the pass again",
	api.MoveOtherHome:    "the repository moves to another home already: abandon that move first",
	api.MoveUnknownHome:  "this server has no address for the home of the move",
	api.MoveHomeNotNew:   "the repository at the home is not as its create left it",
	api.MoveForeignRef:   "a ref at the home is not where this move put it",
	api.MoveHomeRules:    "the home protects or fixes a ref that the move must write",
	api.MoveUpstreamRefs: "the repository has upstream tips, which a move does not take",
	api.MoveHoldLost:     "the hold of the move ended, or another run has it",
	api.MoveLandsOpen:    "a land of the repository is not done",
	api.MoveRefsMoved:    "the refs or the rules of the repository are not the ones at the home",
	api.MoveStepRuns:     "another step of the move runs, or ended without the answer to a write. Nothing is lost",
	api.MoveStepLost:     "this step of the move took too long, or the move ended. Nothing is lost",
	api.MoveTooManyRefs:  "the repository has too many refs for one switch",
	api.MoveOpening:      "the home of the repository has a closed copy that did not open yet, and nobody writes the repository until then: a person must finish the move",
	api.MoveNoPermit:     "the closed copy has no permit to open that runs: an operator there must give one",
	api.MoveCopyChanged:  "the closed copy is not the one of the start of the move: abandon the move, and start it again",
	api.MoveCopyBroken:   "the closed copy has an object that a send cannot repair",
	api.MoveRefGoesBack:  "guarded refs would go back or away. An operator who knows why accepts each one with its command",
	api.MoveHomeOlder:    "a replica of the server with the closed copy can run an older release: replace every replica there first",
}

func (e *moveRefused) Error() string {
	text := moveTexts[e.reason]
	if e.ref != "" {
		text += ": " + e.ref
	}
	if len(e.back) > 0 {
		names := make([]string, len(e.back))
		for i, ref := range e.back {
			names[i] = ref.Name
		}
		if text += ": " + strings.Join(names, ", "); e.more > 0 {
			text += fmt.Sprintf(" and %d more", e.more)
		}
	}
	if !e.until.IsZero() {
		text += ". Try again after " + e.until.UTC().Format(time.RFC3339)
	}
	return text
}

func (e *moveRefused) details() map[string]any {
	d := map[string]any{"reason": e.reason}
	for k, v := range map[string]string{"home": e.home, "ref": e.ref, "want": e.want, "at": e.at} {
		if v != "" {
			d[k] = v
		}
	}
	if len(e.back) > 0 {
		d["refs"], d["more"] = e.back, e.more
	}
	if !e.until.IsZero() {
		d["until"] = e.until
	}
	return d
}

// asMoveRefused names the errors of meta.RepoMoveStore.
func asMoveRefused(err error) error {
	for cause, reason := range map[error]api.MoveReason{
		meta.ErrMoveDiffers:   api.MoveOtherHome,
		meta.ErrHoldLost:      api.MoveHoldLost,
		meta.ErrLandsOpen:     api.MoveLandsOpen,
		meta.ErrRefsMoved:     api.MoveRefsMoved,
		meta.ErrTooManyRefs:   api.MoveTooManyRefs,
		meta.ErrHomeHere:      api.MoveHomeHere,
		meta.ErrClosedToOther: api.MoveOtherKey,
		meta.ErrHomeOpening:   api.MoveOpening,
		meta.ErrNoPermit:      api.MoveNoPermit,
	} {
		if errors.Is(err, cause) {
			return &moveRefused{reason: reason}
		}
	}
	return err
}

func (s *Server) registerHomeMove(mux *http.ServeMux) {
	for pattern, h := range map[string]handlerFunc{
		"GET /v1/repos/{path}/home-move":         s.getHomeMove,
		"PUT /v1/repos/{path}/home-move":         s.startHomeMove,
		"DELETE /v1/repos/{path}/home-move":      s.abandonHomeMove,
		"POST /v1/repos/{path}/home-move/pass":   s.passHomeMove,
		"PUT /v1/repos/{path}/home-move/hold":    s.holdHomeMove,
		"POST /v1/repos/{path}/home-move/switch": s.switchHomeMove,
		"POST /v1/repos/{path}/home-move/open":   s.openHomeMove,
	} {
		s.handle(mux, pattern, func(w http.ResponseWriter, r *http.Request, c call) error {
			if !repoPath.MatchString(r.PathValue("path")) {
				return errBody
			}
			return asMoveRefused(h(w, r, c))
		}, grant.ScopeOperator)
	}
}

func (s *Server) moveView(m meta.RepoMove) api.HomeMove {
	out := api.HomeMove{Home: m.Home, Kid: m.Kid, StartedAt: m.StartedAt}
	if !m.HoldUntil.IsZero() {
		out.HoldUntil = &m.HoldUntil
	}
	if m.ClosedID != "" {
		out.Closed = s.closedCopy(m.Home, m.ClosedID)
	}
	return out
}

func (s *Server) closedCopy(home, id string) *api.ClosedCopy {
	out := &api.ClosedCopy{HomeID: id}
	if h := s.homes.byName[home]; h != nil {
		out.Kid = h.Signer.Kid
	}
	return out
}

func (s *Server) getHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	m, err := s.index.Move(r.Context(), repos.Text(r.PathValue("path")))
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, s.moveView(m))
	return nil
}

func (s *Server) startHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.StartHomeMove
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	repo, home := repos.Text(r.PathValue("path")), req.Home
	if req.Kid != "" && home == "" {
		key, err := s.returnKey(r, req.Kid, repo)
		if err != nil {
			return err
		}
		home = key.Principal
	} else if req.Kid != "" || s.homes.byName[home] == nil {
		return errBody
	}
	closedID := ""
	if req.Closed {
		if req.Kid != "" {
			return errBody
		}
		var err error
		if closedID, err = s.closedAt(r.Context(), repo, home); err != nil {
			return err
		}
	}
	m, err := s.index.StartMove(r.Context(), repo, home, req.Kid, closedID)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, s.moveView(m))
	return nil
}

// closedAt is the ID of the closed copy at home.
func (s *Server) closedAt(ctx context.Context, repo, home string) (string, error) {
	parsed, err := store.ParseRepo(repo)
	if err != nil {
		return "", err
	}
	last, err := (&homeRead{h: s.homes.byName[home], repo: parsed}).last(ctx)
	if err == nil && last.HomeID == "" {
		// A release before the IDs closed it or answers for it. A move without the ID would take it for a new repository.
		err = &homeError{code: api.CodeHomeUnavailable, home: home, reason: homeFailed}
	}
	if errors.Is(err, store.ErrNotFound) {
		err = &moveRefused{reason: api.MoveNotClosed, home: home}
	}
	return last.HomeID, err
}

// homeStep is the one step of a move that runs. After a write without an answer it leaves the move to its time, because
// the write can still reach the home.
type homeStep struct {
	s          *Server
	repo, name string
	home, kid  string
	// closed is the ID of the closed copy that the move opens again.
	closed string
	// until is the last end that the step gave to the store.
	until      time.Time
	unanswered bool
	// ended is a move that is over, so there is nothing to free.
	ended bool
	// done are the refs that the step knows and did not store yet.
	done []meta.MovedRef
}

// inStep runs do with the move of repo, and frees the move after it.
func (s *Server) inStep(ctx context.Context, repo string, do func(*homeStep) error) error {
	now := s.now()
	st := &homeStep{s: s, repo: repo, name: rand.Text(), until: now.Add(stepTime)}
	m, err := s.index.TakeMove(ctx, repo, meta.MoveStep{Name: st.name, Now: now, Until: st.until})
	if errors.Is(err, meta.ErrStepRuns) {
		return &moveRefused{reason: api.MoveStepRuns, home: m.Home, until: m.StepUntil}
	}
	if err != nil {
		return err
	}
	st.home, st.kid, st.closed = m.Home, m.Kid, m.ClosedID
	err = do(st)
	if !st.unanswered && !st.ended {
		if free := s.index.PutMovedRefs(context.WithoutCancel(ctx), repo, st.now(), st.done); err == nil {
			err = free
		}
	}
	if errors.Is(err, meta.ErrStepLost) {
		return &moveRefused{reason: api.MoveStepLost, home: st.home, until: st.until}
	}
	return err
}

// now names the step to the store for a unit that ends the step.
func (st *homeStep) now() meta.MoveStep { return meta.MoveStep{Name: st.name, Now: st.s.now()} }

// write stores that the step sends m, and sends it. The life of the grant begins before the store has the new end of the
// step, so it is over before that end. send says whether the home gave a definite answer.
func (st *homeStep) write(ctx context.Context, m meta.MovedRef, send func(context.Context) (bool, error)) error {
	from := st.s.now()
	st.unanswered, st.until = true, from.Add(stepTime)
	if err := st.s.index.PutMovedRefs(ctx, st.repo, meta.MoveStep{Name: st.name, Now: from, Until: st.until}, append(st.done, m)); err != nil {
		return err
	}
	st.done = nil
	if st.s.now().Sub(from) > renewWait {
		return meta.ErrStepLost
	}
	answered, err := send(context.WithValue(ctx, grantFrom{}, from))
	if !answered {
		return err
	}
	st.unanswered = false
	at := meta.MovedRef{Name: m.Name, Commit: m.Next}
	if err != nil {
		at.Commit = m.Commit
	}
	st.done = append(st.done, at)
	return err
}

// abandonHomeMove answers with the refs that the move put at the home, because nothing removes them there.
func (s *Server) abandonHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	ctx, repo := r.Context(), repos.Text(r.PathValue("path"))
	left := []string{}
	var home string
	if err := s.inStep(ctx, repo, func(st *homeStep) error {
		home = st.home
		moved, err := s.index.MovedRefs(ctx, repo)
		if err != nil {
			return err
		}
		for name, ref := range moved {
			if ref.Commit != "" || ref.Next != "" {
				left = append(left, name)
			}
		}
		err = s.index.AbandonMove(ctx, repo, st.now())
		st.ended = err == nil
		return err
	}); err != nil {
		return err
	}
	slices.Sort(left)
	s.writeJSON(w, http.StatusOK, api.AbandonedHomeMove{Home: home, Left: left})
	return nil
}

func (s *Server) holdHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.HoldHomeMove
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !moveToken.MatchString(req.Token) || req.Seconds < 0 || req.Seconds > maxHold {
		return errBody
	}
	if err := s.index.HoldMove(r.Context(), repos.Text(r.PathValue("path")), req.Token, time.Duration(req.Seconds)*time.Second); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// refsPass brings the refs at the new home to the ones of here.
type refsPass struct {
	*homeStep
	h     *homePeer
	path  store.Repo
	moved map[string]meta.MovedRef
	there map[string]api.Ref
	here  map[string]string
}

// newPass reads what the step needs: the refs of here, and then the ones of the home, but for a closed copy. No write of
// another step can change those any more.
func (st *homeStep) newPass(ctx context.Context, withoutUpstream bool) (*refsPass, []meta.Ref, error) {
	if st.kid != "" {
		return nil, nil, &moveRefused{reason: api.MoveOtherHome, home: st.home}
	}
	parsed, err := store.ParseRepo(st.repo)
	if err != nil {
		return nil, nil, err
	}
	s, repo := st.s, st.repo
	p := &refsPass{homeStep: st, path: parsed, there: map[string]api.Ref{}, here: map[string]string{}}
	if p.h = s.homes.byName[st.home]; p.h == nil {
		return nil, nil, &moveRefused{reason: api.MoveUnknownHome, home: st.home}
	}
	if p.moved, err = s.index.MovedRefs(ctx, repo); err != nil {
		return nil, nil, err
	}
	refs, err := s.index.Refs(ctx, repo)
	if err != nil {
		return nil, nil, err
	}
	for _, ref := range refs {
		if _, upstream := upstreamBranch(ref.Name); !upstream {
			p.here[ref.Name] = ref.Commit
		} else if !withoutUpstream {
			return nil, nil, &moveRefused{reason: api.MoveUpstreamRefs, ref: ref.Name}
		}
	}
	if st.closed != "" {
		return p, refs, nil
	}
	err = p.h.call(ctx, repo, "refs", nil, func(ctx context.Context, cl *client.Client) error {
		list, err := cl.Refs(ctx)
		for _, ref := range list {
			p.there[ref.Name] = ref
		}
		return err
	})
	return p, refs, p.noRepo(err)
}

// noRepo is err, but for a home that lacks the repository or gives this server no right to it.
func (p *refsPass) noRepo(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return &moveRefused{reason: api.MoveHomeNotNew, home: p.h.name}
	}
	return err
}

func (s *Server) passHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.PassHomeMove
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	var out api.HomeMovePass
	if err := s.inStep(r.Context(), repos.Text(r.PathValue("path")), func(st *homeStep) error {
		if st.closed != "" {
			var err error
			out, err = st.passCopy(r.Context(), req.WithoutUpstream)
			return err
		}
		p, _, err := st.newPass(r.Context(), req.WithoutUpstream)
		if err == nil {
			err = p.known(r.Context())
		}
		if err == nil {
			out, err = p.run(r.Context())
		}
		return err
	}); err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// known refuses a home that holds a ref which this move did not put there. The first pass takes the main that the
// create of the repository made at the home as its own.
func (p *refsPass) known(ctx context.Context) error {
	if len(p.moved) == 0 {
		return p.takeNew(ctx)
	}
	for name, ref := range p.there {
		if m := p.moved[name]; ref.Commit != m.Commit && (!m.Pending || ref.Commit != m.Next) {
			return p.foreign(name)
		}
	}
	for name, m := range p.moved {
		if _, there := p.there[name]; !there && m.Commit != "" && (!m.Pending || m.Next != "") {
			return p.foreign(name)
		}
	}
	return nil
}

func (p *refsPass) foreign(name string) error {
	return &moveRefused{reason: api.MoveForeignRef, home: p.h.name, ref: name, want: p.moved[name].Commit, at: p.there[name].Commit}
}

func (p *refsPass) takeNew(ctx context.Context) error {
	root := p.there["main"].Commit
	for name := range p.there {
		if name != "main" {
			return &moveRefused{reason: api.MoveHomeNotNew, home: p.h.name, ref: name}
		}
	}
	probe := newRepoProbe{ctx: ctx, root: root}
	if root != "" {
		err := p.h.call(ctx, p.repo, "copy", nil, func(ctx context.Context, cl *client.Client) error {
			return cl.CopyCommit(ctx, root, nil, &probe)
		})
		if err != nil && !probe.grown {
			return p.noRepo(err)
		}
	}
	if !probe.found || probe.grown {
		return &moveRefused{reason: api.MoveHomeNotNew, home: p.h.name, ref: "main", at: root}
	}
	// The table has no row of it yet, so run must store one, as for a write that the pass resolves.
	p.moved["main"] = meta.MovedRef{Name: "main", Commit: root, Pending: true}
	return nil
}

// newRepoProbe reads the start of a copy of the root commit that the create of a repository made: that commit, with no
// parent, and the empty tree. It stops the copy at anything else. A server key has no right to the route of a commit.
type newRepoProbe struct {
	ctx          context.Context
	root         string
	found, grown bool
}

func (p *newRepoProbe) grew() error {
	p.grown = true
	return errors.New("the commit is not the root commit of a new repository")
}

func (p *newRepoProbe) Chain([]string) error        { return nil }
func (p *newRepoProbe) Large([]string) error        { return p.grew() }
func (p *newRepoProbe) Window(api.CopyWindow) error { return nil }

func (p *newRepoProbe) Pack(pack []byte) error {
	objs, err := gitpack.Unpack(p.ctx, pack, nil)
	if err != nil {
		return err
	}
	for _, o := range objs {
		root := gitpack.Hash(o.Type, o.Data).String() == p.root
		p.found = p.found || root
		if !root && (o.Type != gitpack.Tree || len(o.Data) > 0) {
			return p.grew()
		}
	}
	return nil
}

// run plans from what the home shows, and stores each write before it sends it, so a later step knows the writes of the
// move also when this one ends at any point.
func (p *refsPass) run(ctx context.Context) (api.HomeMovePass, error) {
	out := api.HomeMovePass{Refs: len(p.here), Complete: true}
	var plan []meta.MovedRef
	for name := range p.names() {
		m, at, next := p.moved[name], p.there[name].Commit, p.here[name]
		switch {
		case at != next:
			plan = append(plan, meta.MovedRef{Name: name, Commit: at, Pending: true, Next: next})
		case m.Pending || m.Commit != at:
			p.done = append(p.done, meta.MovedRef{Name: name, Commit: at})
		}
	}
	slices.SortFunc(plan, func(a, b meta.MovedRef) int {
		return strings.Compare(orderOf(a), orderOf(b))
	})
	hr := &homeRead{h: p.h, repo: p.path, wait: p.h.patience()}
	defer hr.wait.Stop()
	started := p.s.now()
	for i, m := range plan {
		if i > 0 && p.s.now().Sub(started) > p.h.limits.HomeWait {
			out.Complete = false
			break
		}
		var pushing *homeError
		if err := p.prepare(ctx, hr, m); errors.As(err, &pushing) && pushing.code == api.CodeHomePushing {
			out.Complete, out.Pushing = false, m.Next
			break
		} else if err != nil {
			return out, err
		}
		if err := p.write(ctx, m, func(ctx context.Context) (bool, error) { return p.send(ctx, m) }); err != nil {
			return out, err
		}
		if m.Next == "" {
			out.Removed++
		} else {
			out.Set++
		}
	}
	return out, nil
}

// names are the refs of here, of the home and of the move.
func (p *refsPass) names() map[string]bool {
	names := map[string]bool{}
	for name := range p.here {
		names[name] = true
	}
	for name := range p.there {
		names[name] = true
	}
	for name := range p.moved {
		names[name] = true
	}
	return names
}

// orderOf puts main first, whose history most other refs share, and the removals last.
func orderOf(m meta.MovedRef) string {
	switch {
	case m.Next == "":
		return "2" + m.Name
	case m.Name == "main":
		return "0"
	}
	return "1" + m.Name
}

// prepare does all that a write of m needs before it: the home would take it, and has what the commit reaches.
func (p *refsPass) prepare(ctx context.Context, hr *homeRead, m meta.MovedRef) error {
	cur, err := p.h.ref(ctx, p.repo, m.Name)
	switch {
	case err != nil && !errors.Is(err, store.ErrNotFound):
		return err
	case cur.Protected || cur.Fixed:
		return p.rules(m.Name)
	case m.Next == "":
		return nil
	}
	if err := p.s.drainBefore(ctx, p.repo, m.Next); err != nil {
		return err
	}
	err = p.s.waitPush(ctx, hr, refWrite{Name: m.Name, SHA: m.Next}, moveOnBehalf())
	if errors.Is(err, store.ErrTooLarge) {
		// The copy counts as the proof of a move back does, so what goes there can come back.
		return &moveRefused{reason: api.MoveHistoryLarge, home: p.h.name, ref: m.Name}
	}
	return err
}

func moveOnBehalf() *grant.OnBehalf { return &grant.OnBehalf{Principal: moveActor} }

func (p *refsPass) rules(name string) error {
	return &moveRefused{reason: api.MoveHomeRules, home: p.h.name, ref: name}
}

// send says whether the home gave a definite answer. No other answer shows that the write does not arrive later.
func (p *refsPass) send(ctx context.Context, m meta.MovedRef) (answered bool, err error) {
	w := refWrite{Name: m.Name, Expect: p.there[m.Name].Generation, SHA: m.Next, Remove: m.Next == ""}
	_, err = p.h.write(ctx, p.repo, w, moveOnBehalf())
	var conflict *meta.RefConflict
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &conflict) && conflict.Current != nil && conflict.Current.Commit == m.Next:
		// The write arrived twice, and this is the answer to the second one.
		return true, nil
	case errors.As(err, &conflict):
		if conflict.Current != nil {
			p.there[m.Name] = api.Ref{Commit: conflict.Current.Commit}
		}
		return true, p.foreign(m.Name)
	case errors.Is(err, errProtected), errors.Is(err, meta.ErrRefFixed):
		return true, p.rules(m.Name)
	}
	return false, p.noRepo(err)
}

// switchHomeMove reads the refs of here first. The switch needs that they are the same when it runs, so the ones that
// it finds at the home are the ones of the switch.
func (s *Server) switchHomeMove(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.SwitchHomeMove
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !moveToken.MatchString(req.Token) || !validGuards(&req.Guards) {
		return errBody
	}
	err := s.inStep(r.Context(), repos.Text(r.PathValue("path")), func(st *homeStep) error {
		return st.switchTo(r.Context(), req, operatorActor(c))
	})
	var elsewhere *meta.HomeElsewhere
	if err != nil && (!errors.As(err, &elsewhere) || elsewhere.Home != req.Home) {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (st *homeStep) switchTo(ctx context.Context, req api.SwitchHomeMove, actor meta.Actor) error {
	row, err := st.s.index.Repo(ctx, strings.TrimPrefix(st.repo, repos.Prefix+":"))
	if err != nil {
		return err
	}
	p, refs, err := st.newPass(ctx, req.WithoutUpstream)
	if err != nil {
		return err
	}
	if p.h.name != req.Home {
		return &moveRefused{reason: api.MoveOtherHome, home: p.h.name}
	}
	accepted := map[string]string{}
	for name := range p.names() {
		if st.closed == "" && p.there[name].Commit != p.here[name] {
			return &moveRefused{reason: api.MoveRefsMoved, home: p.h.name, ref: name, want: p.here[name], at: p.there[name].Commit}
		}
		if refname.MatchAny(req.Guards.Forward, name) || refname.MatchAny(req.Guards.Fixed, name) {
			accepted[name] = p.here[name]
		}
	}
	if st.closed != "" {
		if _, err := p.wouldOpen(ctx, req.Rules, req.Guards); err != nil {
			return err
		}
	}
	err = st.s.index.SwitchHome(ctx, meta.HomeSwitch{
		Repo: st.repo, Home: req.Home, HomeID: row.HomeID, ClosedID: st.closed, Token: req.Token, Step: st.now(), Refs: refs, Rules: meta.RefRules(req.Rules), Guards: meta.HomeGuards(req.Guards), Accepted: accepted,
	}, meta.RepoAudit(meta.HomeMoveRoute, fmt.Sprintf("%s %s", meta.HomeMoved, req.Home), st.repo, "", actor))
	st.ended = err == nil
	return err
}

// wouldOpen asks the closed copy right before the switch, because nobody can write the repository between the switch and
// the open.
func (p *refsPass) wouldOpen(ctx context.Context, rules api.RefRules, guards api.HomeGuards) (api.HomeOpenCheck, error) {
	open := api.OpenHomeCopy{HomeID: p.closed, Rules: rules, Guards: guards, Check: true}
	for name, commit := range p.here {
		open.Refs = append(open.Refs, api.Ref{Name: name, Commit: commit})
	}
	out, err := p.h.openCopy(ctx, p.repo, open)
	return out, p.noRepo(err)
}
