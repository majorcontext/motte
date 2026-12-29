package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/internal/access"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

var tracer = otel.Tracer("go.majorcontext.com/motte/internal/server")

// call is an authenticated request. repo is set for every scope but operator.
type call struct {
	claims grant.Claims
	repo   store.Repo
	// actor is who a registered key made the request for. It is nil for every other credential.
	actor *meta.Actor
	// home is the server that owns the refs of repo, and empty when it is this one.
	home string
	// node is the node whose registered key signed the grant, and empty for every other credential.
	node string
	// visible is what the credential of a route of registerNamed names.
	visible access.Visible
}

func (c call) ownsRefs() error {
	if c.home != "" {
		return &meta.HomeElsewhere{Home: c.home}
	}
	return nil
}

// fromServer reports whether the key of another server signed the grant. Only such a grant has an audience.
func (c call) fromServer() bool { return c.claims.Aud != "" }

type actorKey struct{}

// noteActor records the key that signed r, for the audit row of a write that r makes.
func noteActor(r *http.Request, p identity.Principal) {
	if slot, ok := r.Context().Value(actorKey{}).(*meta.Actor); ok {
		*slot = meta.Actor{Principal: p.Subject, Device: p.Device, Agent: p.Agent, Label: p.Label, Class: meta.KeyClass(p.Class)}
	}
}

type routeScopes struct {
	pattern string
	scopes  []grant.Scope
}

type handlerFunc func(w http.ResponseWriter, r *http.Request, c call) error

// opName names the route of a request for spans: the literal path segments after /v1, led by the method of a write.
func opName(pattern string) string {
	method, path, _ := strings.Cut(pattern, " ")
	var parts []string
	for _, seg := range strings.Split(strings.TrimPrefix(path, "/v1/"), "/") {
		if seg != "vcs" && !strings.HasPrefix(seg, "{") && seg != "" {
			parts = append(parts, seg)
		}
	}
	op := strings.Join(parts, ".")
	if method != http.MethodGet {
		op = strings.ToLower(method) + "." + op
	}
	return op
}

type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (w *statusWriter) WriteHeader(code int) {
	w.status, w.wrote = code, true
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// handle registers fn for pattern. It checks the grant against scopes, then
// for a node grant the workspace fence, runs fn and answers a failure. The
// span and the metrics carry the route, never the grant or a path.
func (s *Server) handle(mux *http.ServeMux, pattern string, fn handlerFunc, scopes ...grant.Scope) {
	authn := s.bearer
	if personReads[pattern] {
		authn = s.readAuthenticate
	}
	if serverRoutes[pattern] != "" {
		authn = s.orServer(authn)
	}
	s.register(mux, pattern, fn, scopes, authn, "")
}

// register is handle with the way that the route reads its credential. A route with a challenge answers a refused
// credential with a WWW-Authenticate header of it.
func (s *Server) register(mux *http.ServeMux, pattern string, fn handlerFunc, scopes []grant.Scope, authn authenticate, challenge string) {
	s.serve(mux, pattern, fn, scopes, authn, challenge, false)
}

var personReads = map[string]bool{
	"GET /v1/vcs/commits/{sha}":                     true,
	"GET /v1/vcs/trees/{sha}":                       true,
	"GET /v1/vcs/commit-walk/{sha}":                 true,
	"GET /v1/vcs/tree-index/{sha}":                  true,
	"GET /v1/vcs/objects/{sha}":                     true,
	"POST /v1/vcs/blobs/batch":                      true,
	"GET /v1/vcs/refs":                              true,
	"GET /v1/vcs/refs/{name...}":                    true,
	"GET /v1/vcs/blobs/{sha}":                       true,
	"POST /v1/vcs/blobs/stream":                     true,
	"POST /v1/vcs/search":                           true,
	"GET /v1/vcs/diff":                              true,
	"GET /v1/vcs/log/{sha}":                         true,
	"POST /v1/vcs/merge-base":                       true,
	"GET /v1/repos/{repo}/files/{commit}/{path...}": true,
	"GET /v1/repos/{repo}/positions/{ref}/{n}":      true,
	"GET /v1/repos/{repo}/commits/{sha}/position":   true,
	"GET /v1/events":                                true,
}

// keyReads are the routes of the store plane that a read grant of a registered key reaches.
var keyReads = map[string]bool{
	"GET /v1/vcs/refs":              true,
	"GET /v1/vcs/refs/{name...}":    true,
	"GET /v1/vcs/commits/{sha}":     true,
	"GET /v1/vcs/commit-walk/{sha}": true,
	"GET /v1/vcs/trees/{sha}":       true,
	"GET /v1/vcs/tree-index/{sha}":  true,
	"GET /v1/vcs/blobs/{sha}":       true,
	"POST /v1/vcs/search":           true,
}

// serverRoutes are the routes that a grant of another server reaches, with the scope that it needs there.
var serverRoutes = map[string]grant.Scope{
	"GET /v1/vcs/refs":              grant.ScopeRead,
	"GET /v1/vcs/refs/{name...}":    grant.ScopeRead,
	"PUT /v1/vcs/refs/{name...}":    grant.ScopeWrite,
	"DELETE /v1/vcs/refs/{name...}": grant.ScopeWrite,
	"PUT /v1/vcs/packs/{pack_id}":   grant.ScopeWrite,
	"POST /v1/vcs/copy":             grant.ScopeRead,
	"GET /v1/vcs/blobs/{sha}":       grant.ScopeRead,
	"PUT /v1/vcs/blobs/{sha}":       grant.ScopeWrite,
	"POST /v1/vcs/home/close":       grant.ScopeWrite,
	"GET /v1/vcs/home/last":         grant.ScopeRead,
	"POST /v1/vcs/home/prove":       grant.ScopeWrite,
	"POST /v1/vcs/home/open":        grant.ScopeWrite,
}

// orServer accepts a grant of another server that next does not accept.
func (s *Server) orServer(next authenticate) authenticate {
	return func(r *http.Request) (grant.Claims, error) {
		c, err := next(r)
		if err == nil || s.deviceKeys == nil || s.audience == "" {
			return c, err
		}
		claims, p, serverErr := s.deviceKeys.ServerClaims(r, s.audience)
		if serverErr != nil {
			return c, err
		}
		noteActor(r, p)
		return claims, nil
	}
}

func (s *Server) readAuthenticate(r *http.Request) (grant.Claims, error) {
	named := r.PathValue("repo")
	if named == "" {
		named = r.URL.Query().Get("repo")
	}
	if c, err := s.bearer(r); err == nil {
		if c.Repo != "" && named != "" && c.Repo != named {
			return grant.Claims{}, errForbidden
		}
		return c, nil
	}
	if named == "" {
		return grant.Claims{}, errUnauthorized
	}
	person := s.personAuth
	if keyReads[r.Pattern] || strings.HasPrefix(r.Pattern, "GET /v1/repos/") {
		person = s.personRepoAuth
	}
	c, err := person.Authenticate(r, named)
	switch {
	case errors.Is(err, access.ErrDenied):
		return grant.Claims{}, errForbidden
	case errors.Is(err, access.ErrUnavailable):
		return grant.Claims{}, err
	case err != nil:
		return grant.Claims{}, errUnauthorized
	}
	// Only a key gives claims with a kid. Its write grant stays one here, so that the scopes of the route refuse it.
	if c.Kid == "" || !keyReads[r.Pattern] {
		c.Scope = grant.ScopeRead
	}
	return c, nil
}

// registerNamed is register for a route that any credential may call and that answers by the repositories that the
// credential names: the claims need not name a repository.
func (s *Server) registerNamed(mux *http.ServeMux, pattern string, fn handlerFunc, scopes []grant.Scope) {
	named := func(w http.ResponseWriter, r *http.Request, c call) error {
		c.visible = *r.Context().Value(visibleKey{}).(*access.Visible)
		return fn(w, r, c)
	}
	s.serve(mux, pattern, named, scopes, func(r *http.Request) (grant.Claims, error) {
		c, v, err := s.namer.Names(r)
		*r.Context().Value(visibleKey{}).(*access.Visible) = v
		return c, err
	}, "", true)
}

// visibleKey is the place in the context of a request for the repositories that its credential names, so that a route
// reads the credential once.
type visibleKey struct{}

func (s *Server) serve(mux *http.ServeMux, pattern string, fn handlerFunc, scopes []grant.Scope, authn authenticate, challenge string, named bool) {
	op := opName(pattern)
	s.routes = append(s.routes, routeScopes{pattern: pattern, scopes: slices.Clone(scopes)})
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ctx := r.Context()
		if remote := (propagation.TraceContext{}).Extract(ctx, propagation.HeaderCarrier(r.Header)); trace.SpanContextFromContext(remote).IsValid() {
			ctx = remote
		}
		ctx, span := tracer.Start(ctx, "vcs.serve."+op, trace.WithAttributes(attribute.String("route", pattern)))
		ctx, stats := store.WithStats(ctx)
		actor := new(meta.Actor)
		ctx = context.WithValue(ctx, actorKey{}, actor)
		if named {
			ctx = context.WithValue(ctx, visibleKey{}, new(access.Visible))
		}
		r = r.WithContext(ctx)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			span.SetAttributes(attribute.Int("http.response.status_code", sw.status), attribute.Float64("slot_wait_ms", float64(stats.SlotWaitNanos.Load())/1e6), attribute.Float64("upload_wait_ms", float64(stats.UploadWaitNanos.Load())/1e6), attribute.Int64("reserved_bytes", stats.Reserved.Load()))
			span.SetAttributes(stats.Attrs()...)
			span.End()
			s.requests.WithLabelValues(pattern, strconv.Itoa(sw.status)).Inc()
			s.latency.WithLabelValues(pattern).Observe(time.Since(start).Seconds())
		}()
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				s.logger.ErrorContext(r.Context(), "handler panic", "route", pattern, "panic", fmt.Sprint(rec), "stack", string(debug.Stack()))
				if !sw.wrote {
					s.writeError(sw, api.CodeInternal, "internal error", nil)
				}
			}
		}()
		c, err := s.auth(r, authn, scopes, challenge == "", named)
		if err == nil && actor.Device != "" && c.node == "" {
			c.actor = actor
		} else if err == nil && c.claims.OnBehalf != nil {
			c.actor = s.onBehalf(ctx, c.claims.OnBehalf)
		} else if err == nil && c.claims.Kid == "" && c.claims.Subject != "" {
			c.actor = &meta.Actor{Principal: c.claims.Subject}
		}
		if err == nil {
			err = fn(sw, r.WithContext(context.WithValue(ctx, callerKey{}, callerOf(c.claims, actor))), c)
		}
		if err != nil {
			if c.claims.Scope == grant.ScopeNode && errors.Is(err, meta.ErrRepoDeleted) {
				err = errUnauthorized
			}
			if challenge != "" && errors.Is(err, errUnauthorized) {
				sw.Header().Set("WWW-Authenticate", challenge)
			}
			var elsewhere *meta.HomeElsewhere
			if challenge != "" && errors.As(err, &elsewhere) {
				http.Error(sw, elsewhereMessage(elsewhere), api.CodeHomeElsewhere.Status())
				return
			}
			s.writeErr(sw, r, err)
		}
	})
}

// authenticate turns the credential of a request into claims.
type authenticate func(r *http.Request) (grant.Claims, error)

func (s *Server) auth(r *http.Request, authn authenticate, scopes []grant.Scope, checkRepo, named bool) (call, error) {
	claims, err := authn(r)
	if errors.Is(err, errForbidden) || errors.Is(err, access.ErrUnavailable) {
		return call{}, err
	}
	if err != nil {
		return call{}, errUnauthorized
	}
	c := call{claims: claims}
	if signer, ok := r.Context().Value(actorKey{}).(*meta.Actor); ok && signer.Class == meta.KeyNode {
		c.node = signer.Principal
	}
	if c.fromServer() && serverRoutes[r.Pattern] != claims.Scope || !c.fromServer() && !slices.Contains(scopes, claims.Scope) {
		return call{}, errWrongScope
	}
	if claims.Scope == grant.ScopeOperator || claims.Scope == grant.ScopeNodeKey || named && claims.Scope != grant.ScopeNode {
		return c, nil
	}
	if c.repo, err = store.ParseRepo(claims.Repo); err != nil {
		return call{}, errUnauthorized
	}
	if claims.Scope == grant.ScopeNode && (r.Pattern == bindRoute || s.noLive[r.Pattern] && c.node == "") {
		return c, nil
	}
	if claims.Scope != grant.ScopeNode {
		if checkRepo && c.repo.Prefix == repos.Prefix {
			row, err := s.index.Repo(r.Context(), c.repo.Path)
			if err != nil {
				if errors.Is(err, meta.ErrRepoDeleted) {
					s.evictDeleted(c.repo)
				}
				return call{}, err
			}
			c.home = row.Home
		}
		return c, nil
	}
	start := time.Now()
	fence, err := s.fenced(c).Live(r.Context(), claims.WS, claims.Epoch, claims.Repo)
	trace.SpanFromContext(r.Context()).SetAttributes(attribute.Int64("live_us", time.Since(start).Microseconds()))
	if errors.Is(err, meta.ErrRepoDeleted) {
		s.confirmDeleted(r.Context(), c.repo)
	}
	if err == nil {
		s.countNode(c, fence)
	}
	return c, authError(err)
}

// reserve takes bytes of the memory budget and adds the wait to the stats of the request.
func (s *Server) reserve(r *http.Request, bytes int64) (func(), error) {
	return s.reserveIn(r.Context(), r, laneSmall, bytes)
}

// reserveIn is reserve in the line l, under the deadline of ctx.
func (s *Server) reserveIn(ctx context.Context, r *http.Request, l lane, bytes int64) (func(), error) {
	start := time.Now()
	wait, cancel := ctx, func() {}
	if !waitsForever[r.Pattern] {
		wait, cancel = clock.WithTimeout(ctx, s.clock, s.limits.MemoryWait, "memory")
	}
	defer cancel()
	var release func()
	leave, err := s.memory.enter(wait, callerIn(r.Context()), l, bytes)
	if err == nil {
		if release, err = s.objects.Reserve(wait, bytes); err != nil {
			leave()
		}
	}
	stats := store.StatsFrom(r.Context())
	stats.AddSlotWait(time.Since(start))
	if err != nil && ctx.Err() == nil {
		return nil, errMemoryBusy
	}
	if err != nil {
		return nil, err
	}
	stats.Reserve(bytes)
	return func() { release(); leave() }, nil
}

// waitsForever are the routes whose clients set no time limit and do not repeat a request that the server refuses as
// busy, so a limit of the wait for memory would fail what only waited.
var waitsForever = map[string]bool{"POST /git/{path...}": true, "PUT /v1/vcs/blobs/{sha}": true, "GET /v1/vcs/blobs/{sha}": true}

func callerIn(ctx context.Context) string {
	caller, _ := ctx.Value(callerKey{}).(string)
	return caller
}

// tryReserve adds bytes to the held bytes of the request of ctx when they are free now, in its share and in the budget.
func (s *Server) tryReserve(ctx context.Context, held, bytes int64) (func(), bool) {
	leave, ok := s.memory.tryGrow(callerIn(ctx), held, bytes)
	if !ok {
		return nil, false
	}
	release, ok := s.objects.TryReserve(bytes)
	if !ok {
		leave()
		return nil, false
	}
	return func() { release(); leave() }, true
}

// holdIn reserves bytes in the line l, as reserveIn does, and grows as holding does.
func (s *Server) holdIn(r *http.Request, l lane, bytes int64) (*reservation, error) {
	take := func(n int64) (func(), error) { return s.reserveIn(r.Context(), r, l, n) }
	release, err := take(bytes)
	return &reservation{take: take, held: bytes, release: release}, err
}

// reservation is a hold on the memory budget that grows with its request.
type reservation struct {
	take func(bytes int64) (func(), error)
	// try adds more bytes to held ones without a wait. It is set by holding.
	try     func(held, more int64) (func(), bool)
	held    int64
	release func()
}

// grow swaps the hold for one of need bytes when need is larger. It never holds the old one while it waits for the
// new one.
func (r *reservation) grow(need int64) error {
	if need <= r.held {
		return nil
	}
	r.drop()
	rel, err := r.take(need)
	if err != nil {
		return err
	}
	r.release, r.held = rel, need
	return nil
}

// tryGrow is grow for memory that is free now. It keeps the hold when there is none.
func (r *reservation) tryGrow(need int64) bool {
	if need <= r.held {
		return true
	}
	more, ok := r.try(r.held, need-r.held)
	if !ok {
		return false
	}
	release := r.release
	r.release, r.held = func() { more(); release() }, need
	return true
}

func (r *reservation) drop() {
	if r.release != nil {
		r.release()
	}
	r.release, r.held = nil, 0
}

func (s *Server) holding(r *http.Request, held int64, release func()) *reservation {
	return &reservation{
		take: func(n int64) (func(), error) { return s.reserve(r, n) },
		try:  func(held, more int64) (func(), bool) { return s.tryReserve(r.Context(), held, more) },
		held: held, release: release,
	}
}
