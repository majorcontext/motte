package ctl

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/otlpwire"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const defaultMaxLine = 64 << 20

// Token is the opaque change token of a workspace. A consumer compares the text for equality.
type Token interface {
	String(boot string) string
}

// Workspace is the part of the protocol that the lower layer answers: the change token, the dirty set and the changes
// of the upper directory against the base tree.
type Workspace interface {
	BaseTree() string
	Token(skip []string) (Token, error)
	Dirty(ctx context.Context, skip []string) ([]DirtyEntry, Token, error)
	Changes(ctx context.Context) ([]ChangeEntry, Token, error)
	Stats() Stats
}

// MergedView marks a Workspace that a merged-view daemon serves. Such a daemon answers spans with unknown_op even when
// it has a relay, so that its client exports its spans itself.
type MergedView interface{ MergedView() }

type LayerPacker interface {
	PackDeclared(ctx context.Context, index *int) ([]string, error)
	State(ctx context.Context, key string) layers.State
	Mounts() []layers.MountInfo
}

// History is the recent history that the node holds for the repository of the workspace. Walk answers only when it
// holds every commit that the answer needs.
type History interface {
	Object(sha gitpack.SHA) (gitpack.Type, []byte, bool)
	Walk(commit gitpack.SHA, limit int) ([]gitpack.Object, bool)
}

type SpanSink interface {
	Enqueue(body []byte, count int)
}

const maxSpansBody = 1 << 20

// Server serves the control protocol of one workspace.
type Server struct {
	Store     store.Store
	Cache     *store.Cache
	Workspace Workspace
	// MaxLine is the longest request line in bytes. Zero is 64 MiB. A longer line gets a line_too_long answer, and
	// the connection stays open.
	MaxLine int
	// Epoch is the claim epoch of the mount. Without it the daemon answers rebind with unknown_op.
	Epoch *Epoch
	// AllowRebind, when set, decides whether the mount may move to epoch with the grant of the request, which is empty
	// when the request has none. An error refuses the rebind.
	AllowRebind func(grant string, epoch uint64) error
	// Layers packs workspace layers. Without it the daemon answers layerpack and layerstate with unknown_op. A running
	// server takes its service from SetLayers.
	Layers LayerPacker
	ID     string
	// BeforeClose runs once Serve is about to close its listener, for any end of Serve, including a failed accept, and
	// before the close. A caller that publishes the listener by a rename stops the rename here.
	BeforeClose func()

	// Spans, when set, relays the trace requests of the client. Without it the daemon answers spans with unknown_op.
	Spans SpanSink

	// History, when set, answers get, getbatch and walk from the packs of the node before the store. Set it before
	// Serve; a running server takes a new one only through SetHistory.
	History History
	histMu  sync.RWMutex

	layersMu sync.RWMutex

	instanceOnce sync.Once
	instance     string

	opHeads      opHeadsCache
	known        objectCache
	ops          opBuffer
	opWalks      atomic.Int32
	opReads      sync.WaitGroup
	knownPresent presence
	// large names the blobs over gitpack.MaxObjectBytes that the store has shown to hold: it refused one as too large or
	// took its upload. A file of the node cache is no such proof, because the repositories of the node share the cache.
	large  presence
	flight singleflight.Group

	mu    sync.Mutex
	conns map[net.Conn]time.Time

	paused     bool
	serving    bool
	parkedNow  bool
	changed    chan struct{}
	resume     chan struct{}
	acceptor   interface{ SetDeadline(time.Time) error }
	stopping   bool
	hooks      hooks
	drainWaits int
	closeWaits int
}

// Serve answers the protocol on l until ctx ends. It then closes every open connection and returns after the
// handlers have ended.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		if s.BeforeClose != nil {
			s.BeforeClose()
		}
		_ = l.Close()
	}()
	defer func() {
		cancel()
		s.mu.Lock()
		s.serving = false
		s.notifyLocked()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		s.waitFor(context.Background(), nil, func() bool { return len(s.conns) == 0 })
	}()
	s.mu.Lock()
	s.hooks.init()
	s.serving = true
	s.mu.Unlock()
	s.register(l)
	var retry time.Duration
	var lastLog time.Time
	for {
		s.waitFor(ctx, nil, func() bool { return len(s.conns) < maxConnections || s.paused && s.stopping })
		if ctx.Err() != nil {
			return nil
		}
		if s.acceptStopped() {
			if !s.parked(ctx) {
				return nil
			}
			continue
		}
		c, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				if s.parked(ctx) {
					continue
				}
				return nil
			}
			if e, ok := err.(interface{ Temporary() bool }); ok && e.Temporary() {
				if retry == 0 {
					retry = 5 * time.Millisecond
				} else {
					retry = min(2*retry, time.Second)
				}
				if now := time.Now(); lastLog.IsZero() || now.Sub(lastLog) >= time.Minute {
					slog.Warn("ctl.accept_retry", "error", err)
					lastLog = now
				}
				if !s.waitRetry(ctx, retry) {
					return nil
				}
				continue
			}
			return err
		}
		retry = 0
		s.hooks.afterAccept()
		s.mu.Lock()
		if s.conns == nil {
			s.conns = map[net.Conn]time.Time{}
		}
		s.conns[c] = time.Time{}
		if s.paused {
			_ = c.SetReadDeadline(past)
		}
		s.mu.Unlock()
		go s.serveConn(ctx, c)
	}
}

func (s *Server) serveConn(ctx context.Context, c net.Conn) {
	defer func() {
		s.waitParked(ctx)
		_ = c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.notifyLocked()
		s.mu.Unlock()
	}()
	state := &conn{}
	defer state.close()
	if !unfinishedLines.take(readBufferBytes) {
		return
	}
	defer unfinishedLines.used.Add(-readBufferBytes)
	rd := bufio.NewReaderSize(c, readBufferBytes)
	enc := json.NewEncoder(c)
	max := s.MaxLine
	if max <= 0 {
		max = defaultMaxLine
	}
	for {
		if _, err := rd.Peek(1); err != nil {
			return
		}
		s.lineDeadline(c, time.Now().Add(lineTimeout))
		line, tooLong, err := readLine(rd, max)
		s.lineDeadline(c, time.Time{})
		if err != nil {
			return
		}
		s.hooks.afterRead()
		if s.isPaused() {
			return
		}
		var ans any
		var rq request
		switch {
		case tooLong:
			ans = newFailure(CodeLineTooLong, "ctl: the request line is longer than the limit")
		case json.Unmarshal(line, &rq) != nil:
			ans = invalid("ctl: the request is not a JSON object")
		case rq.Op == "readblob" || rq.Op == "blobclose" || rq.Op == "trees" || rq.Op == "drain" || rq.Op == "swapref" && rq.Wait:
			hctx, stop := untilHangup(ctx, c)
			ans = s.handle(hctx, state, rq)
			stop()
		default:
			ans = s.handle(ctx, state, rq)
		}
		err = enc.Encode(ans)
		if r, ok := ans.(treesAnswer); ok {
			r.release()
		}
		if err != nil || s.isPaused() {
			return
		}
	}
}

// Instance is the logical instance that whoami reports. It is drawn at the first call unless SetInstance came first.
func (s *Server) Instance() string { return s.instanceID() }

// SetInstance gives the server the instance of the server that it replaces, so that a client that bound it keeps
// talking to the same logical daemon after a handoff. It reports whether the server now has that instance: it does not
// after the first call of Instance drew another one.
func (s *Server) SetInstance(id string) bool {
	s.instanceOnce.Do(func() { s.instance = id })
	return s.instance == id
}

func (s *Server) instanceID() string {
	s.instanceOnce.Do(func() {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(err)
		}
		s.instance = hex.EncodeToString(b[:])
	})
	return s.instance
}

func (s *Server) epoch() uint64 {
	if s.Epoch == nil {
		return 0
	}
	return s.Epoch.Load()
}

func (s *Server) tokenAnswer(tok Token) tokenAnswer {
	a := tokenAnswer{Boot: bootID, Token: tok.String(bootID), BaseTree: s.Workspace.BaseTree()}
	if c, ok := tok.(interface{ UpperEntries() int64 }); ok {
		n := c.UpperEntries()
		a.UpperEntries = &n
	}
	return a
}

type sinceDirtier interface {
	DirtySince(ctx context.Context, skip []string, same func(Token) bool) ([]DirtyEntry, Token, bool, error)
}

const maxSince = 256

func (s *Server) dirty(ctx context.Context, rq request) any {
	if f := checkSkip(rq.Skip); f != nil {
		return f
	}
	if len(rq.Since) > maxSince {
		return invalid("since is longer than %d bytes", maxSince)
	}
	var same func(Token) bool
	if rq.Since != "" {
		same = func(t Token) bool { return t.String(bootID) == rq.Since }
	}
	var es []DirtyEntry
	var tok Token
	var unchanged bool
	var err error
	if d, ok := s.Workspace.(sinceDirtier); ok {
		es, tok, unchanged, err = d.DirtySince(ctx, rq.Skip, same)
	} else {
		if same != nil {
			if tok, err = s.Workspace.Token(rq.Skip); err == nil && same(tok) {
				return dirtyAnswer{s.tokenAnswer(tok), []DirtyEntry{}, true}
			}
		}
		if err == nil {
			es, tok, err = s.Workspace.Dirty(ctx, rq.Skip)
		}
	}
	if err != nil {
		return internal(err)
	}
	return dirtyAnswer{s.tokenAnswer(tok), nonNil(es), unchanged}
}

func (s *Server) ObserveRefusal(code api.Code) {
	switch code {
	case api.CodeClaimLost, api.CodeRepoDeleted, api.CodeWorkspaceDeleted, api.CodeRepoForbidden, api.CodeUnauthorized:
		s.knownPresent.clear()
		s.large.clear()
		s.ops.clear()
	}
}

// callStatser is an optional part of Workspace: the recorder of the calls that the workspace reports in its
// vfs.stats record.
type callStatser interface{ CallStats() *tel.CallStats }

// handle serves one request, counts it by op, and returns the answer to encode. The store calls that the request
// makes count under the recorder of the workspace too.
func (s *Server) handle(ctx context.Context, c *conn, rq request) any {
	ans := s.handleCounted(ctx, c, rq)
	if f, ok := ans.(failure); ok {
		if f.Code == CodeClaimLost {
			s.opHeads.drop()
		}
	}
	return ans
}

func (s *Server) handleCounted(ctx context.Context, c *conn, rq request) any {
	cs, _ := s.Workspace.(callStatser)
	if cs == nil || cs.CallStats() == nil {
		return s.dispatch(ctx, c, rq)
	}
	calls := cs.CallStats()
	kind := rq.Op
	if !knownOps[kind] {
		kind = "unknown"
	}
	defer calls.Begin("ctl_" + kind)()
	return s.dispatch(tel.WithCalls(ctx, calls), c, rq)
}

var knownOps = map[string]bool{
	"token": true, "dirty": true, "changes": true, "stats": true, "getbatch": true, "get": true, "put": true,
	"putbatch": true, "opheads": true, "refs": true, "swapref": true, "putop": true, "getop": true, "has": true,
	"workspace": true, "readblob": true, "blobopen": true, "blobappend": true, "blobclose": true, "rebind": true,
	"layerpack": true, "layerstate": true, "walk": true, "trees": true, "layermounts": true, "whoami": true, "spans": true, "commitsmall": true, "drain": true,
}

func (s *Server) dispatch(ctx context.Context, c *conn, rq request) any {
	ctx = tel.WithTraceparent(ctx, rq.Traceparent)
	switch rq.Op {
	case "token":
		if f := checkSkip(rq.Skip); f != nil {
			return f
		}
		tok, err := s.Workspace.Token(rq.Skip)
		if err != nil {
			return internal(err)
		}
		return s.tokenAnswer(tok)
	case "dirty":
		return s.dirty(ctx, rq)
	case "changes":
		cs, tok, err := s.Workspace.Changes(ctx)
		if err != nil {
			return internal(err)
		}
		return changesAnswer{s.tokenAnswer(tok), nonNil(cs)}
	case "whoami":
		if s.ID != "" {
			return whoamiAnswer{Workspace: s.ID, Instance: s.instanceID(), Epoch: s.epoch()}
		}
	case "stats":
		return s.Workspace.Stats()
	case "getbatch":
		return s.getBlobs(ctx, rq.SHAs, rq.MaxSize)
	case "get", "put", "putbatch":
		return s.objects(ctx, rq)
	case "readblob":
		if _, ok := s.Store.(store.HasStore); ok {
			return s.readBlob(ctx, rq)
		}
	case "blobopen":
		if _, ok := s.Store.(store.BlobPutter); ok {
			return s.blobOpen(c, rq)
		}
	case "blobappend":
		return s.blobAppend(c, rq)
	case "blobclose":
		return s.blobClose(ctx, c, rq)
	case "rebind":
		if s.Epoch != nil {
			ans := s.rebind(rq)
			s.opHeads.drop()
			s.ops.clear()
			return ans
		}
	case "opheads":
		if st, ok := s.Store.(store.OpHeadsStore); ok {
			return s.opHeads.serve(ctx, st, s.epoch(), rq)
		}
	case "commitsmall":
		if st, ok := s.Store.(store.SmallCommitter); ok {
			return s.commitSmall(ctx, st, rq)
		}
	case "drain":
		if st, ok := s.Store.(store.SmallDrainer); ok {
			return s.drainSmall(ctx, st)
		}
	case "refs", "swapref":
		if st, ok := s.Store.(store.RefStore); ok {
			return serveRefs(ctx, st, rq)
		}
	case "putop", "getop":
		if st, ok := s.Store.(store.OpObjectStore); ok {
			if rq.Op == "getop" {
				return s.getOp(ctx, st, rq)
			}
			return serveOp(ctx, st, rq)
		}
	case "trees":
		return s.trees(ctx, rq)
	case "walk":
		if w, ok := s.Store.(store.CommitWalker); ok {
			return s.walk(ctx, w, rq)
		}
	case "layerpack", "layerstate", "layermounts":
		if l := s.layerService(); l != nil {
			return serveLayers(ctx, l, rq)
		}
	case "spans":
		if _, merged := s.Workspace.(MergedView); s.Spans != nil && !merged {
			return s.spans(rq)
		}
	case "has":
		if _, ok := s.Store.(store.HasStore); ok {
			return s.has(ctx, rq.SHAs)
		}
	case "workspace":
		if st, ok := s.Store.(store.WorkspaceStore); ok {
			return serveWorkspace(ctx, st, rq)
		}
	}
	return newFailure(CodeUnknownOp, "unknown op")
}

// SetLayers gives a running server its layer service.
func (s *Server) SetLayers(l LayerPacker) {
	s.layersMu.Lock()
	s.Layers = l
	s.layersMu.Unlock()
}

func (s *Server) layerService() LayerPacker {
	s.layersMu.RLock()
	defer s.layersMu.RUnlock()
	return s.Layers
}

const maxSkip = 256

// checkSkip refuses a skip list that names anything but a clean relative path, so a path never reaches the scan
// in another form than the scan itself builds.
func checkSkip(skip []string) any {
	if len(skip) > maxSkip {
		return invalid("skip names more than %d paths", maxSkip)
	}
	for _, p := range skip {
		if p == "" || p == "." || path.Clean(p) != p || path.IsAbs(p) || p == ".." || strings.HasPrefix(p, "../") {
			return invalid("skip path %q is not a clean relative path", p)
		}
	}
	return nil
}

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func (s *Server) spans(rq request) any {
	if len(rq.Data) > base64.StdEncoding.EncodedLen(maxSpansBody) {
		return invalid("spans needs a base64 body of 1 byte to 1 MiB and a count of 1 or more")
	}
	body, err := base64.StdEncoding.DecodeString(rq.Data)
	spans, ok := otlpwire.SpanCount(body)
	if err != nil || len(body) > maxSpansBody || rq.Count < 1 || rq.Count > spans || !ok {
		return invalid("spans needs a base64 body of 1 byte to 1 MiB and a count of 1 or more")
	}
	s.Spans.Enqueue(body, rq.Count)
	return spansAnswer{true}
}

// SetHistory gives a running server its history, which a host opens after it served without one.
func (s *Server) SetHistory(h History) {
	s.histMu.Lock()
	s.History = h
	s.histMu.Unlock()
}

func (s *Server) history() History {
	s.histMu.RLock()
	defer s.histMu.RUnlock()
	return s.History
}
