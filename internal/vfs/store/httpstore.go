package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/tel"
	volattr "go.majorcontext.com/motte/volume"
)

// ErrGrantRefused is the store answer 403 to a grant: the store holds no read of the repo for the grant, and no
// retry of the call passes.
var ErrGrantRefused = errors.New(volattr.GrantRefused)

// streamIdle is the longest that a blob stream may send nothing before the call fails.
const streamIdle = 30 * time.Second

// ErrBlobStalled is the failure of a blob body that sent nothing for streamIdle.
var ErrBlobStalled = errors.New("vfs: the blob stream stalled")

// ErrNoBlobStream is the answer of a store that has no blob stream route, as an older service.
var ErrNoBlobStream = errors.New("vfs: the store has no blob stream")

// ErrPackTooLarge is the store refusing a pack for its size, or for the work that verifying it takes.
var ErrPackTooLarge = errors.New("vfs: the store refuses the pack as too large")

const (
	maxPutBytes   = 32 << 20
	maxPutObjects = 100000 // the object limit of POST /v1/vcs/objects
)

// HTTPStore reads and writes the version control store through client.Client and adds the spans of the daemon.
type HTTPStore struct {
	BaseURL string
	// Grant returns the bearer grant of each call. A caller whose mount outlives one grant returns a fresh one.
	// A grant that fails fails the call.
	Grant  client.GrantFunc
	Client *http.Client
	// Headers are added to every request that lacks them.
	Headers http.Header
	// Tel carries the correlation attributes and the logger of the spans and records the client writes.
	Tel tel.Telemetry

	once   sync.Once
	cl     *client.Client
	stream *client.Client
	idle   *client.Client
	hist   *client.Client
	calls  atomic.Int64
	refuse atomic.Pointer[func(api.Code)]
}

// OnRefusal sets the function that sees the code of each error that the store answers with, once for each answer, whether
// the answer is a status or an error frame of a stream, and before its caller sees it.
func (s *HTTPStore) OnRefusal(fn func(api.Code)) {
	if fn == nil {
		s.refuse.Store(nil)
		return
	}
	s.refuse.Store(&fn)
}

func (s *HTTPStore) seen(e *client.Error) {
	if fn := s.refuse.Load(); fn != nil {
		(*fn)(e.Code)
	}
}

// Calls is the number of store requests made so far.
func (s *HTTPStore) Calls() int64 { return s.calls.Load() }

type countingTransport struct {
	rt http.RoundTripper
	n  *atomic.Int64
}

type callKey struct{}

// RoundTrip counts the request and, for a request made under begin, records the status and the bytes of the answer on
// the call.
func (c countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	resp, err := c.rt.RoundTrip(r)
	cl, _ := r.Context().Value(callKey{}).(*call)
	if cl == nil || err != nil {
		return resp, err
	}
	cl.status.Store(int64(resp.StatusCode))
	cl.out.Store(max(r.ContentLength, 0))
	resp.Body = &countedBody{ReadCloser: resp.Body, n: &cl.in}
	return resp, nil
}

type countedBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

// c returns the client. The http.Client timeout bounds a call, so the per-call budget of the client is off.
func (s *HTTPStore) c() *client.Client {
	s.once.Do(func() {
		hc := http.Client{}
		if s.Client != nil {
			hc = *s.Client
		}
		if hc.Transport == nil {
			hc.Transport = http.DefaultTransport
		}
		if len(s.Headers) > 0 {
			hc.Transport = headerTransport{hc.Transport, s.Headers}
		}
		hc.Transport = countingTransport{hc.Transport, &s.calls}
		s.cl = client.New(s.BaseURL, s.Grant, client.WithHTTPClient(&hc), client.WithBudget(0), client.WithErrorObserver(s.seen))
		// A transfer of a large blob takes as long as its size, so no timeout of the client covers it: the context
		// of the call bounds it, and OpenBlob cuts a wait of streamIdle for headers or bytes.
		stream := hc
		stream.Timeout = 0
		s.stream = client.New(s.BaseURL, s.Grant, client.WithHTTPClient(&stream), client.WithBudget(0), client.WithErrorObserver(s.seen))
		s.idle = client.New(s.BaseURL, s.Grant, client.WithHTTPClient(&stream), client.WithBudget(streamIdle), client.WithErrorObserver(s.seen))
		s.hist = client.New(s.BaseURL, s.Grant, client.WithHTTPClient(&stream), client.WithErrorObserver(s.seen))
	})
	return s.cl
}

// blobs is the client of the transfers of large blobs: it has no timeout of its own.
func (s *HTTPStore) blobs() *client.Client {
	s.c()
	return s.stream
}

// call is the span of one store request.
type call struct {
	s       *HTTPStore
	span    trace.Span
	route   string
	started time.Time
	// done counts the request in the recorder of the control call that made it, if any.
	done func()
	// status, in and out are set by the transport: the HTTP status, and the bytes of the answer and of the request.
	status, in, out atomic.Int64
}

// begin starts the span of a request to route and, when a FUSE operation waits on it, links the two.
func (s *HTTPStore) begin(ctx context.Context, name, route string) (context.Context, *call) {
	ctx, span := s.Tel.Start(ctx, name, attribute.String("http.route", route), attribute.String("tier", "store"))
	cl := &call{s: s, span: span, route: route, started: time.Now()}
	cl.done = tel.CallsFrom(ctx).Begin("store_" + strings.ReplaceAll(strings.TrimPrefix(name, "vcs.client."), ".", "_"))
	return context.WithValue(ctx, callKey{}, cl), cl
}

// end closes the span with the figures of the request, logs a failure once and returns err, with a refused grant
// marked as ErrGrantRefused.
func (c *call) end(ctx context.Context, objects int, err error) error {
	c.done()
	status := int(c.status.Load())
	c.span.SetAttributes(attribute.Int("objects", objects), attribute.Int64("bytes_in", c.in.Load()), attribute.Int64("bytes_out", c.out.Load()),
		attribute.Int("http.response.status_code", status), attribute.Int("retries", 0))
	if ot := tel.OpTraceFrom(ctx); ot != nil {
		ot.AddStore(c.span.SpanContext(), time.Since(c.started))
	}
	if errors.Is(err, client.ErrRepoForbidden) {
		err = fmt.Errorf("%w: %w", ErrGrantRefused, err)
	}
	if err != nil {
		c.s.Tel.LogError(ctx, "vcs.client.error", err, slog.String("route", c.route), slog.Int("http_status", status))
	}
	tel.Finish(c.span, err)
	return err
}

func (s *HTTPStore) Commit(ctx context.Context, sha gitpack.SHA) (gitpack.SHA, time.Time, error) {
	ctx, cl := s.begin(ctx, "vcs.client.commit.get", "/v1/vcs/commits/{sha}")
	c, err := s.c().Commit(ctx, sha.String())
	if err = cl.end(ctx, 1, err); err != nil {
		return gitpack.SHA{}, time.Time{}, err
	}
	tree, err := gitpack.ParseSHA(c.Tree)
	if err != nil {
		return gitpack.SHA{}, time.Time{}, err
	}
	when, err := time.Parse(time.RFC3339, c.Time)
	return tree, when, err
}

func (s *HTTPStore) TreeBulk(ctx context.Context, sha gitpack.SHA, maxEntries int) ([]*Tree, error) {
	ctx, cl := s.begin(ctx, "vcs.client.trees.bulk", "/v1/vcs/trees/{sha}")
	out, err := s.c().Trees(ctx, sha.String(), maxEntries)
	entries := 0
	for _, t := range out.Trees {
		entries += len(t.Entries)
	}
	cl.span.SetAttributes(attribute.Int("trees", len(out.Trees)), attribute.Int("max_entries", maxEntries))
	if err = cl.end(ctx, entries, err); err != nil {
		return nil, err
	}
	trees := make([]*Tree, 0, len(out.Trees))
	for _, vt := range out.Trees {
		t, err := decodeTree(vt)
		if err != nil {
			return nil, err
		}
		trees = append(trees, t)
	}
	return trees, nil
}

// TreeIndex reads the index of the tree as one object and checks it against the tree: every tree id in it must be
// the hash of its entries, and the root the one that is asked for. Any failure leaves the caller to read the trees in
// bulk. An index with more than maxEntries entries is refused for that reason too.
func (s *HTTPStore) TreeIndex(ctx context.Context, root gitpack.SHA, maxEntries int) ([]*Tree, error) {
	ctx, cl := s.begin(ctx, "vcs.client.tree_index", "/v1/vcs/tree-index/{sha}")
	b, err := s.c().TreeIndex(ctx, root.String(), treeindex.MaxObject)
	cl.in.Add(int64(len(b)))
	var out []*Tree
	entries := 0
	if err == nil {
		var ix *treeindex.Index
		if ix, err = treeindex.Open(b); err == nil {
			var ts []treeindex.Tree
			if ts, err = ix.Trees(root, nil); err == nil {
				for _, t := range ts {
					es := make([]Entry, len(t.Entries))
					for i, e := range t.Entries {
						es[i] = Entry{Name: e.Name, Mode: e.Mode, SHA: e.ID, Size: e.Size}
					}
					entries += len(es)
					out = append(out, NewTree(t.ID, es))
				}
				if entries > maxEntries {
					out, err = nil, treeindex.ErrTooBig
				}
			}
		}
	}
	cl.span.SetAttributes(attribute.Int("trees", len(out)), attribute.String("outcome", indexOutcome(err)), attribute.Int("bytes", len(b)), attribute.Int("entries", entries), attribute.Float64("duration_ms", float64(time.Since(cl.started))/1e6))
	if err != nil {
		cl.span.AddEvent("exception", trace.WithAttributes(attribute.String("exception.type", fmt.Sprintf("%T", err))))
	}
	if err = cl.end(ctx, entries, err); err != nil {
		return nil, err
	}
	return out, nil
}

func indexOutcome(err error) string {
	var ce *client.Error
	switch {
	case err == nil:
		return "index"
	case errors.Is(err, treeindex.ErrTooBig), errors.Is(err, client.ErrObjectTooLarge):
		return "fallback_too_big"
	case errors.Is(err, treeindex.ErrCorrupt), errors.Is(err, treeindex.ErrVersion):
		return "fallback_invalid"
	case errors.As(err, &ce) && (ce.Status == http.StatusNotFound || ce.Status == http.StatusMethodNotAllowed):
		return "fallback_absent"
	}
	return "fallback_error"
}

func decodeTree(vt api.Tree) (*Tree, error) {
	sha, err := gitpack.ParseSHA(vt.SHA)
	if err != nil {
		return nil, err
	}
	es := make([]Entry, len(vt.Entries))
	seen := make(map[string]struct{}, len(vt.Entries))
	for i, ve := range vt.Entries {
		name, err := base64.StdEncoding.DecodeString(ve.Name)
		if err != nil {
			return nil, err
		}
		if !validName(name) {
			return nil, fmt.Errorf("vfs: tree %s holds the entry name %q", vt.SHA, name)
		}
		if _, dup := seen[string(name)]; dup {
			return nil, fmt.Errorf("vfs: tree %s holds the duplicate entry name %q", vt.SHA, name)
		}
		seen[string(name)] = struct{}{}
		mode, err := strconv.ParseUint(ve.Mode, 8, 32)
		if err != nil {
			return nil, err
		}
		es[i] = Entry{Name: string(name), Mode: uint32(mode), Size: ve.Size}
		if es[i].SHA, err = gitpack.ParseSHA(ve.SHA); err != nil {
			return nil, err
		}
	}
	return NewTree(sha, es), nil
}

func shaTexts(shas []gitpack.SHA) []string {
	out := make([]string, len(shas))
	for i, h := range shas {
		out[i] = h.String()
	}
	return out
}

func (s *HTTPStore) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	ctx, cl := s.begin(ctx, "vcs.client.blobs.batch", "/v1/vcs/blobs/batch")
	blobs, err := s.c().Blobs(ctx, shaTexts(shas))
	if err == nil && len(blobs) != len(shas) {
		err = fmt.Errorf("vfs: store returned %d blobs for %d names", len(blobs), len(shas))
	}
	if err = cl.end(ctx, len(shas), err); err != nil {
		return nil, err
	}
	return blobs, nil
}

// StreamBlobs reads the blobs of shas through the blob stream and calls fn with each blob as it arrives. A store that
// does not have the route answers ErrNoBlobStream: an older service answers 405 to a POST on this path, which its
// route of a blob matches with other methods, and an unknown path 404 with the text of the status, while every other
// not found has its own text.
func (s *HTTPStore) StreamBlobs(ctx context.Context, shas []gitpack.SHA, fn func(sha gitpack.SHA, data []byte) error) error {
	ctx, cl := s.begin(ctx, "vcs.client.blobs.stream", "/v1/vcs/blobs/stream")
	n := 0
	s.c()
	err := s.idle.BlobStream(ctx, shaTexts(shas), func(sha string, data []byte) error {
		h, err := gitpack.ParseSHA(sha)
		if err != nil {
			return err
		}
		n++
		return fn(h, data)
	})
	var ce *client.Error
	if errors.As(err, &ce) && (ce.Status == http.StatusMethodNotAllowed || ce.Status == http.StatusNotFound && ce.Message == http.StatusText(http.StatusNotFound)) {
		err = ErrNoBlobStream
	}
	return cl.end(ctx, n, err)
}

// Has reports which of shas the store holds.
func (s *HTTPStore) Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	ctx, cl := s.begin(ctx, "vcs.client.objects.has", "/v1/vcs/objects/has")
	present, err := s.c().Has(ctx, shaTexts(shas))
	if err == nil && len(present) != len(shas) {
		err = fmt.Errorf("vfs: store answered %d presences for %d names", len(present), len(shas))
	}
	if err = cl.end(ctx, len(shas), err); err != nil {
		return nil, err
	}
	return present, nil
}

// Object reads one object of any type.
func (s *HTTPStore) Object(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	ctx, cl := s.begin(ctx, "vcs.client.object.get", "/v1/vcs/objects/{sha}")
	o, err := s.c().Object(ctx, sha.String())
	if err = cl.end(ctx, 1, err); err != nil {
		return 0, nil, err
	}
	t := gitpack.ParseType(o.Type)
	if t == 0 {
		return 0, nil, fmt.Errorf("vfs: store returned object type %q", o.Type)
	}
	return t, o.Data, nil
}

// CommitWalk reads the commit sha and its ancestors in one request.
func (s *HTTPStore) CommitWalk(ctx context.Context, sha gitpack.SHA, limit int) ([]gitpack.Object, error) {
	ctx, cl := s.begin(ctx, "vcs.client.commit.walk", "/v1/vcs/commit-walk/{sha}")
	raw, err := s.c().CommitWalk(ctx, sha.String(), limit)
	var ce *client.Error
	if errors.As(err, &ce) && (ce.Status == http.StatusMethodNotAllowed || ce.Status == http.StatusNotFound && ce.Message == http.StatusText(http.StatusNotFound)) {
		err = ErrNoCommitWalk
	}
	if err = cl.end(ctx, len(raw), err); err != nil {
		return nil, err
	}
	out := make([]gitpack.Object, len(raw))
	for i, d := range raw {
		out[i] = gitpack.Object{Type: gitpack.Commit, Data: d}
	}
	return out, nil
}

// PutObjects uploads objs in requests of at most maxPutBytes and maxPutObjects. One snapshot is one request unless it is larger.
func (s *HTTPStore) PutObjects(ctx context.Context, objs []gitpack.Object) error {
	for len(objs) > 0 {
		n, size := 0, 0
		for n < len(objs) && n < maxPutObjects && (n == 0 || size+len(objs[n].Data) <= maxPutBytes) {
			size += len(objs[n].Data)
			n++
		}
		batch := make([]client.Object, n)
		for i, o := range objs[:n] {
			batch[i] = client.Object{Type: o.Type.String(), Data: o.Data}
		}
		cctx, cl := s.begin(ctx, "vcs.client.object.put", "/v1/vcs/objects")
		cl.span.SetAttributes(attribute.Int64("raw_bytes", int64(size)))
		_, err := s.c().PutObjects(cctx, batch)
		if err = cl.end(cctx, n, err); err != nil {
			return err
		}
		objs = objs[n:]
	}
	return nil
}

// ImportPack uploads one pack and its v2 index. The pack ID is the SHA-256 of the pack.
func (s *HTTPStore) ImportPack(ctx context.Context, idx, pack []byte) error {
	sum := sha256.Sum256(pack)
	ctx, cl := s.begin(ctx, "vcs.client.pack.import", "/v1/vcs/packs/{pack_id}")
	cl.span.SetAttributes(attribute.Int64("pack_bytes", int64(len(pack))))
	err := cl.end(ctx, 0, s.c().ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack))
	if errors.Is(err, client.ErrObjectTooLarge) {
		return fmt.Errorf("%w: %w", ErrPackTooLarge, err)
	}
	return err
}

// Upstream returns the upstream tip of branch.
func (s *HTTPStore) Upstream(ctx context.Context, branch string) (gitpack.SHA, error) {
	ctx, cl := s.begin(ctx, "vcs.client.upstream.get", "/v1/vcs/upstream/{branch}")
	ref, err := s.c().Upstream(ctx, branch)
	if err = cl.end(ctx, 0, err); err != nil {
		return gitpack.SHA{}, err
	}
	return gitpack.ParseSHA(ref.Commit)
}

// SetUpstream records commit as the upstream tip of branch; a non-zero replace is the tip of a rewritten branch.
func (s *HTTPStore) SetUpstream(ctx context.Context, branch string, commit, replace gitpack.SHA) error {
	ctx, cl := s.begin(ctx, "vcs.client.upstream.put", "/v1/vcs/upstream/{branch}")
	req := api.UpstreamRequest{Commit: commit.String()}
	if replace != (gitpack.SHA{}) {
		req.Replace = replace.String()
	}
	_, err := s.c().SetUpstream(ctx, branch, req)
	return cl.end(ctx, 0, err)
}

// HistoryMark returns the history mark of the repository: a zero commit when none is recorded.
func (s *HTTPStore) HistoryMark(ctx context.Context) (gitpack.SHA, int64, error) {
	ctx, cl := s.begin(ctx, "vcs.client.history_mark.get", "/v1/vcs/history-mark")
	m, err := s.c().HistoryMark(ctx)
	if err = cl.end(ctx, 0, err); err != nil || m.Commit == "" {
		return gitpack.SHA{}, m.Epoch, err
	}
	sha, err := gitpack.ParseSHA(m.Commit)
	return sha, m.Epoch, err
}

// SetHistoryMark moves the history mark to commit when the stored mark is expect, a zero commit for none, at epoch.
func (s *HTTPStore) SetHistoryMark(ctx context.Context, commit, expect gitpack.SHA, epoch int64) error {
	ctx, cl := s.begin(ctx, "vcs.client.history_mark.put", "/v1/vcs/history-mark")
	req := api.HistoryMarkRequest{Commit: commit.String(), ExpectEpoch: epoch}
	if expect != (gitpack.SHA{}) {
		req.ExpectCommit = expect.String()
	}
	_, err := s.c().SetHistoryMark(ctx, req)
	return cl.end(ctx, 0, err)
}

// PutBlob stores one blob over the in-memory limit of the store, of size bytes that it streams from r.
func (s *HTTPStore) PutBlob(ctx context.Context, sha gitpack.SHA, size int64, r io.Reader) error {
	ctx, cl := s.begin(ctx, "vcs.client.blob.put", "/v1/vcs/blobs/{sha}")
	cl.span.SetAttributes(attribute.Int64("blob_bytes", size))
	return cl.end(ctx, 1, s.blobs().PutBlob(ctx, sha.String(), size, r))
}

// OpenBlob returns the size and a reader of the blob sha, of any size. The span ends when the body starts.
func (s *HTTPStore) OpenBlob(ctx context.Context, sha gitpack.SHA) (int64, io.ReadCloser, error) {
	ctx, cl := s.begin(ctx, "vcs.client.blob.get", "/v1/vcs/blobs/{sha}")
	cctx, cancel := context.WithCancel(ctx)
	idle := &idleReader{parent: ctx, cancel: cancel}
	idle.arm()
	size, rc, err := s.blobs().OpenBlob(cctx, sha.String())
	idle.disarm()
	if err != nil {
		cancel()
		return size, nil, cl.end(ctx, 1, idle.cause(err))
	}
	idle.rc = rc
	return size, idle, cl.end(ctx, 1, nil)
}

// idleReader fails a blob call that waits streamIdle for the response headers, or for bytes of the body, and cancels
// the request. The stream client has no timeout, so a half-open connection would hold a reader for ever. The timer
// runs only while a call waits on the network, so a slow consumer between two reads is never cut, and each wait gets
// a full interval. One mutex orders arming, expiry and close, so an expiry that was already dispatched when a wait
// ended cancels nothing.
type idleReader struct {
	rc     io.ReadCloser
	parent context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	timer   *time.Timer
	seq     uint64
	stalled bool
	closed  bool
}

func (r *idleReader) arm() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.seq++
	seq := r.seq
	r.timer = time.AfterFunc(streamIdle, func() { r.expire(seq) })
	return true
}

func (r *idleReader) expire(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seq != seq {
		return
	}
	r.stalled = true
	r.cancel()
}

func (r *idleReader) disarm() {
	r.mu.Lock()
	r.seq++
	if r.timer != nil {
		r.timer.Stop()
	}
	r.mu.Unlock()
}

// cause reports ErrBlobStalled only for a failure that the idle cancellation caused: not a caller that cancelled
// first, not a refusal of the store, not the end of the body.
func (r *idleReader) cause(err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stalled && r.parent.Err() == nil && errors.Is(err, context.Canceled) {
		return ErrBlobStalled
	}
	return err
}

func (r *idleReader) Read(p []byte) (int, error) {
	if !r.arm() {
		return 0, io.ErrClosedPipe
	}
	n, err := r.rc.Read(p)
	r.disarm()
	if err != nil && err != io.EOF {
		err = r.cause(err)
	}
	return n, err
}

func (r *idleReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.seq++
	if r.timer != nil {
		r.timer.Stop()
	}
	r.mu.Unlock()
	r.cancel()
	return r.rc.Close()
}

// validName reports whether name is one path component that a checkout can hold.
func validName(name []byte) bool {
	return len(name) > 0 && !bytes.ContainsAny(name, "/\x00") && string(name) != "." && string(name) != ".."
}

// HistoryPack reads the history pack of commit, as the route of the same name answers it. A service without the route
// answers hist.ErrUnsupported, and a service with no build slot left answers hist.ErrBusy. The call keeps the budget
// that the client gives the route, which covers the queue and the build that come before the first frame. A call that
// fails after some packs arrived returns none of them, and one whose packs pass limit bytes stops with hist.ErrFull.
func (s *HTTPStore) HistoryPack(ctx context.Context, commit gitpack.SHA, n int, since *gitpack.SHA, limit int64) (hist.Answer, error) {
	ctx, cl := s.begin(ctx, "vcs.client.history.pack", "/v1/vcs/history-pack/{commit}")
	s.c()
	from := ""
	if since != nil {
		from = since.String()
	}
	var packs [][]byte
	var held int64
	got, err := s.hist.HistoryPack(ctx, commit.String(), n, from, func(_ api.HistoryWindow, data []byte) error {
		if held += int64(len(data)); held > limit {
			return hist.ErrFull
		}
		packs = append(packs, data)
		return nil
	})
	var ce *client.Error
	switch {
	case errors.Is(err, client.ErrBusy):
		err = hist.ErrBusy
	case errors.As(err, &ce) && (ce.Status == http.StatusMethodNotAllowed || ce.Status == http.StatusNotFound && ce.Message == http.StatusText(http.StatusNotFound)):
		cl.span.SetAttributes(attribute.Bool("unsupported", true))
		_ = cl.end(ctx, 0, nil)
		return hist.Answer{}, hist.ErrUnsupported
	}
	if err != nil {
		return hist.Answer{}, cl.end(ctx, 0, err)
	}
	ans := hist.Answer{SinceFound: got.Window.SinceFound, Complete: got.Window.Complete, Packs: packs}
	for _, h := range got.Window.Commits {
		c, perr := gitpack.ParseSHA(h)
		if perr != nil {
			return hist.Answer{}, cl.end(ctx, 0, perr)
		}
		ans.Window = append(ans.Window, c)
	}
	return ans, cl.end(ctx, len(ans.Window), nil)
}
