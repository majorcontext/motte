// Package client is the typed Go client of the motte store and control planes.
package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/propagation"

	"go.majorcontext.com/motte/api"
)

// DefaultBudget is the time limit of one call unless WithBudget sets another.
const DefaultBudget = 2 * time.Second

// HistoryBudget is the wait for each frame of HistoryPack unless WithBudget sets another. The service sends its headers
// after the plan of the build, which can wait 30 seconds for a slot and run for up to the 30 seconds of a build.
const HistoryBudget = 65 * time.Second

// LayerBudget bounds PutLayer, whose closure check reads every tree of the layer. It is above the default time limit
// of the server, so the server answers first.
const LayerBudget = 6 * time.Minute

// DefaultLandBudget is the time limit of a Land call unless WithBudget sets another. It is above the 30 seconds that
// the server waits for a land.
const DefaultLandBudget = 35 * time.Second

// DefaultPassBudget is the time limit of a PassHomeMove call unless WithBudget sets another. A pass waits up to 20 seconds
// for its pushes, and starts no other write of a ref after that time.
const DefaultPassBudget = time.Minute

// DefaultHistoryBudget is the time limit of a history call unless WithBudget sets another. It is above the 10 seconds
// of the service.
const DefaultHistoryBudget = 12 * time.Second

const errorBodyMax = 1 << 20

// GrantFunc returns the bearer grant of one call. The client calls it before each request.
type GrantFunc func(ctx context.Context) (string, error)

// Client calls one store. A grant has one scope, so a caller holds one Client
// for each scope it uses. A Client is safe for concurrent use.
type Client struct {
	base   string
	grant  GrantFunc
	http   *http.Client
	budget time.Duration
	// set is true after WithBudget.
	set     bool
	observe func(*Error)
}

// WithErrorObserver sets a function that sees each error that the store answered with a code, once, before the call
// returns it, whether the answer is a status or an error frame of a stream.
func WithErrorObserver(fn func(*Error)) Option { return func(c *Client) { c.observe = fn } }

func (c *Client) seen(e *Error) *Error {
	if c.observe != nil && e.Code != "" {
		c.observe(e)
	}
	return e
}

type Option func(*Client)

// WithBudget sets the time limit of one call. Zero or less removes the limit; a deadline on the call context still applies.
func WithBudget(d time.Duration) Option { return func(c *Client) { c.budget, c.set = d, true } }

// WithHTTPClient sets the transport. The client still follows no redirect.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// New returns a client of the store at baseURL.
func New(baseURL string, grant GrantFunc, opts ...Option) *Client {
	c := &Client{base: strings.TrimRight(baseURL, "/"), grant: grant, http: &http.Client{}, budget: DefaultBudget}
	for _, o := range opts {
		o(c)
	}
	h := *c.http
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.http = &h
	return c
}

// StaticGrant returns a GrantFunc that always answers token.
func StaticGrant(token string) GrantFunc {
	return func(context.Context) (string, error) { return token, nil }
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	return c.doWithin(ctx, c.budget, method, path, in, out)
}

func (c *Client) doWithin(ctx context.Context, budget time.Duration, method, path string, in, out any) error {
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	var body io.Reader
	size := int64(0)
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body, size = bytes.NewReader(raw), int64(len(raw))
	}
	return c.doBody(ctx, 0, method, path, body, size, out)
}

func (c *Client) doBody(ctx context.Context, budget time.Duration, method, path string, body io.Reader, size int64, out any) error {
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	kind := ""
	if body != nil {
		kind = "application/json"
	}
	resp, err := c.send(ctx, method, path, body, size, kind)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// send makes one request with a body of size bytes and returns the response of a status below 300. Any other status
// is the error, and the response is closed.
func (c *Client) send(ctx context.Context, method, path string, body io.Reader, size int64, contentType string) (*http.Response, error) {
	token, err := c.grant(ctx)
	if err != nil {
		return nil, fmt.Errorf("motte: grant: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	if rb, ok := body.(replayBody); ok {
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(rb.fresh()), nil }
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	switch {
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		_ = resp.Body.Close()
		return nil, &Error{Status: resp.StatusCode, cause: ErrRedirect}
	case resp.StatusCode >= 400:
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, errorBodyMax))
		if err != nil {
			return nil, c.seenErr(&Error{Status: resp.StatusCode, cause: fmt.Errorf("%w: %w", ErrUnexpected, err)})
		}
		return nil, c.seenErr(decodeError(resp.StatusCode, raw))
	}
	return resp, nil
}

func (c *Client) seenErr(err error) error {
	if e, ok := err.(*Error); ok {
		return c.seen(e)
	}
	return err
}

func decodeError(status int, raw []byte) error {
	var body api.ErrorBody
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&body) != nil || body.Error.Code == "" {
		return &Error{Status: status, cause: ErrUnexpected}
	}
	cause, ok := sentinels[body.Error.Code]
	if !ok {
		cause = ErrUnexpected
	}
	return &Error{Status: status, Code: body.Error.Code, Message: body.Error.Message, Details: body.Error.Details, cause: cause}
}

func segs(parts ...string) string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = url.PathEscape(p)
	}
	return "/" + strings.Join(out, "/")
}

func refPath(name string) string {
	return "/v1/vcs/refs" + segs(strings.Split(name, "/")...)
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func unb64(s string) ([]byte, error) { return base64.StdEncoding.DecodeString(s) }

// Object is one git object. Type is commit, tree, blob or tag.
type Object struct {
	Type string
	Data []byte
}

// Commit returns the root tree and time of a commit.
func (c *Client) Commit(ctx context.Context, sha string) (api.Commit, error) {
	var out api.Commit
	err := c.do(ctx, http.MethodGet, "/v1/vcs/commits"+segs(sha), nil, &out)
	return out, err
}

type DiffOptions struct {
	From        string
	FirstParent bool
	After       string
	Limit       int
}

type LogOptions struct {
	Limit   int
	Changes bool
}

func (c *Client) historyBudget() time.Duration {
	if c.set {
		return c.budget
	}
	return DefaultHistoryBudget
}

func (c *Client) Diff(ctx context.Context, to string, o DiffOptions) (api.Diff, error) {
	q := url.Values{"to": {to}}
	if o.FirstParent {
		q.Set("first_parent", "1")
	}
	if o.From != "" {
		q.Set("from", o.From)
	}
	if o.After != "" {
		q.Set("after", o.After)
	}
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	var out api.Diff
	err := c.doWithin(ctx, c.historyBudget(), http.MethodGet, "/v1/vcs/diff?"+q.Encode(), nil, &out)
	return out, err
}

func (c *Client) Log(ctx context.Context, sha string, o LogOptions) (api.Log, error) {
	q := url.Values{"first_parent": {"1"}}
	if o.Changes {
		q.Set("changes", "names")
	}
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	var out api.Log
	err := c.doWithin(ctx, c.historyBudget(), http.MethodGet, "/v1/vcs/log"+segs(sha)+"?"+q.Encode(), nil, &out)
	return out, err
}

func (c *Client) MergeBase(ctx context.Context, a, b string) ([]string, error) {
	var out api.MergeBase
	err := c.doWithin(ctx, c.historyBudget(), http.MethodPost, "/v1/vcs/merge-base", api.MergeBaseRequest{Commits: []string{a, b}}, &out)
	return out.Bases, err
}

// Trees returns the tree sha and the trees under it, at most maxEntries entries in all. Zero takes the server default.
func (c *Client) Trees(ctx context.Context, sha string, maxEntries int) (api.Trees, error) {
	path := "/v1/vcs/trees" + segs(sha)
	if maxEntries > 0 {
		path += "?max_entries=" + strconv.Itoa(maxEntries)
	}
	var out api.Trees
	err := c.do(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

// TreeIndex returns the index of the tree: the object that internal/treeindex reads. A service without the route
// answers 404 or 405, which is an error for the caller to read as no index.
func (c *Client) TreeIndex(ctx context.Context, tree string, max int64) ([]byte, error) {
	resp, err := c.send(ctx, http.MethodGet, "/v1/vcs/tree-index"+segs(tree), nil, 0, "")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, ErrObjectTooLarge
	}
	return b, nil
}

// Blobs returns the contents of the blobs, in the order of shas.
func (c *Client) Blobs(ctx context.Context, shas []string) ([][]byte, error) {
	var out api.Blobs
	if err := c.do(ctx, http.MethodPost, "/v1/vcs/blobs/batch", api.BlobsRequest{SHAs: shas}, &out); err != nil {
		return nil, err
	}
	blobs := make([][]byte, len(out.Blobs))
	for i, b := range out.Blobs {
		var err error
		if blobs[i], err = unb64(b); err != nil {
			return nil, err
		}
	}
	return blobs, nil
}

// BlobStream reads the blobs of shas as a stream and calls fn with each blob, in the order of shas, as it arrives. It
// has no base64 text and never holds more than one blob. The stream fails when a frame names another blob than the
// next one of shas, when it ends before the last blob, when it ends without an end frame, and when no frame arrives for
// the budget of the client; the blobs that fn has seen stay seen.
func (c *Client) BlobStream(ctx context.Context, shas []string, fn func(sha string, data []byte) error) error {
	raw, err := json.Marshal(api.BlobsRequest{SHAs: shas})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := time.AfterFunc(time.Hour, cancel)
	defer idle.Stop()
	wait := func() {
		if c.budget > 0 {
			idle.Reset(c.budget)
		} else {
			idle.Stop()
		}
	}
	wait()
	resp, err := c.send(ctx, http.MethodPost, "/v1/vcs/blobs/stream", bytes.NewReader(raw), int64(len(raw)), "application/json")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Type") != api.BlobStreamType {
		return &Error{Status: resp.StatusCode, cause: ErrUnexpected}
	}
	in := bufio.NewReaderSize(resp.Body, 64<<10)
	for next := 0; ; {
		wait()
		f, err := api.ReadBlobFrame(in)
		if err != nil {
			return err
		}
		idle.Stop()
		switch f.Tag {
		case api.FrameEnd:
			if next != len(shas) {
				return fmt.Errorf("motte: the blob stream ended after %d of %d blobs", next, len(shas))
			}
			return nil
		case api.FrameError:
			cause, ok := sentinels[f.Err.Code]
			if !ok {
				cause = ErrUnexpected
			}
			return c.seen(&Error{Status: f.Err.Code.Status(), Code: f.Err.Code, Message: f.Err.Message, Details: f.Err.Details, cause: cause})
		}
		sha := hex.EncodeToString(f.SHA[:])
		if next >= len(shas) || !strings.EqualFold(shas[next], sha) {
			return fmt.Errorf("motte: the blob stream sent %s where the request has its blob %d", sha, next)
		}
		next++
		if err := fn(sha, f.Data); err != nil {
			return err
		}
	}
}

// HistoryPack is the window of a history pack and the blobs that its packs leave out because of their size.
type HistoryPack struct {
	Window api.HistoryWindow
	Large  []api.HistoryLargeBlob
}

// HistoryPack reads the history pack of the first-parent chain of commit: at most n commits, or the default of the
// service when n is 0, ending before since when since is not empty. It calls pack with each pack of the answer, in
// order, after the window. A call that fails after pack has seen some packs has read part of the answer only, and the
// caller drops them. HistoryBudget, or the budget that WithBudget sets, bounds the wait for each frame. A service without the route answers 404
// or 405, and a service that has no slot for a build answers 503 with ErrBusy.
func (c *Client) HistoryPack(ctx context.Context, commit string, n int, since string, pack func(window api.HistoryWindow, data []byte) error) (HistoryPack, error) {
	q := url.Values{}
	if n != 0 {
		q.Set("n", strconv.Itoa(n))
	}
	if since != "" {
		q.Set("since", since)
	}
	path := "/v1/vcs/history-pack" + segs(commit)
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	budget := c.budget
	if !c.set {
		budget = HistoryBudget
	}
	var out HistoryPack
	var packs int64
	err := c.frames(ctx, budget, http.MethodGet, path, nil, api.HistoryPackType, func(i int, f api.HistoryFrame) error {
		switch {
		case f.Tag == api.FrameEnd && i > 0:
			return nil
		case f.Tag == api.FrameHistoryWindow && i == 0:
			return json.Unmarshal(f.Data, &out.Window)
		case f.Tag == api.FrameHistoryPack && i > 0 && out.Large == nil:
			if packs += int64(len(f.Data)); packs > api.MaxHistoryPacks {
				return fmt.Errorf("motte: a history pack answer of more than %d bytes of packs", api.MaxHistoryPacks)
			}
			return pack(out.Window, f.Data)
		case f.Tag == api.FrameHistoryLarge && i > 0 && out.Large == nil:
			var l api.HistoryLarge
			if err := json.Unmarshal(f.Data, &l); err != nil {
				return err
			}
			out.Large = l.Large
			if out.Large == nil {
				out.Large = []api.HistoryLargeBlob{}
			}
			return nil
		}
		return fmt.Errorf("motte: a history pack frame with tag %d out of order", f.Tag)
	})
	if err != nil {
		return HistoryPack{}, err
	}
	return out, nil
}

// frames makes one request whose answer is a stream of frames and calls fn with each, up to and with the end frame.
// budget bounds the wait for each frame, and not the work of fn.
func (c *Client) frames(ctx context.Context, budget time.Duration, method, path string, body []byte, contentType string, fn func(i int, f api.HistoryFrame) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := time.AfterFunc(time.Hour, cancel)
	defer idle.Stop()
	wait := func() {
		if budget > 0 {
			idle.Reset(budget)
		} else {
			idle.Stop()
		}
	}
	wait()
	var in io.Reader
	kind := ""
	if body != nil {
		in, kind = bytes.NewReader(body), "application/json"
	}
	resp, err := c.send(ctx, method, path, in, int64(len(body)), kind)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Type") != contentType {
		return &Error{Status: resp.StatusCode, cause: ErrUnexpected}
	}
	br := bufio.NewReaderSize(resp.Body, 64<<10)
	for i := 0; ; i++ {
		wait()
		f, err := api.ReadHistoryFrame(br)
		if err != nil {
			return err
		}
		idle.Stop()
		if f.Tag == api.FrameError {
			cause, ok := sentinels[f.Err.Code]
			if !ok {
				cause = ErrUnexpected
			}
			return c.seen(&Error{Status: f.Err.Code.Status(), Code: f.Err.Code, Message: f.Err.Message, Details: f.Err.Details, cause: cause})
		}
		if err := fn(i, f); err != nil || f.Tag == api.FrameEnd {
			return err
		}
	}
}

// CopySink takes the parts of a copy in the order of the answer. An error ends the copy, and CopyCommit returns it.
type CopySink interface {
	Chain(commits []string) error
	Pack(pack []byte) error
	Large(blobs []string) error
	Window(w api.CopyWindow) error
}

// CopyCommit reads the commit want and all that it reaches, less what have reaches, from the server that is the home of
// the repository. Each object comes after all that it names. A part that is malformed or out of order is an
// api.ErrFrame. The budget that WithBudget sets, or HistoryBudget, bounds the wait for each part.
func (c *Client) CopyCommit(ctx context.Context, want string, have []string, sink CopySink) error {
	body, err := json.Marshal(api.CopyRequest{Want: want, Have: have})
	if err != nil {
		return err
	}
	budget := c.budget
	if !c.set {
		budget = HistoryBudget
	}
	ended := false
	return c.frames(ctx, budget, http.MethodPost, "/v1/vcs/copy", body, api.CopyType, func(i int, f api.HistoryFrame) error {
		switch {
		case f.Tag == api.FrameEnd && ended:
			return nil
		case i == 0 && f.Tag == api.FrameCopyChain:
			var chain api.CopyChain
			if err := copyPart(f, &chain); err != nil {
				return err
			}
			return sink.Chain(chain.Commits)
		case i > 0 && f.Tag == api.FrameHistoryPack:
			ended = false
			return sink.Pack(f.Data)
		case i > 0 && f.Tag == api.FrameHistoryLarge:
			var l api.CopyLarge
			if err := copyPart(f, &l); err != nil {
				return err
			}
			return sink.Large(l.Blobs)
		case i > 0 && f.Tag == api.FrameHistoryWindow:
			var w api.CopyWindow
			if err := copyPart(f, &w); err != nil {
				return err
			}
			ended = true
			return sink.Window(w)
		}
		return fmt.Errorf("%w: tag %d is out of order", api.ErrFrame, f.Tag)
	})
}

func copyPart(f api.HistoryFrame, into any) error {
	if err := json.Unmarshal(f.Data, into); err != nil {
		return fmt.Errorf("%w: tag %d: %w", api.ErrFrame, f.Tag, err)
	}
	return nil
}

// Object returns the type and content of one object.
func (c *Client) Object(ctx context.Context, sha string) (Object, error) {
	var out api.Object
	if err := c.do(ctx, http.MethodGet, "/v1/vcs/objects"+segs(sha), nil, &out); err != nil {
		return Object{}, err
	}
	data, err := unb64(out.Data)
	return Object{Type: out.Type, Data: data}, err
}

// CommitWalk returns the raw commit sha and its ancestors, breadth first, at most limit commits. The service bounds the
// answer in count and in bytes, so it can return fewer than limit when the history is longer.
func (c *Client) CommitWalk(ctx context.Context, sha string, limit int) ([][]byte, error) {
	var out api.CommitWalk
	if err := c.do(ctx, http.MethodGet, "/v1/vcs/commit-walk"+segs(sha)+"?limit="+strconv.Itoa(limit), nil, &out); err != nil {
		return nil, err
	}
	commits := make([][]byte, len(out.Commits))
	for i, o := range out.Commits {
		data, err := unb64(o.Data)
		if err != nil {
			return nil, err
		}
		commits[i] = data
	}
	return commits, nil
}

// Has reports for each sha whether the repository holds it.
func (c *Client) Has(ctx context.Context, shas []string) ([]bool, error) {
	var out api.Has
	err := c.do(ctx, http.MethodPost, "/v1/vcs/objects/has", api.HasRequest{SHAs: shas}, &out)
	return out.Present, err
}

// PutObjects stores the objects and returns their names.
func (c *Client) PutObjects(ctx context.Context, objs []Object) ([]string, error) {
	req := api.PutObjectsRequest{Objects: make([]api.Object, len(objs))}
	for i, o := range objs {
		req.Objects[i] = api.Object{Type: o.Type, Data: b64(o.Data)}
	}
	var out api.PutObjectsResponse
	err := c.do(ctx, http.MethodPost, "/v1/vcs/objects", req, &out)
	return out.SHAs, err
}

// ImportPack stores a pack and its v2 index. packID is the lowercase hex SHA-256 of pack.
func (c *Client) ImportPack(ctx context.Context, packID string, index, pack []byte) error {
	body, size := importPackBody(index, pack)
	return c.doBody(ctx, c.budget, http.MethodPut, "/v1/vcs/packs"+segs(packID), body, size, nil)
}

// ImportWhole is ImportPack with the key of another server. It says whether the service checked that it holds each parent
// of the commits of the pack, which an older release does not. ErrHistoryIncomplete says that it lacks one.
func (c *Client) ImportWhole(ctx context.Context, packID string, index, pack []byte) (bool, error) {
	var out api.ImportedPack
	body, size := importPackBody(index, pack)
	err := c.doBody(ctx, c.budget, http.MethodPut, "/v1/vcs/packs"+segs(packID), body, size, &out)
	return out.Whole, err
}

type replayBody struct {
	io.Reader
	fresh func() io.Reader
}

// importPackBody is the JSON of api.ImportPackRequest, encoded while it is read, so the base64 text of a pack of tens
// of MiB is never held whole. It can be replayed, as the transport needs to retry on a stale connection.
func importPackBody(index, pack []byte) (io.Reader, int64) {
	const head, mid, tail = `{"index":"`, `","pack":"`, `"}`
	size := int64(len(head)+len(mid)+len(tail)) + int64(base64.StdEncoding.EncodedLen(len(index))+base64.StdEncoding.EncodedLen(len(pack)))
	fresh := func() io.Reader {
		return io.MultiReader(strings.NewReader(head), &b64Reader{src: index}, strings.NewReader(mid), &b64Reader{src: pack}, strings.NewReader(tail))
	}
	return replayBody{fresh(), fresh}, size
}

type b64Reader struct {
	src  []byte
	rest []byte
}

func (r *b64Reader) Read(p []byte) (int, error) {
	if len(r.rest) > 0 {
		n := copy(p, r.rest)
		r.rest = r.rest[n:]
		return n, nil
	}
	if len(r.src) == 0 {
		return 0, io.EOF
	}
	if len(p) < 4 {
		r.rest = base64.StdEncoding.AppendEncode(nil, r.src[:min(3, len(r.src))])
		r.src = r.src[min(3, len(r.src)):]
		return r.Read(p)
	}
	n := min(len(r.src), len(p)/4*3)
	m := base64.StdEncoding.EncodedLen(n)
	base64.StdEncoding.Encode(p[:m], r.src[:n])
	r.src = r.src[n:]
	return m, nil
}

// PutBlob stores the blob sha of size bytes, over 16 MiB and at most 256 MiB, which it streams from r. The budget of
// the client does not apply: the context of the call bounds it.
func (c *Client) PutBlob(ctx context.Context, sha string, size int64, r io.Reader) error {
	// The HTTP client closes a request body that has a Close method, and the reader is the caller's to close.
	resp, err := c.send(ctx, http.MethodPut, "/v1/vcs/blobs"+segs(sha), struct{ io.Reader }{r}, size, "application/octet-stream")
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// OpenBlob returns the size and a reader of the blob sha, of any size. The caller closes the reader. The budget of the
// client does not apply: the context of the call bounds the whole read.
func (c *Client) OpenBlob(ctx context.Context, sha string) (int64, io.ReadCloser, error) {
	resp, err := c.send(ctx, http.MethodGet, "/v1/vcs/blobs"+segs(sha), nil, 0, "")
	if err != nil {
		return 0, nil, err
	}
	return resp.ContentLength, resp.Body, nil
}

// PutOp stores one op-log object of the workspace. kind is the op kind of the store.
func (c *Client) PutOp(ctx context.Context, kind, id string, data []byte) error {
	return c.do(ctx, http.MethodPut, "/v1/vcs/ops"+segs(kind, id), api.OpObject{Data: b64(data)}, nil)
}

// Op returns one op-log object of the workspace.
func (c *Client) Op(ctx context.Context, kind, id string) ([]byte, error) {
	var out api.OpObject
	if err := c.do(ctx, http.MethodGet, "/v1/vcs/ops"+segs(kind, id), nil, &out); err != nil {
		return nil, err
	}
	return unb64(out.Data)
}

// OpHeads returns the head set of the op log of the workspace.
func (c *Client) OpHeads(ctx context.Context) (api.OpHeads, error) {
	var out api.OpHeads
	err := c.do(ctx, http.MethodGet, "/v1/vcs/op-heads", nil, &out)
	return out, err
}

// SwapOpHeads replaces the head set when the stored generation is expectGeneration. Use 0 for the first write.
func (c *Client) SwapOpHeads(ctx context.Context, expectGeneration int64, heads []string) (api.OpHeads, error) {
	var out api.OpHeads
	err := c.do(ctx, http.MethodPut, "/v1/vcs/op-heads", api.SwapOpHeadsRequest{ExpectGeneration: expectGeneration, Heads: heads}, &out)
	return out, err
}

func (c *Client) CommitSmall(ctx context.Context, req api.CommitSmallRequest) (api.CommitSmallReceipt, error) {
	var out api.CommitSmallReceipt
	err := c.do(ctx, http.MethodPost, "/v1/vcs/commit-small", req, &out)
	return out, err
}

// DrainSmall asks the server to drain the small bodies of the repo now. The answer says only that the request was served.
func (c *Client) DrainSmall(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/v1/vcs/drain", nil, nil)
}

// SetWorkspace reports the op and commit of the workspace. generation is that of the op-heads swap of op.
func (c *Client) SetWorkspace(ctx context.Context, op, commit string, generation int64) error {
	return c.do(ctx, http.MethodPut, "/v1/vcs/workspace", api.SetWorkspaceRequest{Op: op, Commit: commit, Generation: generation}, nil)
}

// PutLayer stores the row of the workspace layer key, after the store has checked that it holds every object of tree.
// It returns the stored row, which is the first row of the key. A tree that names a missing object is
// ErrLayerIncomplete.
func (c *Client) PutLayer(ctx context.Context, key, tree string, files, bytes int64) (api.Layer, error) {
	return c.PutLayerBase(ctx, key, "", tree, files, bytes)
}

// PutLayerBase is PutLayer with the base key of the layer, 64 lowercase hex digits, or empty for none.
func (c *Client) PutLayerBase(ctx context.Context, key, base, tree string, files, bytes int64) (api.Layer, error) {
	var out api.Layer
	err := c.doWithin(ctx, c.layerBudget(), http.MethodPut, "/v1/vcs/layers/"+key, api.PutLayerRequest{Tree: tree, Files: files, Bytes: bytes, Base: base}, &out)
	return out, err
}

func (c *Client) layerBudget() time.Duration {
	if c.set {
		return c.budget
	}
	return LayerBudget
}

// Layer returns the stored row of a workspace layer, or ErrNotFound.
func (c *Client) Layer(ctx context.Context, key string) (api.Layer, error) {
	var out api.Layer
	err := c.do(ctx, http.MethodGet, "/v1/vcs/layers/"+key, nil, &out)
	return out, err
}

// ClaimLayerChunks asks for the right to build the chunks of a stored layer, or extends it, and returns one of the
// states of api.LayerChunkClaim. The right saves work and guards nothing.
func (c *Client) ClaimLayerChunks(ctx context.Context, key string) (string, error) {
	var out api.LayerChunkClaim
	err := c.do(ctx, http.MethodPost, "/v1/vcs/layers"+segs(key)+"/chunks", nil, &out)
	return out.State, err
}

// LayerChunks returns the chunks of a layer, or ErrNotFound when it has no list.
func (c *Client) LayerChunks(ctx context.Context, key string) ([]api.LayerChunk, error) {
	var out api.LayerChunks
	err := c.do(ctx, http.MethodGet, "/v1/vcs/layers"+segs(key)+"/chunks", nil, &out)
	return out.Chunks, err
}

// PutLayerChunks stores the names of the chunks of a layer and returns the stored list, which is that of the first
// writer. A chunk that is not stored is ErrLayerIncomplete. tree is the tree that the chunks were packed from: a layer
// with another one is ErrNotFound. An empty tree compares nothing.
func (c *Client) PutLayerChunks(ctx context.Context, key, tree string, names []string) ([]api.LayerChunk, error) {
	var out api.LayerChunks
	err := c.do(ctx, http.MethodPut, "/v1/vcs/layers"+segs(key)+"/chunks", api.PutLayerChunksRequest{Chunks: names, Tree: tree}, &out)
	return out.Chunks, err
}

// PutLayerChunk stores the chunk name of size bytes from r, and returns its record. The budget of the client does not apply: the context of the
// call bounds the whole upload.
func (c *Client) PutLayerChunk(ctx context.Context, name string, size int64, r io.Reader) (api.LayerChunk, error) {
	var out api.LayerChunk
	resp, err := c.send(ctx, http.MethodPut, "/v1/vcs/layer-chunks"+segs(name), struct{ io.Reader }{r}, size, "application/octet-stream")
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

// OpenLayerChunk returns the size and a reader of the stored bytes of a chunk, as OpenBlob does for a blob.
func (c *Client) OpenLayerChunk(ctx context.Context, name string) (int64, io.ReadCloser, error) {
	resp, err := c.send(ctx, http.MethodGet, "/v1/vcs/layer-chunks"+segs(name), nil, 0, "")
	if err != nil {
		return 0, nil, err
	}
	return resp.ContentLength, resp.Body, nil
}

// LayersByBase returns the layers of the repository with the base key, most recently used first, at most 8.
func (c *Client) LayersByBase(ctx context.Context, base string) ([]api.Layer, error) {
	var out api.Layers
	err := c.do(ctx, http.MethodGet, "/v1/vcs/layers?base="+url.QueryEscape(base), nil, &out)
	return out.Layers, err
}

// Refs lists the refs of the repository.
func (c *Client) Refs(ctx context.Context) ([]api.Ref, error) {
	var out api.Refs
	err := c.do(ctx, http.MethodGet, "/v1/vcs/refs", nil, &out)
	return out.Refs, err
}

// Ref returns one ref.
func (c *Client) Ref(ctx context.Context, name string) (api.Ref, error) {
	var out api.Ref
	err := c.do(ctx, http.MethodGet, refPath(name), nil, &out)
	return out, err
}

// Upstream returns the upstream tip of branch, the ref refs/upstream/{branch}, with an import grant.
func (c *Client) Upstream(ctx context.Context, branch string) (api.Ref, error) {
	var out api.Ref
	err := c.do(ctx, http.MethodGet, upstreamPath(branch), nil, &out)
	return out, err
}

// SetUpstream records req.Commit as the upstream tip of branch, with an import grant. A commit that the store does
// not prove to descend from the tip is ErrNotFastForward; with req.Replace, a stored tip that is not req.Replace is
// ErrGenerationConflict.
func (c *Client) SetUpstream(ctx context.Context, branch string, req api.UpstreamRequest) (api.Ref, error) {
	var out api.Ref
	err := c.do(ctx, http.MethodPut, upstreamPath(branch), req, &out)
	return out, err
}

// HistoryMark returns the history mark of the repository, with an import grant. Commit is empty when none is recorded.
func (c *Client) HistoryMark(ctx context.Context) (api.HistoryMark, error) {
	var out api.HistoryMark
	err := c.do(ctx, http.MethodGet, "/v1/vcs/history-mark", nil, &out)
	return out, err
}

// SetHistoryMark moves the history mark to req.Commit, with an import grant. A stored mark that is not req.ExpectCommit
// at req.ExpectEpoch is ErrGenerationConflict, and a commit that the store does not prove to descend from
// req.ExpectCommit is ErrNotFastForward.
func (c *Client) SetHistoryMark(ctx context.Context, req api.HistoryMarkRequest) (api.HistoryMark, error) {
	var out api.HistoryMark
	err := c.do(ctx, http.MethodPut, "/v1/vcs/history-mark", req, &out)
	return out, err
}

func upstreamPath(branch string) string {
	return "/v1/vcs/upstream" + segs(strings.Split(branch, "/")...)
}

// SwapRef points the ref at commit when its stored generation is expect. Use 0 to create the ref. A conflict
// is ErrGenerationConflict, and CurrentRef returns the stored ref. A client with a merge grant writes any ref of its
// repository with no workspace. A client with a node grant gets ErrRefProtected for a protected ref.
func (c *Client) SwapRef(ctx context.Context, name string, expect int64, commit string) (api.Ref, error) {
	var out api.Ref
	err := c.do(ctx, http.MethodPut, refPath(name), api.SwapRefRequest{Expect: expect, Commit: commit}, &out)
	return out, err
}

// DeleteRef deletes the ref when its stored generation is expect.
func (c *Client) DeleteRef(ctx context.Context, name string, expect int64) error {
	return c.do(ctx, http.MethodDelete, refPath(name)+"?expect="+strconv.FormatInt(expect, 10), nil, nil)
}

// CreateRepo creates a repository with a root commit under main and returns its path.
func (c *Client) CreateRepo(ctx context.Context, name, owner string) (string, error) {
	var out api.CreateRepoResponse
	err := c.do(ctx, http.MethodPost, "/v1/repos", api.CreateRepoRequest{Name: name, Owner: owner}, &out)
	return out.Path, err
}

// CreateRepoWithID is CreateRepo with an idempotency key. A repeat of id with the same name and owner returns the first
// path, and a repeat with another name or owner is ErrInvalidBody.
func (c *Client) CreateRepoWithID(ctx context.Context, id, name, owner string) (string, error) {
	var out api.CreateRepoResponse
	err := c.do(ctx, http.MethodPost, "/v1/repos", api.CreateRepoRequest{ID: id, Name: name, Owner: owner}, &out)
	return out.Path, err
}

// PutRepo creates the repository with the path, or finds it with the same values. With a home it creates no ref, because
// the server that home names owns them. A path with other values is ErrGenerationConflict.
func (c *Client) PutRepo(ctx context.Context, path string, r api.PutRepoRequest) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(path), r, nil)
}

// SetHomeGuards replaces the guards of the repository at path, whose home is another server. An accepted commit stays.
func (c *Client) SetHomeGuards(ctx context.Context, path string, g api.HomeGuards) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-guards"), g, nil)
}

// AcceptHomeRef makes a.To the accepted commit of a guarded ref. ErrGenerationConflict means that the accepted commit
// is not a.From.
func (c *Client) AcceptHomeRef(ctx context.Context, path string, a api.AcceptHomeRef) error {
	return c.do(ctx, http.MethodPost, "/v1/repos"+segs(path, "home-refs", "accept"), a, nil)
}

// StartHomeMove starts the move of the repository at path to another server, or finds it.
func (c *Client) StartHomeMove(ctx context.Context, path, home string) (api.HomeMove, error) {
	var out api.HomeMove
	err := c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move"), api.StartHomeMove{Home: home}, &out)
	return out, err
}

// StartHomeMoveToCopy is StartHomeMove to a server with a closed copy of the repository. HomeMove.Closed names the copy.
func (c *Client) StartHomeMoveToCopy(ctx context.Context, path, home string) (out api.HomeMove, err error) {
	err = c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move"), api.StartHomeMove{Home: home, Closed: true}, &out)
	return out, err
}

// OpenHomeMove opens the closed copy at the new home of the repository at path, after the switch to it. Nobody writes the
// repository between the two. A repeat is no error.
func (c *Client) OpenHomeMove(ctx context.Context, path string) error {
	return c.long(ctx, nil, nil, path, "home-move", "open")
}

// PermitHomeOpen lets another server open the closed repository at path again, for a time.
func (c *Client) PermitHomeOpen(ctx context.Context, path string, p api.PermitHomeOpen) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move", "permit"), p, nil)
}

// HomeMove reads the move of the repository at path. ErrNotFound means that there is none.
func (c *Client) HomeMove(ctx context.Context, path string) (api.HomeMove, error) {
	var out api.HomeMove
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(path, "home-move"), nil, &out)
	return out, err
}

// PassHomeMove sends the refs of the repository at path to the home of its move. DefaultPassBudget, or the budget that
// WithBudget sets, bounds it.
func (c *Client) PassHomeMove(ctx context.Context, path string, p api.PassHomeMove) (out api.HomeMovePass, err error) {
	err = c.pass(ctx, path, "home-move", p, &out)
	return out, err
}

// PassHomeReturn copies what the refs at the home of the repository at path reach, and checks that all of it is at the
// server. It has the time limit of PassHomeMove.
func (c *Client) PassHomeReturn(ctx context.Context, path string) (out api.HomeReturnPass, err error) {
	err = c.pass(ctx, path, "home-return", nil, &out)
	return out, err
}

func (c *Client) pass(ctx context.Context, path, kind string, in, out any) error {
	return c.long(ctx, in, out, path, kind, "pass")
}

// long posts a step of a move that waits for the other server.
func (c *Client) long(ctx context.Context, in, out any, route ...string) error {
	budget := c.budget
	if !c.set {
		budget = DefaultPassBudget
	}
	return c.doWithin(ctx, budget, http.MethodPost, "/v1/repos"+segs(route...), in, out)
}

// HomeReturn reads which key the server uses at the home of the repository at path, and whether the home is closed.
func (c *Client) HomeReturn(ctx context.Context, path string) (out api.HomeReturn, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/repos"+segs(path, "home-return"), nil, &out)
	return out, err
}

// HomeState returns what the server knows of the home of the repository at path, also when it does not have it.
func (c *Client) HomeState(ctx context.Context, path string) (out api.HomeState, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/repos"+segs(path, "home-state"), nil, &out)
	return out, err
}

// ReplacedRefs returns one page of what the last open of the repository at path replaced. cursor is the one of the page
// before, and empty for the first one.
func (c *Client) ReplacedRefs(ctx context.Context, path, cursor string) (out api.ReplacedRefs, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/repos"+segs(path, "replaced-refs")+"?after="+url.QueryEscape(cursor), nil, &out)
	return out, err
}

// CheckHomeReturn says which refs the way back of the repository at path would move back or remove. A guarded one is an
// ErrHomeMoveRefused with RefsBack. It changes no state of the repository.
func (c *Client) CheckHomeReturn(ctx context.Context, path string) (out api.HomeOpenCheck, err error) {
	err = c.long(ctx, nil, &out, path, "home-return", "check")
	return out, err
}

// CheckHomeMove is CheckHomeReturn for the open of the closed copy at the home of the move of the repository at path.
func (c *Client) CheckHomeMove(ctx context.Context, path string, m api.CheckHomeMove) (out api.HomeOpenCheck, err error) {
	err = c.long(ctx, m, &out, path, "home-move", "check")
	return out, err
}

// CloseHomeReturn closes the home of the repository at path for ever, in the hold of the run token at the home. After it
// nobody writes the repository until OpenHomeReturn. A repeat is no error.
func (c *Client) CloseHomeReturn(ctx context.Context, path, token string) error {
	return c.long(ctx, api.CloseHomeReturn{Token: token}, nil, path, "home-return", "close")
}

// OpenHomeReturn makes the server the home of the repository at path again, with the refs and the rules of the closed one.
func (c *Client) OpenHomeReturn(ctx context.Context, path string) error {
	return c.long(ctx, nil, nil, path, "home-return", "open")
}

// StartHomeReturn starts, at the home, the move of the repository at path back to the server of the key kid.
func (c *Client) StartHomeReturn(ctx context.Context, path, kid string) (out api.HomeMove, err error) {
	err = c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move"), api.StartHomeMove{Kid: kid}, &out)
	return out, err
}

// RekeyHome closes the closed repository at path towards another key. When the server of the old key opened already, a
// key of a third server makes two homes.
func (c *Client) RekeyHome(ctx context.Context, path string, k api.RekeyHome) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move", "key"), k, nil)
}

// CloseHome ends the time of the server as the home of the repository of the grant, which another server signs.
func (c *Client) CloseHome(ctx context.Context, h api.CloseHome) error {
	return c.do(ctx, http.MethodPost, "/v1/vcs/home/close", h, nil)
}

// LastHome reads the refs and the rules of a repository that is closed towards the key of the grant.
func (c *Client) LastHome(ctx context.Context) (out api.LastHome, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/vcs/home/last", nil, &out)
	return out, err
}

// ProveHomeCopy asks a closed repository, which has a permit for the key of the grant, what of the commits it holds with
// all that they reach. The proof goes on after the answer.
func (c *Client) ProveHomeCopy(ctx context.Context, p api.ProveHomeCopy) (out api.HomeCopyProof, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/vcs/home/prove", p, &out)
	return out, err
}

// OpenHomeCopy makes a closed repository, which has a permit for the key of the grant, the home again.
func (c *Client) OpenHomeCopy(ctx context.Context, o api.OpenHomeCopy) (out api.HomeOpenCheck, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/vcs/home/open", o, &out)
	return out, err
}

// HoldHomeMove holds the writes of the repository at path for a move, or ends the hold.
func (c *Client) HoldHomeMove(ctx context.Context, path string, h api.HoldHomeMove) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(path, "home-move", "hold"), h, nil)
}

// SwitchHomeMove makes the home of the move the home of the repository at path. A repeat after the switch is no error.
func (c *Client) SwitchHomeMove(ctx context.Context, path string, s api.SwitchHomeMove) error {
	return c.do(ctx, http.MethodPost, "/v1/repos"+segs(path, "home-move", "switch"), s, nil)
}

// AbandonHomeMove ends the move of the repository at path and changes nothing at the home.
func (c *Client) AbandonHomeMove(ctx context.Context, path string) (api.AbandonedHomeMove, error) {
	var out api.AbandonedHomeMove
	err := c.do(ctx, http.MethodDelete, "/v1/repos"+segs(path, "home-move"), nil, &out)
	return out, err
}

// DeleteRepo starts the delete of a repository, or reports on it. It returns true when the delete has finished
// (204) and false while it goes on (202). A path that never named a repository is ErrNotFound.
func (c *Client) DeleteRepo(ctx context.Context, path string) (bool, error) {
	if c.budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.budget)
		defer cancel()
	}
	resp, err := c.send(ctx, http.MethodDelete, "/v1/repos"+segs(path), nil, 0, "")
	if err != nil {
		return false, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent, nil
}

// Repos lists the repositories that the credential names, newest first, in pages until the end.
func (c *Client) Repos(ctx context.Context) ([]api.Repo, error) {
	all := []api.Repo{}
	for cursor := ""; ; {
		page, next, err := c.ReposPage(ctx, cursor, 0)
		if err != nil {
			return nil, err
		}
		all = append(all, page...)
		if next == "" {
			return all, nil
		}
		cursor = next
	}
}

// ReposPage returns up to limit of the repositories that the credential names, newest first, after cursor, and the
// cursor of the next page, which is empty at the end. An empty cursor starts at the newest, and a zero limit takes the
// default of the service.
func (c *Client) ReposPage(ctx context.Context, cursor string, limit int) ([]api.Repo, string, error) {
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out api.Repos
	err := c.do(ctx, http.MethodGet, "/v1/repos?"+q.Encode(), nil, &out)
	return out.Repos, out.Cursor, err
}

// Repo returns one repository.
func (c *Client) Repo(ctx context.Context, path string) (api.Repo, error) {
	var out api.Repo
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(path), nil, &out)
	return out, err
}

// CreateUserToken issues a per-user token. The text of the token is in the response and nowhere else.
func (c *Client) CreateUserToken(ctx context.Context, req api.CreateUserTokenRequest) (api.CreateUserTokenResponse, error) {
	var out api.CreateUserTokenResponse
	err := c.do(ctx, http.MethodPost, "/v1/tokens", req, &out)
	return out, err
}

// UserTokens lists the per-user tokens, newest first.
func (c *Client) UserTokens(ctx context.Context) ([]api.UserToken, error) {
	var out api.UserTokens
	err := c.do(ctx, http.MethodGet, "/v1/tokens", nil, &out)
	return out.Tokens, err
}

// RevokeUserToken revokes the token with id.
func (c *Client) RevokeUserToken(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/tokens"+segs(id), nil, nil)
}

// CreateKey registers a device key or the key of another server. The service derives the kid from the public key.
func (c *Client) CreateKey(ctx context.Context, req api.CreateKeyRequest) (api.CreateKeyResponse, error) {
	var out api.CreateKeyResponse
	err := c.do(ctx, http.MethodPost, "/v1/keys", req, &out)
	return out, err
}

// Keys lists the registered keys, revoked ones included.
func (c *Client) Keys(ctx context.Context) ([]api.Key, error) {
	var out api.Keys
	err := c.do(ctx, http.MethodGet, "/v1/keys", nil, &out)
	return out.Keys, err
}

// PutNodeKey registers the key of a node, or renews it, with a grant of the scope node-key. body and signature come from
// nodekey.Sign.
func (c *Client) PutNodeKey(ctx context.Context, body []byte, signature string) (api.NodeKey, error) {
	var out api.NodeKey
	err := c.do(ctx, http.MethodPost, "/v1/node-keys", api.NodeKeyRequest{Request: base64.StdEncoding.EncodeToString(body), Signature: signature}, &out)
	return out, err
}

// Bind binds the placement of the grant of the client to the node whose key signed that grant. ticket is a grant with the
// scope bind. It is not read when the placement is bound to this node, so a call can be sent again.
func (c *Client) Bind(ctx context.Context, workspace, ticket string) (api.Binding, error) {
	var out api.Binding
	err := c.do(ctx, http.MethodPut, "/v1/workspaces"+segs(workspace, "binding"), api.BindRequest{Ticket: ticket}, &out)
	return out, err
}

// SetKeyRepos replaces the repository texts of the key kid of another server.
func (c *Client) SetKeyRepos(ctx context.Context, kid string, repos []string) error {
	return c.do(ctx, http.MethodPut, "/v1/keys"+segs(kid, "repos"), api.KeyRepos{Repos: repos}, nil)
}

// RevokeKey revokes the key with kid. The kid of an agent, ak_ and 32 lowercase hex characters, is recorded even when no
// device registered it.
func (c *Client) RevokeKey(ctx context.Context, kid string) error {
	return c.do(ctx, http.MethodDelete, "/v1/keys"+segs(kid), nil, nil)
}

// Audit reads one page of the audit trail, newest first. An empty cursor starts at the newest entry; the returned
// cursor is empty after the last page. A limit of 0 takes the default of the service.
func (c *Client) Audit(ctx context.Context, f api.AuditFilter, cursor string, limit int) ([]api.AuditEntry, string, error) {
	q := url.Values{}
	for k, v := range map[string]string{"principal": f.Principal, "kid": f.Kid, "repo": f.Repo, "since": f.Since, "cursor": cursor} {
		if v != "" {
			q.Set(k, v)
		}
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out api.AuditPage
	err := c.do(ctx, http.MethodGet, "/v1/audit?"+q.Encode(), nil, &out)
	return out.Entries, out.Cursor, err
}

// Claim binds or raises the epoch of a workspace, and its placement within the epoch, and returns its stored state.
func (c *Client) Claim(ctx context.Context, workspace string, req api.ClaimRequest) (api.ClaimResponse, error) {
	var out api.ClaimResponse
	err := c.do(ctx, http.MethodPut, "/v1/workspaces"+segs(workspace, "claim"), req, &out)
	return out, err
}

// HomeActor returns who the home of a repository knows by id, the principal in the audit trail of that home. An ID that
// this server did not make is ErrNotFound.
func (c *Client) HomeActor(ctx context.Context, id string) (api.HomeActor, error) {
	var out api.HomeActor
	err := c.do(ctx, http.MethodGet, "/v1/home-actors"+segs(id), nil, &out)
	return out, err
}

// Flush stores the state of a workspace under its claim epoch.
func (c *Client) Flush(ctx context.Context, workspace string, req api.FlushRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/workspaces"+segs(workspace, "flush"), req, nil)
}

// DeleteWorkspace deletes a workspace. It is idempotent.
func (c *Client) DeleteWorkspace(ctx context.Context, workspace string) error {
	return c.do(ctx, http.MethodDelete, "/v1/workspaces"+segs(workspace), nil, nil)
}

// SetProtectedRefs replaces the protected ref patterns of repo, the repository text. A pattern is a ref name, or a
// prefix that ends in "*". An empty list protects nothing.
func (c *Client) SetProtectedRefs(ctx context.Context, repo string, patterns []string) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(repo, "protected-refs"), api.ProtectedRefs{Patterns: patterns}, nil)
}

// ProtectedRefs returns the protected ref patterns of repo, the repository text.
func (c *Client) ProtectedRefs(ctx context.Context, repo string) ([]string, error) {
	var out api.ProtectedRefs
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(repo, "protected-refs"), nil, &out)
	return out.Patterns, err
}

// SetFixedRefs replaces the fixed ref patterns of repo, the repository text. A ref that a pattern matches can be created
// and never moves or goes away after that. An empty list fixes nothing.
func (c *Client) SetFixedRefs(ctx context.Context, repo string, patterns []string) error {
	return c.do(ctx, http.MethodPut, "/v1/repos"+segs(repo, "fixed-refs"), api.ProtectedRefs{Patterns: patterns}, nil)
}

// FixedRefs returns the fixed ref patterns of repo, the repository text.
func (c *Client) FixedRefs(ctx context.Context, repo string) ([]string, error) {
	var out api.ProtectedRefs
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(repo, "fixed-refs"), nil, &out)
	return out.Patterns, err
}

// PositionCommit returns the commit at position n of the numbered ref of repo, the repository text, and the branch point
// of the ref. A ref that is not numbered, or a position that no commit holds, is ErrNotFound. While the positions of the
// ref are not all written it is ErrPositionsPending.
func (c *Client) PositionCommit(ctx context.Context, repo, ref string, n int64) (api.PositionCommit, error) {
	var out api.PositionCommit
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(repo, "positions", ref, strconv.FormatInt(n, 10)), nil, &out)
	return out, err
}

// CommitPosition returns the position of the commit on the numbered ref of repo, with the errors of PositionCommit.
func (c *Client) CommitPosition(ctx context.Context, repo, ref, commit string) (api.CommitPosition, error) {
	var out api.CommitPosition
	err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(repo, "commits", commit, "position")+"?ref="+url.QueryEscape(ref), nil, &out)
	return out, err
}

// Land lands the commits base..head of req on the ref of req. repo is the repository text of the grant, and the grant
// has the merge scope, or the write scope for an unprotected ref. The call waits for the result, at most
// DefaultLandBudget unless WithBudget sets another. A conflict is ErrLandConflict and ConflictPaths returns its paths.
// A land whose tree is not req.ExpectTree is ErrLandStale and StaleTree returns the tree that it would have made.
// An invalid range is ErrLandInvalid, a land that the server did not end in time is ErrLandTimeout, and a repeat of
// the same ID then returns the result once it exists.
func (c *Client) Land(ctx context.Context, repo string, req api.LandRequest) (api.LandResponse, error) {
	budget := c.budget
	if !c.set {
		budget = DefaultLandBudget
	}
	var out api.LandResponse
	err := c.doWithin(ctx, budget, http.MethodPost, "/v1/repos"+segs(repo, "lands"), req, &out)
	return out, err
}

// File returns the content of the file at path in the commit. repo is the repository text of the grant, and the grant
// has the read scope. A path that names no file is ErrPathNotFound, and a file over the server limit of 1 MiB is
// ErrObjectTooLarge.
func (c *Client) File(ctx context.Context, repo, commit, path string) ([]byte, error) {
	var out api.File
	if err := c.do(ctx, http.MethodGet, "/v1/repos"+segs(append([]string{repo, "files", commit}, strings.Split(path, "/")...)...), nil, &out); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(out.Data)
}

// LandTrial lands the changes of req one after the other on req.Tip without moving any ref, and returns one item for
// each change. It writes the objects that the lands make. repo is the repository text of the grant, and the grant has
// the merge or the write scope.
func (c *Client) LandTrial(ctx context.Context, repo string, req api.TrialRequest) (api.TrialResponse, error) {
	budget := c.budget
	if !c.set {
		budget = DefaultLandBudget
	}
	var out api.TrialResponse
	err := c.doWithin(ctx, budget, http.MethodPost, "/v1/repos"+segs(repo, "lands:trial"), req, &out)
	return out, err
}

// AckLand drops the stored result of the land id, which the caller has saved. The server keeps a result until the
// caller acknowledges it or 30 days pass, and a repeat of the id answers the result meanwhile. After the
// acknowledgment a repeat of the id is ErrLandAcknowledged and never lands again. A land that has no result yet is
// ErrLandPending, and an unknown id is ErrNotFound.
func (c *Client) AckLand(ctx context.Context, repo, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/repos"+segs(repo, "lands", id), nil, nil)
}

// FromLatest is the cursor of Events that starts after the newest event and returns none.
const FromLatest = "latest"

// Events returns up to limit ref events after cursor, and the cursor to pass next. An empty cursor starts at the
// first event, and FromLatest starts after the newest event and returns none. Zero limit takes the server default. Events of one ref arrive in order. ErrEventsPruned means
// retention removed events after the cursor, and the caller must read the refs again.
func (c *Client) Events(ctx context.Context, cursor string, limit int) ([]api.Event, string, error) {
	q := url.Values{}
	switch cursor {
	case "":
	case FromLatest:
		q.Set("from", "latest")
	default:
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out api.Events
	err := c.do(ctx, http.MethodGet, "/v1/events?"+q.Encode(), nil, &out)
	return out.Events, out.Cursor, err
}

// CreateSubscription registers a receiver of ref events. Its cursor starts at the newest event.
func (c *Client) CreateSubscription(ctx context.Context, req api.CreateSubscriptionRequest) (api.Subscription, error) {
	var out api.Subscription
	err := c.do(ctx, http.MethodPost, "/v1/subscriptions", req, &out)
	return out, err
}

// PutSubscription creates the subscription name, or replaces its receiver and keeps its cursors.
func (c *Client) PutSubscription(ctx context.Context, name string, req api.PutSubscriptionRequest) (api.Subscription, error) {
	var out api.Subscription
	err := c.do(ctx, http.MethodPut, "/v1/subscriptions"+segs(name), req, &out)
	return out, err
}

// Subscriptions lists the registered receivers.
func (c *Client) Subscriptions(ctx context.Context) ([]api.Subscription, error) {
	var out api.Subscriptions
	err := c.do(ctx, http.MethodGet, "/v1/subscriptions", nil, &out)
	return out.Subscriptions, err
}

// DeleteSubscription removes a receiver. An unknown id is ErrNotFound.
func (c *Client) DeleteSubscription(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/subscriptions"+segs(id), nil, nil)
}
