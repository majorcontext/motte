// Package d1test is an in-process fake of the D1 proxy protocol, backed by SQLite. It runs each batch in one
// transaction, rolls it back on a failing statement, and refuses a statement whose parameter count differs from the
// count that D1 binds.
package d1test

import (
	"bytes"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/tools/testcount"
	_ "modernc.org/sqlite"

	"go.majorcontext.com/motte/meta/d1"
)

// The limits of D1 that the fake enforces: the bytes of a statement, its bound parameters, a bound string or blob, and the
// statements of one request. It also bounds what one request binds, to the memory of the Worker: the D1 binding turns a
// bound blob into an array of numbers, so a request binds at most maxBlobs of blobs, and at most maxBound of values.
const (
	maxSQL    = 100_000
	maxParams = 100
	maxValue  = 2_000_000
	maxBatch  = 1000
	maxBlobs  = 2 << 20
	maxBound  = 10 << 20
)

// Token is the bearer secret of the fake.
const Token = "d1test-secret"

// Start serves a database with the schema that d1.Open migrates to and returns the address of the fake. The server
// stops with the test. A package that calls it calls testcount.Run from its TestMain.
func Start(t testing.TB) string {
	t.Helper()
	url, _ := StartPausable(t)
	return url
}

// Pause arms one pause for the next batch request: the request stops before its first statement runs, reached closes
// when it has stopped, and release lets it go on.
type Pause func() (reached <-chan struct{}, release func())

// PauseAt is Pause before the statement with index n of the next batch request, after the statements before it ran
// in the open transaction of the batch.
type PauseAt func(n int) (reached <-chan struct{}, release func())

// StartPausable is Start with a Pause for the batch requests.
func StartPausable(t testing.TB) (string, Pause) {
	t.Helper()
	url, at := StartPausableAt(t)
	return url, func() (<-chan struct{}, func()) { return at(0) }
}

// StartPausableAt is Start with a PauseAt for the batch requests.
func StartPausableAt(t testing.TB) (string, PauseAt) {
	t.Helper()
	testcount.Add(t, testcount.Servers)
	db, err := sql.Open("sqlite", "file:"+strings.ReplaceAll(t.Name(), "/", "_")+"?mode=memory&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	f := &fake{db: db}
	pause := func(n int) (<-chan struct{}, func()) {
		g := &gate{at: n, reached: make(chan struct{}), release: make(chan struct{})}
		f.gate.Store(g)
		return g.reached, func() { close(g.release) }
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /batch", f.batch)
	mux.HandleFunc("POST /query", f.query)
	url, stop := serve(f.auth(mux))
	t.Cleanup(func() { stop(); _ = db.Close() })
	if err := f.migrate(url); err != nil {
		t.Fatal(err)
	}
	return url, pause
}

// scheme is the scheme of the address of a fake. Its requests reach the handler without a socket, because under the race
// detector a round trip over loopback costs more than the statements that it carries.
const scheme = "d1test"

func init() { http.DefaultTransport.(*http.Transport).RegisterProtocol(scheme, &fakes) }

var fakes transport

type transport struct {
	mu   sync.Mutex
	n    int
	byID map[string]*server
}

type server struct {
	http.Handler
	running sync.WaitGroup
}

// serve returns the address of h and a stop that refuses new requests and waits for the ones that run.
func serve(h http.Handler) (string, func()) {
	s := &server{Handler: h}
	fakes.mu.Lock()
	defer fakes.mu.Unlock()
	if fakes.byID == nil {
		fakes.byID = map[string]*server{}
	}
	fakes.n++
	id := fmt.Sprint(fakes.n)
	fakes.byID[id] = s
	return scheme + "://" + id, func() {
		fakes.mu.Lock()
		delete(fakes.byID, id)
		fakes.mu.Unlock()
		s.running.Wait()
	}
}

// RoundTrip returns at the end of the context of r, as a connection does, while the handler can still run. The handler owns
// the body of r.
func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body == nil {
		r = r.WithContext(r.Context())
		r.Body = http.NoBody
	}
	answer := make(chan *http.Response, 1)
	t.mu.Lock()
	s := t.byID[r.URL.Host]
	if s == nil {
		t.mu.Unlock()
		_ = r.Body.Close()
		return nil, fmt.Errorf("d1test: no fake at %s", r.URL)
	}
	s.running.Go(func() {
		defer func() { _ = r.Body.Close() }()
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		resp := w.Result()
		resp.Body = &answerBody{resp.Body, r.Context()}
		answer <- resp
	})
	t.mu.Unlock()
	select {
	case resp := <-answer:
		return resp, nil
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
}

// answerBody ends with the context of its request.
type answerBody struct {
	io.ReadCloser
	ctx context.Context
}

func (b *answerBody) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	return b.ReadCloser.Read(p)
}

// schema is the database that d1.Open leaves in a fake, made once for each process. Under the race detector SQLite
// parses the whole schema again after each statement of a migration, which makes a migration for each fake slow.
var schema struct {
	once sync.Once
	db   []byte
	err  error
}

func (f *fake) migrate(url string) error {
	made := false
	schema.once.Do(func() {
		made = true
		if _, schema.err = d1.Open(context.Background(), url, Token); schema.err != nil {
			return
		}
		schema.err = f.raw(func(c sqliteConn) (err error) {
			schema.db, err = c.Serialize()
			return err
		})
	})
	if schema.err != nil || made {
		return schema.err
	}
	return f.raw(func(c sqliteConn) error { return c.Deserialize(schema.db) })
}

type sqliteConn interface {
	Serialize() ([]byte, error)
	Deserialize([]byte) error
}

func (f *fake) raw(fn func(sqliteConn) error) error {
	c, err := f.db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	return c.Raw(func(dc any) error { return fn(dc.(sqliteConn)) })
}

type gate struct {
	at               int
	reached, release chan struct{}
}

func (g *gate) wait(i int) {
	if g != nil && g.at == i {
		close(g.reached)
		<-g.release
	}
}

type fake struct {
	db       *sql.DB
	gate     atomic.Pointer[gate]
	prepared sync.Map
}

// prepare returns the one prepared statement of a text, because under the race detector the parse of a statement costs
// more than its run. It returns nil for a text that SQLite refuses, whose error belongs to the turn of the statement.
func (f *fake) prepare(ctx context.Context, text string) *sql.Stmt {
	if st, ok := f.prepared.Load(text); ok {
		return st.(*sql.Stmt)
	}
	st, err := f.db.PrepareContext(ctx, text)
	if err != nil {
		return nil
	}
	f.prepared.Store(text, st)
	return st
}

func (f *fake) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+Token)) != 1 {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statement struct {
	SQL    string `json:"sql"`
	Params []any  `json:"params"`
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	return dec.Decode(v)
}

func (f *fake) batch(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Statements []statement `json:"statements"`
	}
	if err := decode(r, &in); err != nil {
		reply(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if len(in.Statements) > maxBatch {
		reply(w, http.StatusBadRequest, map[string]any{"error": fmt.Sprintf("D1_ERROR: too many queries in one invocation: %d", len(in.Statements))})
		return
	}
	g := f.gate.Swap(nil)
	if g != nil && g.at == 0 {
		g.wait(0)
		g = nil
	}
	var blobs, bound int
	for _, st := range in.Statements {
		for _, p := range st.Params {
			switch v := param(p).(type) {
			case []byte:
				blobs, bound = blobs+len(v), bound+len(v)
			case string:
				bound += len(v)
			}
		}
	}
	if blobs > maxBlobs || bound > maxBound {
		reply(w, http.StatusBadRequest, map[string]any{"error": fmt.Sprintf("Worker exceeded memory limit: request binds %d bytes of blobs and %d bytes in all", blobs, bound)})
		return
	}
	prepared := make([]*sql.Stmt, len(in.Statements))
	for i, s := range in.Statements {
		prepared[i] = f.prepare(r.Context(), s.SQL)
	}
	tx, err := f.db.BeginTx(r.Context(), nil)
	if err != nil {
		reply(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	results := make([]result, 0, len(in.Statements))
	for i, s := range in.Statements {
		g.wait(i)
		var db execer = text{tx, s.SQL}
		if prepared[i] != nil {
			db = tx.StmtContext(r.Context(), prepared[i])
		}
		res, err := run(r.Context(), db, s)
		if err != nil {
			_ = tx.Rollback()
			reply(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		results = append(results, res)
	}
	if err := tx.Commit(); err != nil {
		reply(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	reply(w, http.StatusOK, map[string]any{"results": results})
}

func (f *fake) query(w http.ResponseWriter, r *http.Request) {
	var s statement
	if err := decode(r, &s); err != nil {
		reply(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	var db execer = text{f.db, s.SQL}
	if st := f.prepare(r.Context(), s.SQL); st != nil {
		db = st
	}
	res, err := run(r.Context(), db, s)
	if err != nil {
		reply(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	reply(w, http.StatusOK, res)
}

type result struct {
	Rows    [][]any `json:"rows"`
	Changes int64   `json:"changes"`
}

type execer interface {
	ExecContext(context.Context, ...any) (sql.Result, error)
	QueryContext(context.Context, ...any) (*sql.Rows, error)
}

type text struct {
	db interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}
	sql string
}

func (t text) ExecContext(ctx context.Context, args ...any) (sql.Result, error) {
	return t.db.ExecContext(ctx, t.sql, args...)
}

func (t text) QueryContext(ctx context.Context, args ...any) (*sql.Rows, error) {
	return t.db.QueryContext(ctx, t.sql, args...)
}

var paramCounts sync.Map

// paramCount keeps d1.ParamCount of each text.
func paramCount(text string) int {
	if n, ok := paramCounts.Load(text); ok {
		return n.(int)
	}
	n := d1.ParamCount(text)
	paramCounts.Store(text, n)
	return n
}

func run(ctx context.Context, db execer, s statement) (result, error) {
	if want := paramCount(s.SQL); len(s.Params) != want {
		return result{}, fmt.Errorf("D1_ERROR: wrong number of parameter bindings: got %d, want %d", len(s.Params), want)
	}
	if len(s.SQL) > maxSQL || len(s.Params) > maxParams {
		return result{}, fmt.Errorf("D1_ERROR: statement of %d bytes and %d parameters is over the limit", len(s.SQL), len(s.Params))
	}
	args := make([]any, len(s.Params))
	for i, p := range s.Params {
		args[i] = param(p)
		switch v := args[i].(type) {
		case []byte:
			if len(v) > maxValue {
				return result{}, fmt.Errorf("D1_ERROR: string or blob too big: %d bytes", len(v))
			}
		case string:
			if len(v) > maxValue {
				return result{}, fmt.Errorf("D1_ERROR: string or blob too big: %d bytes", len(v))
			}
		}
	}
	head := strings.ToUpper(strings.TrimSpace(s.SQL))
	if !strings.HasPrefix(head, "SELECT") && !strings.Contains(head, "RETURNING") {
		res, err := db.ExecContext(ctx, args...)
		if err != nil {
			return result{}, err
		}
		n, err := res.RowsAffected()
		return result{Rows: [][]any{}, Changes: n}, err
	}
	rows, err := db.QueryContext(ctx, args...)
	if err != nil {
		return result{}, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return result{}, err
	}
	out := result{Rows: [][]any{}}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return result{}, err
		}
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				vals[i] = map[string]string{"$blob": base64.StdEncoding.EncodeToString(b)}
			}
		}
		out.Rows = append(out.Rows, vals)
	}
	if err := rows.Err(); err != nil {
		return result{}, err
	}
	if !strings.HasPrefix(head, "SELECT") {
		out.Changes = int64(len(out.Rows))
	}
	return out, nil
}

func param(p any) any {
	switch v := p.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
		f, _ := v.Float64()
		return f
	case map[string]any:
		b, _ := base64.StdEncoding.DecodeString(fmt.Sprint(v["$blob"]))
		if b == nil {
			b = []byte{}
		}
		return b
	}
	return p
}

func reply(w http.ResponseWriter, code int, v any) {
	var buf bytes.Buffer
	_ = json.NewEncoder(&buf).Encode(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(buf.Bytes())
}
