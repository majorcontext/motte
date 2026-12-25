// Package d1 is the Cloudflare D1 backend of meta.Store. D1 has no wire protocol, so the backend speaks the HTTP and
// JSON protocol of docs/architecture.md "D1 proxy protocol" to a Worker that holds the D1 binding. Each write is one
// batch, which D1 runs as one transaction, and each read is one query.
package d1

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// Stmt is one SQL statement with its bound parameters.
type Stmt struct {
	SQL    string `json:"sql"`
	Params []any  `json:"params"`
}

// Result is the answer to one statement: the rows that it returned, as arrays in column order, and the rows that it
// changed.
type Result struct {
	Rows    []Row `json:"rows"`
	Changes int64 `json:"changes"`
}

// StatementError is a request that D1 refuses. D1 does not name the failing statement of a batch. No statement of the
// batch applied.
type StatementError struct{ Message string }

func (e *StatementError) Error() string { return "d1: refused: " + e.Message }

// Client calls the proxy.
type Client struct {
	url, token  string
	http        *http.Client
	maxResponse int64
}

// DefaultMaxResponse is the largest response that a client reads. It is sized for one chunk of a manifest, base64 and
// JSON included, with room for the results of a batch.
const DefaultMaxResponse = 16 << 20

// NewClient returns a client of the proxy at url. It sends token as a bearer secret.
func NewClient(url, token string) *Client {
	return &Client{url: strings.TrimRight(url, "/"), token: token, http: http.DefaultClient, maxResponse: DefaultMaxResponse}
}

type errorBody struct {
	Error string `json:"error"`
}

// Batch runs the statements as one transaction. It returns one result for each statement.
func (c *Client) Batch(ctx context.Context, stmts []Stmt) ([]Result, error) {
	var out struct {
		Results []Result `json:"results"`
	}
	enc, err := encodeAll(stmts)
	if err != nil {
		return nil, err
	}
	if err := c.post(ctx, "/batch", map[string]any{"statements": enc}, &out); err != nil {
		return nil, err
	}
	if len(out.Results) != len(stmts) {
		return nil, fmt.Errorf("d1: batch of %d statements answered %d results", len(stmts), len(out.Results))
	}
	return out.Results, nil
}

// Query runs one statement and returns its rows.
func (c *Client) Query(ctx context.Context, s Stmt) (Result, error) {
	var out Result
	enc, err := encode(s)
	if err != nil {
		return out, err
	}
	err = c.post(ctx, "/query", enc, &out)
	return out, err
}

func (c *Client) post(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("d1: %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResponse+1))
	if err != nil {
		return fmt.Errorf("d1: %s: %w", path, err)
	}
	if int64(len(raw)) > c.maxResponse {
		return fmt.Errorf("d1: %s: response is over %d bytes", path, c.maxResponse)
	}
	if resp.StatusCode == http.StatusBadRequest {
		var e errorBody
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			return &StatementError{Message: e.Error}
		}
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("d1: %s: status %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(out)
}

func encodeAll(stmts []Stmt) ([]Stmt, error) {
	out := make([]Stmt, len(stmts))
	for i, s := range stmts {
		var err error
		if out[i], err = encode(s); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MaxInt is the largest integer that D1 holds exactly through its Worker binding, which reads and writes a JSON number
// as a double. The backend refuses an integer outside ±MaxInt.
const MaxInt = 1<<53 - 1

// encode turns a parameter that JSON cannot carry into its wire form: a blob is {"$blob": base64} and a bool is 0 or 1.
// It refuses an integer that a double does not hold.
func encode(s Stmt) (Stmt, error) {
	params := make([]any, len(s.Params))
	for i, p := range s.Params {
		switch v := p.(type) {
		case []byte:
			params[i] = map[string]string{"$blob": base64.StdEncoding.EncodeToString(v)}
		case bool:
			params[i] = map[bool]int{false: 0, true: 1}[v]
		case int, int64, uint64:
			n, ok := safeInt(v)
			if !ok {
				return Stmt{}, fmt.Errorf("d1: integer %v is outside ±%d, which D1 cannot hold exactly", v, int64(MaxInt))
			}
			params[i] = n
		default:
			params[i] = p
		}
	}
	return Stmt{SQL: s.SQL, Params: params}, nil
}

func safeInt(v any) (int64, bool) {
	var n int64
	switch x := v.(type) {
	case int:
		n = int64(x)
	case int64:
		n = x
	case uint64:
		if x > MaxInt {
			return 0, false
		}
		n = int64(x)
	}
	return n, n >= -MaxInt && n <= MaxInt
}

// ParamCount is the number of parameters that D1 needs to bind for sql: the highest number of a `?N` placeholder, or
// the count of bare `?` placeholders. D1 refuses a statement with another count.
func ParamCount(sql string) int {
	highest, bare := 0, 0
	for {
		_, rest, found := strings.Cut(sql, "?")
		if !found {
			return max(highest, bare)
		}
		sql = strings.TrimLeft(rest, "0123456789")
		if digits := rest[:len(rest)-len(sql)]; digits == "" {
			bare++
		} else if n, _ := strconv.Atoi(digits); n > highest {
			highest = n
		}
	}
}

// Q builds a statement from sql and args. It drops the arguments that no placeholder of sql uses, because the
// statements of a batch share one argument list.
func Q(sql string, args ...any) Stmt {
	return Stmt{SQL: sql, Params: args[:min(len(args), ParamCount(sql))]}
}
