package urlsource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/majorcontext/motte/internal/vfs/grantsource"
)

const (
	RefreshBefore = 15 * time.Second
	fetchAttempts = 5
	fetchBackoff  = time.Second
	maxResponse   = 64 << 10
)

type URLSource struct {
	url    string
	bearer func() (string, error)
	hc     *http.Client
	now    func() time.Time

	mu     sync.Mutex
	tok    string
	exp    time.Time
	flight *flight
}

type flight struct {
	done chan struct{}
	tok  string
	exp  time.Time
	err  error
}

func New(url string, bearer func() (string, error), hc *http.Client) *URLSource {
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}
	h := *hc
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	hc = &h
	return &URLSource{url: url, bearer: bearer, hc: hc, now: time.Now}
}

func FromEnv(url, bearer, bearerFile string) (*URLSource, error) {
	if url == "" {
		return nil, nil
	}
	switch {
	case bearer != "" && bearerFile != "":
		return nil, errors.New("set only one of MOTTE_VFS_GRANT_BEARER and MOTTE_VFS_GRANT_BEARER_FILE")
	case bearer == "" && bearerFile == "":
		return nil, errors.New("MOTTE_VFS_GRANT_URL needs MOTTE_VFS_GRANT_BEARER or MOTTE_VFS_GRANT_BEARER_FILE")
	}
	read := func() (string, error) { return bearer, nil }
	if bearerFile != "" {
		read = func() (string, error) {
			raw, err := os.ReadFile(bearerFile)
			if err != nil {
				return "", err
			}
			if t := strings.TrimSpace(string(raw)); t != "" {
				return t, nil
			}
			return "", errors.New("the bearer file is empty")
		}
	}
	return New(url, read, nil), nil
}

var _ grantsource.Source = (*URLSource)(nil)

func (u *URLSource) Grant(ctx context.Context) (string, error) {
	u.mu.Lock()
	if u.tok != "" && u.now().Add(RefreshBefore).Before(u.exp) {
		tok := u.tok
		u.mu.Unlock()
		return tok, nil
	}
	f := u.flight
	if f == nil {
		f = &flight{done: make(chan struct{})}
		u.flight = f
		go u.run(f)
	}
	if u.tok != "" && u.now().Before(u.exp) {
		tok := u.tok
		u.mu.Unlock()
		return tok, nil
	}
	u.mu.Unlock()
	select {
	case <-f.done:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if f.err == nil {
		return f.tok, nil
	}
	return "", f.err
}

func (u *URLSource) run(f *flight) {
	f.tok, f.exp, f.err = u.fetchWithRetry()
	u.mu.Lock()
	if f.err == nil {
		u.tok, u.exp = f.tok, f.exp
	}
	u.flight = nil
	u.mu.Unlock()
	close(f.done)
}

func (u *URLSource) fetchWithRetry() (string, time.Time, error) {
	var err error
	wait := fetchBackoff
	for i := 0; i < fetchAttempts; i++ {
		if i > 0 {
			time.Sleep(wait)
			wait *= 2
		}
		var tok string
		var exp time.Time
		if tok, exp, err = u.fetch(); err == nil {
			return tok, exp, nil
		}
	}
	return "", time.Time{}, fmt.Errorf("grant url: %w", err)
}

func (u *URLSource) fetch() (string, time.Time, error) {
	bearer, err := u.bearer()
	if err != nil {
		return "", time.Time{}, err
	}
	req, err := http.NewRequest(http.MethodPost, u.url, nil)
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	resp, err := u.hc.Do(req)
	if err != nil {
		return "", time.Time{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("status %d", resp.StatusCode)
	}
	var body struct {
		Grant string `json:"grant"`
		Exp   int64  `json:"exp"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return "", time.Time{}, err
	}
	if len(raw) > maxResponse {
		return "", time.Time{}, errors.New("response is too long")
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return "", time.Time{}, fmt.Errorf("response: %w", err)
	}
	exp := time.Unix(body.Exp, 0)
	if body.Grant == "" || !u.now().Before(exp) {
		return "", time.Time{}, errors.New("response holds no grant that is still valid")
	}
	return body.Grant, exp, nil
}
