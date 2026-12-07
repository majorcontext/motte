package urlsource

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/vfs/grantsource"
	"github.com/majorcontext/motte/internal/vfs/grantsource/grantsourcetest"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func reply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}
}

func TestURLSourceRefreshesOncePerPeriodAndNeverPresentsAnExpiredGrant(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var fetches atomic.Int64
		exps := map[string]int64{}
		var mu sync.Mutex
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer b1" || r.ContentLength > 0 {
				return reply(400, ""), nil
			}
			n := fetches.Add(1)
			exp := time.Now().Add(time.Minute).Unix()
			tok := fmt.Sprintf("tok%d", n)
			mu.Lock()
			exps[tok] = exp
			mu.Unlock()
			return reply(200, fmt.Sprintf(`{"grant":%q,"exp":%d}`, tok, exp)), nil
		})}
		u := New("http://grants.invalid/g", func() (string, error) { return "b1", nil }, hc)
		ctx := context.Background()
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := u.Grant(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if n := fetches.Load(); n != 1 {
			t.Fatalf("%d fetches for 8 concurrent calls, want 1", n)
		}
		for elapsed := time.Duration(0); elapsed < 10*time.Minute; elapsed += 5 * time.Second {
			tok, err := u.Grant(ctx)
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			left := time.Unix(exps[tok], 0).Sub(time.Now())
			mu.Unlock()
			if left <= 0 || left > time.Minute {
				t.Fatalf("at %v the grant has %v left, want more than 0 and at most 60s", elapsed, left)
			}
			time.Sleep(5 * time.Second)
		}
		if n := fetches.Load(); n != 14 {
			t.Errorf("%d fetches in 10 minutes, want 14: one at the start and one each 45 seconds", n)
		}
	})
}

func TestURLSourceRetriesAFailedFetchAndFailsWhenNoValidGrantRemains(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		failUntil := int64(3)
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) <= failUntil {
				return reply(503, ""), nil
			}
			return reply(200, fmt.Sprintf(`{"grant":"g","exp":%d}`, time.Now().Add(time.Minute).Unix())), nil
		})}
		u := New("http://grants.invalid/g", func() (string, error) { return "b", nil }, hc)
		start := time.Now()
		tok, err := u.Grant(context.Background())
		if err != nil || tok != "g" || time.Since(start) != 7*time.Second {
			t.Fatalf("tok %q err %v after %v, want g after waits of 1, 2 and 4 seconds", tok, err, time.Since(start))
		}
		time.Sleep(2 * time.Minute)
		failUntil = 1 << 30
		if _, err := u.Grant(context.Background()); err == nil {
			t.Error("a call with no valid grant and a failing URL succeeded")
		}
	})
}

func TestURLSourceKeepsAGrantThatIsStillValidWhenARefreshFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var down atomic.Bool
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if down.Load() {
				return reply(500, ""), nil
			}
			return reply(200, fmt.Sprintf(`{"grant":"g","exp":%d}`, time.Now().Add(time.Minute).Unix())), nil
		})}
		u := New("http://grants.invalid/g", func() (string, error) { return "b", nil }, hc)
		if _, err := u.Grant(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Second)
		down.Store(true)
		if tok, err := u.Grant(context.Background()); err != nil || tok != "g" {
			t.Errorf("tok %q err %v, want the cached grant that has 10 s left", tok, err)
		}
		time.Sleep(time.Minute)
	})
}

func TestResolveURLChecksItsEnvironment(t *testing.T) {
	t.Parallel()
	if f, err := FromEnv("", "b", ""); f != nil || err != nil {
		t.Errorf("no url: %v %v", f != nil, err)
	}
	for name, a := range map[string][3]string{"no bearer": {"http://x", "", ""}, "both": {"http://x", "b", "/f"}} {
		if _, err := FromEnv(a[0], a[1], a[2]); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if f, err := FromEnv("http://x", "b", ""); f == nil || err != nil {
		t.Errorf("bearer text: %v", err)
	}
}

func TestConformance(t *testing.T) {
	t.Parallel()
	grantsourcetest.Run(t, func(t *testing.T, env grantsourcetest.Env) grantsource.Source {
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			tok, err := env.Signer.Mint(grant.Claims{Scope: env.Scope, Repo: env.Repo, Exp: time.Now().Add(grant.ShortLife).Unix()})
			if err != nil {
				return nil, err
			}
			return reply(200, fmt.Sprintf(`{"grant":%q,"exp":%d}`, tok, time.Now().Add(grant.ShortLife).Unix())), nil
		})}
		return New("http://grants.invalid/g", func() (string, error) { return "b", nil }, hc)
	})
}

func TestARedirectIsAnErrorAndCarriesNoBearer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var seen []string
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			seen = append(seen, r.URL.String())
			resp := reply(302, "")
			resp.Header.Set("Location", "http://other.invalid/g")
			return resp, nil
		})}
		u := New("http://grants.invalid/g", func() (string, error) { return "b", nil }, hc)
		if _, err := u.Grant(context.Background()); err == nil {
			t.Error("a redirect was followed")
		}
		for _, s := range seen {
			if s != "http://grants.invalid/g" {
				t.Errorf("request to %s", s)
			}
		}
	})
}

func TestAResponseWithTrailingTextOrOverTheLimitIsAnError(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{"trailing": `{"grant":"g","exp":%d} x`, "second document": `{"grant":"g","exp":%d}{}`, "too long": `{"grant":"g","exp":%d,"pad":"` + strings.Repeat("a", maxResponse) + `"}`} {
		synctest.Test(t, func(t *testing.T) {
			hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				return reply(200, fmt.Sprintf(body, time.Now().Add(time.Minute).Unix())), nil
			})}
			if _, err := New("http://grants.invalid/g", func() (string, error) { return "b", nil }, hc).Grant(context.Background()); err == nil {
				t.Errorf("%s: accepted", name)
			}
		})
	}
}
