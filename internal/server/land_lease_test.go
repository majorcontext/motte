package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/fs"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
	"github.com/majorcontext/motte/signing"
)

const batchLease = 6 * time.Second

// slowBucket runs hook before each write of an object.
type slowBucket struct {
	bucket.Store
	hook *atomic.Pointer[func(context.Context)]
}

func (b slowBucket) Unwrap() bucket.Store { return b.Store }

func (b slowBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if h := b.hook.Load(); h != nil {
		(*h)(ctx)
	}
	return b.Store.Create(ctx, key, data)
}

type slowMeta struct {
	*sqlite.Store
	hook *atomic.Pointer[func(context.Context)]
}

func (m slowMeta) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	if h := m.hook.Load(); h != nil {
		(*h)(ctx)
	}
	return m.Store.Manifest(ctx, repo)
}

type slowRanges struct {
	bucket.Store
	hook *atomic.Pointer[func(context.Context)]
}

func (b slowRanges) Unwrap() bucket.Store { return b.Store }

func (b slowRanges) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if h := b.hook.Load(); h != nil {
		(*h)(ctx)
	}
	return b.Store.GetRange(ctx, key, off, n)
}

// leaseBubble is a server whose writes of objects run a hook, with the commits root, c1 and c2, and main at c1.
type leaseBubble struct {
	t          *testing.T
	srv        *server.Server
	meta       *sqlite.Store
	hook       *atomic.Pointer[func(context.Context)]
	manifest   *atomic.Pointer[func(context.Context)]
	ranges     *atomic.Pointer[func(context.Context)]
	merge      *client.Client
	cfg        server.Config
	mint       func(grant.Scope) string
	root, c1   string
	c2         string
	stopServer func()
}

func newLeaseBubble(t *testing.T) *leaseBubble {
	t.Helper()
	ctx := context.Background()
	db, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	root, err := fs.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pub := key.Public()
	b := &leaseBubble{t: t, meta: db, hook: new(atomic.Pointer[func(context.Context)]), manifest: new(atomic.Pointer[func(context.Context)]), ranges: new(atomic.Pointer[func(context.Context)])}
	b.cfg = server.Config{
		Meta: slowMeta{db, b.manifest}, Bucket: slowBucket{slowRanges{root.Bucket("motte"), b.ranges}, b.hook}, WalkRefs: []string{}, Events: server.EventsConfig{Instance: "a"},
		Lands:    server.LandsConfig{Lease: batchLease, Poll: time.Second, Timeout: 30 * time.Second},
		Verifier: grant.NewVerifier(grant.Key{Kid: "cp", Public: pub, Scopes: []grant.Scope{grant.ScopeImport, grant.ScopeMerge, grant.ScopeRead}}),
	}
	b.srv = server.New(b.cfg)
	run, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { _ = b.srv.Run(run); close(done) }()
	b.stopServer = func() { cancel(); <-done; b.srv.Close() }
	b.mint = func(s grant.Scope) string {
		c := grant.Claims{Scope: s, Repo: repoText, Exp: time.Now().Add(time.Minute).Unix()}
		if s == grant.ScopeMerge {
			c.Refs = []string{"*"}
		}
		tok, err := grant.Signer{Kid: "cp", Key: key}.Mint(c)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	var o objSet
	b.root = o.commit(nil, "", "root")
	b.c1 = o.commit(map[string]string{"f1": "1"}, "", "one", b.root)
	b.c2 = o.commit(map[string]string{"f2": "2"}, "", "two", b.root)
	pack, idx, _ := gitpack.Build(o.objs)
	sum := sha256.Sum256(pack)
	if err := importPack(b.srv.Handler(), b.mint(grant.ScopeImport), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	h := b.srv.Handler()
	b.merge = client.New("http://motte.invalid", client.StaticGrant(b.mint(grant.ScopeMerge)), client.WithHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Result(), nil
	})}))
	if _, err := b.merge.SwapRef(ctx, "main", 0, b.root); err != nil {
		t.Fatal(err)
	}
	if _, err := b.merge.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: b.root, Head: b.c1}); err != nil {
		t.Fatal(err)
	}
	return b
}

// importPack uses a socket: the import route needs a connection that a recorder lacks.
func importPack(h http.Handler, tok, id string, idx, pack []byte) error {
	ts := httptest.NewServer(h)
	defer ts.Close()
	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	return client.New(ts.URL, client.StaticGrant(tok), client.WithHTTPClient(hc)).ImportPack(context.Background(), id, idx, pack)
}

func (b *leaseBubble) tip() string {
	r, err := b.merge.Ref(context.Background(), "main")
	if err != nil {
		b.t.Fatal(err)
	}
	return r.Commit
}

func TestABatchLongerThanTheLeaseStillLands(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newLeaseBubble(t)
		var once atomic.Bool
		slow := func(context.Context) {
			if once.CompareAndSwap(false, true) {
				time.Sleep(4 * batchLease)
				now := time.Now()
				if _, err := b.meta.AcquireLandLease(context.Background(), repoText, "main", "probe", now, now.Add(time.Second)); err == nil {
					t.Error("the lease ended during the batch")
				}
			}
		}
		b.hook.Store(&slow)
		got, err := b.merge.Land(context.Background(), repoText, api.LandRequest{Ref: "main", Base: b.root, Head: b.c2})
		if err != nil || got.Tip != b.tip() || got.Tip == b.c1 {
			t.Errorf("land = %+v, %v, want the merge on main: the lease outlasts a batch that renews it", got, err)
		}
		b.stopServer()
	})
}

type warmKey struct{}

func TestALandReturnsAfterItsWarmReadsEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newLeaseBubble(t)
		var running atomic.Int32
		slow := func(ctx context.Context) {
			if ctx.Value(warmKey{}) != nil {
				running.Add(1)
				defer running.Add(-1)
				time.Sleep(time.Minute)
			}
		}
		b.manifest.Store(&slow)
		ctx := context.WithValue(context.Background(), warmKey{}, true)
		if _, err := b.merge.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: b.root, Head: b.c2}); err != nil {
			t.Fatal(err)
		}
		if n := running.Load(); n != 0 {
			t.Errorf("%d warm reads of a land ran after the land returned, want 0", n)
		}
		b.stopServer()
	})
}

func TestCloseEndsASharedLoadThatItsRequestLeft(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newLeaseBubble(t)
		replica := server.New(b.cfg)
		h := replica.Handler()
		read := client.New("http://motte.invalid", client.StaticGrant(b.mint(grant.ScopeRead)), client.WithHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			return rec.Result(), nil
		})}))
		var running atomic.Int32
		started := make(chan struct{}, 1)
		hold := func(ctx context.Context) {
			running.Add(1)
			defer running.Add(-1)
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Minute):
			}
		}
		b.ranges.Store(&hold)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = read.Object(ctx, b.c2)
		}()
		select {
		case <-started:
		case <-time.After(time.Hour):
			t.Fatal("the read of the replica made no bucket read")
		}
		cancel()
		<-done
		replica.Close()
		if n := running.Load(); n != 0 {
			t.Errorf("%d bucket reads of a shared load ran after Close returned, want 0", n)
		}
		b.ranges.Store(nil)
		b.stopServer()
	})
}

func TestABatchThatLostItsLeaseMovesNoRef(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newLeaseBubble(t)
		ctx := context.Background()
		var taken atomic.Bool
		slow := func(context.Context) {
			if taken.CompareAndSwap(false, true) {
				_ = b.meta.ReleaseLandLease(ctx, repoText, "main", "a")
				if _, err := b.meta.AcquireLandLease(ctx, repoText, "main", "thief", time.Now(), time.Now().Add(time.Hour)); err != nil {
					t.Error(err)
				}
			}
			time.Sleep(4 * batchLease)
		}
		b.hook.Store(&slow)
		_, err := b.merge.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: b.root, Head: b.c2})
		if !errors.Is(err, client.ErrLandTimeout) || b.tip() != b.c1 {
			t.Errorf("land = %v, main = %s, want a timeout and main at %s: a lost lease moves no ref", err, b.tip(), b.c1)
		}
		b.stopServer()
	})
}
