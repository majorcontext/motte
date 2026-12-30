package landroutes_test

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

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/signing"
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
	return client.New(ts.URL, client.StaticGrant(tok), client.WithHTTPClient(hc), client.WithBudget(0)).ImportPack(context.Background(), id, idx, pack)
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

// downMeta fails the lease calls of one replica while down is set, as a lost connection does, and runs hook before a
// read of a ref that follows a claim of lands.
type downMeta struct {
	*sqlite.Store
	down    *atomic.Bool
	claimed *atomic.Bool
	hook    *atomic.Pointer[func(context.Context)]
}

func (m downMeta) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	if m.down.Load() {
		return time.Time{}, errors.New("no connection to the database")
	}
	return m.Store.AcquireLandLease(ctx, repo, ref, owner, now, until)
}

func (m downMeta) ClaimLands(ctx context.Context, repo, ref, owner string, now time.Time, limit int) ([]meta.LandItem, error) {
	items, err := m.Store.ClaimLands(ctx, repo, ref, owner, now, limit)
	if len(items) > 0 {
		m.claimed.Store(true)
	}
	return items, err
}

func (m downMeta) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	if h := m.hook.Load(); h != nil && m.claimed.Load() {
		(*h)(ctx)
	}
	return m.Store.Ref(ctx, repo, name)
}

func TestALandThatAnotherReplicaEndedDoesNotLandAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {

		ctx := context.Background()
		db, err := sqlite.Open(ctx, sqlite.Memory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dir, err := fs.New(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		key, err := signing.Generate()
		if err != nil {
			t.Fatal(err)
		}
		hook, down := new(atomic.Pointer[func(context.Context)]), new(atomic.Bool)
		verifier := grant.NewVerifier(grant.Key{Kid: "cp", Public: key.Public(), Scopes: []grant.Scope{grant.ScopeImport, grant.ScopeMerge, grant.ScopeRead}})
		mint := func(s grant.Scope) string {
			c := grant.Claims{Scope: s, Repo: repoText, Exp: time.Now().Add(time.Minute).Unix()}
			if s == grant.ScopeMerge {
				c.Refs = []string{"main"}
			}
			tok, err := grant.Signer{Kid: "cp", Key: key}.Mint(c)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		}
		// A grant lives one minute and the test runs for some minutes of the clock of the bubble: each call gets a new one.
		fresh := func(s grant.Scope) client.GrantFunc {
			return func(context.Context) (string, error) { return mint(s), nil }
		}
		start := func(cfg server.Config, poll time.Duration) (*server.Server, *client.Client) {
			cfg.WalkRefs, cfg.Verifier = []string{}, verifier
			cfg.Lands = server.LandsConfig{Lease: batchLease, Poll: poll, Timeout: 4 * poll}
			// No server runs its recovery pass: it would let the replica that did not get a land lead it, at a time that
			// the order of the goroutines decides.
			srv := server.New(cfg)
			t.Cleanup(srv.Close)
			h := srv.Handler()
			return srv, client.New("http://motte.invalid", fresh(grant.ScopeMerge), client.WithBudget(0), client.WithHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				return rec.Result(), nil
			})}))
		}
		_, a := start(server.Config{Meta: downMeta{db, down, new(atomic.Bool), hook}, Bucket: dir.Bucket("motte"), Events: server.EventsConfig{Instance: "a"}}, time.Minute)
		srvB, b := start(server.Config{Meta: db, Bucket: dir.Bucket("motte"), Events: server.EventsConfig{Instance: "b"}}, 8*time.Second)
		put := func(o *objSet) {
			pack, idx, _ := gitpack.Build(o.objs)
			sum := sha256.Sum256(pack)
			if err := importPack(srvB.Handler(), mint(grant.ScopeImport), hex.EncodeToString(sum[:]), idx, pack); err != nil {
				t.Fatal(err)
			}
		}
		var o objSet
		root := o.commit(nil, "", "root")
		c1 := o.commit(map[string]string{"f1": "1"}, "", "one", root)
		c2 := o.commit(map[string]string{"f2": "2"}, "", "two", root)
		want := o.tree(map[string]string{"f1": "1", "f2": "2"})
		put(&o)
		if _, err := b.SwapRef(ctx, "main", 0, root); err != nil {
			t.Fatal(err)
		}
		if err := db.SetProtectedRefs(ctx, repoText, []string{"main"}, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: root, Head: c1}); err != nil {
			t.Fatal(err)
		}
		// Let the leader of "b" become idle and release its lease, so that "a" leads the next land.
		time.Sleep(time.Minute)

		stalled := make(chan struct{})
		var once atomic.Bool
		slow := func(context.Context) {
			if !once.CompareAndSwap(false, true) {
				return
			}
			down.Store(true)
			close(stalled)
			time.Sleep(2 * time.Minute)
			down.Store(false)
			time.Sleep(batchLease/3 + time.Second)
		}
		hook.Store(&slow)
		x := api.LandRequest{ID: "land-x-0001", Ref: "main", Base: root, Head: c2, ExpectTree: want}
		fromA := make(chan string, 1)
		go func() {
			res, err := a.Land(ctx, repoText, x)
			if err != nil {
				t.Errorf("the land of X on replica a: %v", err)
			}
			fromA <- res.Tip
		}()
		select {
		case <-stalled:
		case tip := <-fromA:
			t.Fatalf("the land of X ended at %q before its leader on replica a stalled", tip)
		}
		time.Sleep(batchLease + time.Second)
		// The caller asks again with the same id, and the request reaches the other replica.
		first, err := b.Land(ctx, repoText, x)
		if err != nil {
			t.Fatalf("the land of X on replica b: %v", err)
		}
		var r objSet
		back := r.commit(map[string]string{"f1": "1"}, "", "revert two", first.Tip)
		put(&r)
		last, err := b.Land(ctx, repoText, api.LandRequest{ID: "land-y-0001", Ref: "main", Base: first.Tip, Head: back, ExpectTree: r.tree(map[string]string{"f1": "1"})})
		if err != nil {
			t.Fatalf("the land of the revert on replica b: %v", err)
		}
		if got := <-fromA; got != first.Tip {
			t.Errorf("replica a answers the tip %q for X, want the tip %s of the land that replica b ended", got, first.Tip)
		}
		time.Sleep(4 * time.Minute)
		if ref, err := db.Ref(ctx, repoText, "main"); err != nil || ref.Commit != last.Tip {
			t.Errorf("main is at %v, %v after a replica that lost its lease went on, want the last land %s", ref, err, last.Tip)
		}
	})
}
