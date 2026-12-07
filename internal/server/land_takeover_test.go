package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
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
	"github.com/majorcontext/motte/meta/sqlite"
	"github.com/majorcontext/motte/signing"
)

type replicaMeta struct {
	*sqlite.Store
	owner    string
	dead     *atomic.Bool
	tookOver *atomic.Pointer[time.Time]
	crashed  *atomic.Pointer[time.Time]
	took     chan struct{}
}

var errReplicaDead = errors.New("replica is dead")

func (m replicaMeta) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	if m.dead.Load() {
		return time.Time{}, errReplicaDead
	}
	got, err := m.Store.AcquireLandLease(ctx, repo, ref, owner, now, until)
	if err == nil && m.tookOver != nil && m.crashed.Load() != nil {
		at := time.Now()
		if m.tookOver.CompareAndSwap(nil, &at) {
			close(m.took)
		}
	}
	return got, err
}

type takeoverSample struct{ takeover, completion time.Duration }

func takeoverRun(t *testing.T, lease, poll time.Duration, phase time.Duration) takeoverSample {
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
	verifier := grant.NewVerifier(grant.Key{Kid: "cp", Public: pub, Scopes: []grant.Scope{grant.ScopeImport, grant.ScopeMerge}})
	var dead atomic.Bool
	var tookOver atomic.Pointer[time.Time]
	var crashed atomic.Pointer[time.Time]
	var crash atomic.Bool
	crashedCh, tookCh := make(chan struct{}), make(chan struct{})
	hook := slowBucket{Store: root.Bucket("motte"), hook: new(atomic.Pointer[func(context.Context)])}
	stall := func(c context.Context) {
		if crash.CompareAndSwap(false, true) {
			time.Sleep(phase) //lint:allow wallclock runs only inside synctest.Test
			at := time.Now()
			crashed.Store(&at)
			close(crashedCh)
			dead.Store(true)
			<-c.Done()
		}
	}
	var plain bucket.Store = root.Bucket("motte")
	newReplica := func(owner string, b bucket.Store, m replicaMeta) *server.Server {
		return server.New(server.Config{
			Meta: m, Bucket: b, WalkRefs: []string{}, Events: server.EventsConfig{Instance: owner, Poll: time.Second},
			Lands: server.LandsConfig{Lease: lease, Poll: poll, Timeout: 5 * lease}, Verifier: verifier,
		})
	}
	a := newReplica("a", hook, replicaMeta{Store: db, owner: "a", dead: &dead})
	b := newReplica("b", plain, replicaMeta{Store: db, owner: "b", dead: new(atomic.Bool), tookOver: &tookOver, crashed: &crashed, took: tookCh})
	var wg sync.WaitGroup
	run, stop := context.WithCancel(ctx)
	wg.Go(func() { _ = a.Run(run) })
	wg.Go(func() {
		select {
		case <-crashedCh:
			_ = b.Run(run)
		case <-run.Done():
		}
	})
	defer func() {
		stop()
		wg.Wait()
		a.Close()
		b.Close()
	}()
	mint := func(s grant.Scope) string {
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
	rootC := o.commit(nil, "", "root")
	c1 := o.commit(map[string]string{"f1": "1"}, "", "one", rootC)
	c2 := o.commit(map[string]string{"f2": "2"}, "", "two", rootC)
	pack, idx, _ := gitpack.Build(o.objs)
	sum := sha256.Sum256(pack)
	if err := importPack(b.Handler(), mint(grant.ScopeImport), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	via := func(h http.Handler) *client.Client {
		return client.New("http://motte.invalid", client.StaticGrant(mint(grant.ScopeMerge)), client.WithHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			return rec.Result(), nil
		})}))
	}
	cb := via(b.Handler())
	if _, err := cb.SwapRef(ctx, "main", 0, rootC); err != nil {
		t.Fatal(err)
	}
	if _, err := cb.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: rootC, Head: c1}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second) //lint:allow wallclock runs only inside synctest.Test
	tookOver.Store(nil)
	hook.hook.Store(&stall)
	ca := via(a.Handler())
	wg.Go(func() { _, _ = ca.Land(ctx, repoText, api.LandRequest{Ref: "main", Base: rootC, Head: c2}) })
	giveUp := time.After(4 * lease) //lint:allow wallclock runs only inside synctest.Test
	for i, ch := range []chan struct{}{crashedCh, tookCh} {
		select {
		case <-ch:
		case <-giveUp:
			pend, _ := db.LandPending(ctx)
			t.Fatalf("no takeover within %v of the start: waiting for step %d, crashed=%v, pending=%v", 4*lease, i, crashed.Load() != nil, pend)
		}
	}
	t0, t1 := *crashed.Load(), *tookOver.Load()
	for {
		keys, err := db.LandPending(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) == 0 {
			break
		}
		select {
		case <-giveUp:
			t.Fatalf("%d refs still pending %v after the takeover", len(keys), 4*lease)
		case <-time.After(time.Millisecond): //lint:allow wallclock runs only inside synctest.Test
		}
	}
	done := time.Now()
	if got := leaseWaits(t, b); got == 0 {
		t.Fatal("the replica that took over did not record the time that it waited for the lease")
	}
	return takeoverSample{takeover: t1.Sub(t0), completion: done.Sub(t1)}
}

func leaseWaits(t *testing.T, s *server.Server) uint64 {
	t.Helper()
	families, err := s.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "motte_land_lease_wait_seconds" && len(f.GetMetric()) > 0 {
			return f.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	return 0
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	return sorted[min(len(sorted)-1, int(p*float64(len(sorted))))]
}

func TestAnotherReplicaTakesOverAnAcceptedLandWithinTheLeaseAndOneDeliveryPoll(t *testing.T) {
	t.Parallel()
	const lease, poll = 10 * time.Second, 50 * time.Millisecond
	var takeovers, completions []time.Duration
	runs := 12
	if n, err := strconv.Atoi(os.Getenv("MOTTE_TAKEOVER_RUNS")); err == nil {
		runs = n
	}
	for i := range runs {
		phase := time.Duration(rand.New(rand.NewPCG(uint64(i), 1)).Int64N(int64(lease)))
		synctest.Test(t, func(t *testing.T) {
			s := takeoverRun(t, lease, poll, phase)
			takeovers = append(takeovers, s.takeover)
			completions = append(completions, s.completion)
		})
	}
	slices.Sort(takeovers)
	slices.Sort(completions)
	t.Logf("takeover p50 %v p95 %v p99 %v max %v; completion after takeover p50 %v p99 %v max %v (lease %v, land poll %v, delivery poll 1s)",
		percentile(takeovers, .5), percentile(takeovers, .95), percentile(takeovers, .99), takeovers[len(takeovers)-1],
		percentile(completions, .5), percentile(completions, .99), completions[len(completions)-1], lease, poll)
	if got := takeovers[len(takeovers)-1]; got > lease+time.Second {
		t.Fatalf("a replica took over after %v, want at most the lease %v plus one delivery poll (1s)", got, lease)
	}
}
