//go:build linux

package repos_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/quartz"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/internal/vfs/repos/memattach"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
)

const commit = "0123456789abcdef0123456789abcdef01234567"

type harness struct {
	t          *testing.T
	cfg        repos.Config
	fs         *repos.FS
	raw        fuse.RawFileSystem
	att        *memattach.Attacher
	clk        *quartz.Mock
	cp         *signing.Private
	mu         sync.Mutex
	opened     map[string]int
	revoked    atomic.Bool
	refuseOpen atomic.Bool
	// storeAway fails the open of acme/widgets.
	storeAway atomic.Bool
	treeErr   atomic.Pointer[error]
}

type revocable struct {
	store.Store
	h *harness
}

// TreeBulk answers one tree for each call, so that the open of a repository leaves the other trees to be read later.
func (r revocable) TreeBulk(ctx context.Context, sha gitpack.SHA, limit int) ([]*store.Tree, error) {
	if e := r.h.treeErr.Load(); e != nil {
		return nil, *e
	}
	ts, err := r.Store.TreeBulk(ctx, sha, limit)
	return ts[:min(1, len(ts))], err
}

func (r revocable) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if r.h.revoked.Load() {
		return nil, fmt.Errorf("%w: revoked", store.ErrGrantRefused)
	}
	return r.Store.Blobs(ctx, shas)
}

func (h *harness) grantFor(name string) string {
	tok, err := grant.Signer{Kid: "cp", Key: h.cp}.Mint(grant.Claims{Scope: grant.ScopeAttach, WS: "att", Epoch: 1, Repo: "n:" + name, Commit: commit,
		PodUID: "pod", VolumeID: "vol", Name: name, Exp: h.clk.Now().Add(attach.GrantLife).Unix()})
	if err != nil {
		h.t.Fatal(err)
	}
	return tok
}

func (h *harness) ready(name string) {
	h.att.Set(name, attach.Response{Status: attach.Ready, Grant: h.grantFor(name)})
}

func newHarness(t *testing.T, budget time.Duration, leaves map[string]map[string]string) *harness {
	return newHarnessMax(t, budget, 0, 0, leaves)
}

func newHarnessMax(t *testing.T, budget time.Duration, maxOwners, maxNames int, leaves map[string]map[string]string) *harness {
	t.Helper()
	cp, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	clk := quartz.NewMock(t)
	h := &harness{t: t, clk: clk, cp: cp, opened: map[string]int{}}
	h.att = &memattach.Attacher{Clock: clk, Binding: attach.Binding{PodUID: "pod", VolumeID: "vol"},
		Verifier: grant.NewVerifier(grant.Key{Kid: "cp", Public: cp.Public(), Scopes: []grant.Scope{grant.ScopeAttach}})}
	h.cfg = repos.Config{
		Attacher: h.att, Clock: clk, Budget: budget, MaxOwners: maxOwners, MaxNames: maxNames, UID: 1000, GID: 1000,
		Open: func(ctx context.Context, c grant.Claims) (lower.Config, error) {
			h.mu.Lock()
			h.opened[c.Name]++
			h.mu.Unlock()
			if h.storeAway.Load() && c.Name == "acme/widgets" {
				return lower.Config{}, errors.New("the store is away")
			}
			if h.refuseOpen.Load() {
				return lower.Config{}, fmt.Errorf("%w: revoked", store.ErrGrantRefused)
			}
			w := transporttest.NewWorkspace(t, leaves[c.Name])
			w.Cache = store.NewCache(revocable{w.Cache.Store, h}, t.TempDir())
			tree, when, err := w.Cache.Store.Commit(ctx, w.Base)
			if err != nil {
				return lower.Config{}, err
			}
			return lower.Config{Store: w.Cache.Store, Cache: w.Cache, Tree: tree, TreeTime: when, UID: 1000, GID: 1000}, nil
		},
	}
	h.fs = repos.New(h.cfg)
	t.Cleanup(func() { h.fs.Close() })
	if strings.HasPrefix(t.Name(), movableContract+"/") {
		h.raw = h.fs.Raw()
	} else {
		h.raw = fs.NewNodeFS(h.fs.Root(), &fs.Options{})
	}
	h.raw.Init(&fuse.Server{})
	return h
}

func (h *harness) lookup(parent uint64, name string) (uint64, syscall.Errno, fuse.Attr) {
	var out fuse.EntryOut
	st := h.raw.Lookup(nil, &fuse.InHeader{NodeId: parent}, name, &out)
	if st == 0 && out.NodeId == 0 {
		return 0, syscall.ENOENT, fuse.Attr{}
	}
	return out.NodeId, syscall.Errno(st), out.Attr
}

const movableContract = "TestTheMovableBridgeKeepsTheContract"

func TestTheMovableBridgeKeepsTheContract(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]func(*testing.T){
		"ready":     TestLookupOfAReadyNameShowsTheTreeOfTheCommit,
		"results":   TestEachAttachResultHasItsFinalAnswer,
		"invalid":   TestInvalidNamesAreNotFoundWithoutAsking,
		"one":       TestOneAttachRunsForManyLookups,
		"budget":    TestAnAttachThatOutlastsTheBudgetAnswersAgainLaterAndIsNotRestarted,
		"failure":   TestAFailureOfTheControlPlaneIsNotRemembered,
		"read-only": TestTheNameLevelIsReadOnly,
		"inodes":    TestTwoRepositoriesWithTheSamePathsHaveDistinctInodes,
		"list":      TestTheRootAndTheOwnerLevelCannotBeListedAndALookupAfterwardsStillAttaches,
		"revoked":   TestAReadAfterTheGrantWasRevokedAnswersEACCES,
		"refused":   TestAnOpenOfAnAttachedRepositoryThatTheStoreRefusesAnswersEACCESAndAsksAgain,
		"bounds":    TestAnOwnerAndANameBeyondTheBoundAreRefusedWithoutAsking,
	} {
		t.Run(name, test)
	}
}

func TestLookupOfAReadyNameShowsTheTreeOfTheCommit(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"README": "hello", "d/x": "X"}})
	h.ready("acme/widgets")
	owner, errno, _ := h.lookup(1, "acme")
	if errno != 0 {
		t.Fatalf("owner: %v", errno)
	}
	repo, errno, a := h.lookup(owner, "widgets")
	if errno != 0 || a.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		t.Fatalf("name: %v %+v", errno, a)
	}
	f, errno, fa := h.lookup(repo, "README")
	if errno != 0 || fa.Size != 5 || f == 0 {
		t.Fatalf("file: %v %+v", errno, fa)
	}
	fmt.Fprint(&strings.Builder{})
}

func (h *harness) wantLookup(parent uint64, name string, want syscall.Errno) uint64 {
	h.t.Helper()
	id, errno, _ := h.lookup(parent, name)
	if errno != want {
		h.t.Fatalf("lookup of %s = %v, want %v", name, errno, want)
	}
	return id
}

func TestEachAttachResultHasItsFinalAnswer(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}})
	h.att.Set("acme/secret", attach.Response{Status: attach.Denied})
	h.att.Set("acme/gone", attach.Response{Status: attach.NotFound})
	h.ready("acme/widgets")
	owner := h.wantLookup(1, "acme", 0)
	h.wantLookup(owner, "secret", syscall.EACCES)
	h.wantLookup(owner, "gone", syscall.ENOENT)
	h.wantLookup(owner, "unscripted", syscall.ENOENT)
	h.wantLookup(owner, "widgets", 0)
	for range 3 {
		h.wantLookup(owner, "secret", syscall.EACCES)
		h.wantLookup(owner, "gone", syscall.ENOENT)
	}
	if n := h.att.Calls("acme/secret"); n != 1 {
		t.Fatalf("a denied name was asked %d times, want once", n)
	}
}

func TestInvalidNamesAreNotFoundWithoutAsking(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, nil)
	h.wantLookup(1, "..", syscall.ENOENT)
	h.wantLookup(1, "bad name", syscall.ENOENT)
	owner := h.wantLookup(1, "acme", 0)
	h.wantLookup(owner, "..", syscall.ENOENT)
	h.wantLookup(owner, ".hidden", syscall.ENOENT)
	if n := h.att.Calls("acme/.hidden") + h.att.Calls("acme/.."); n != 0 {
		t.Fatalf("the control plane was asked %d times for invalid names", n)
	}
}

func TestOneAttachRunsForManyLookups(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}})
	h.ready("acme/widgets")
	release := make(chan struct{})
	h.att.Delay = func(ctx context.Context, name string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	owner := h.wantLookup(1, "acme", 0)
	var wg sync.WaitGroup
	results := make(chan syscall.Errno, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errno, _ := h.lookup(owner, "widgets")
			results <- errno
		}()
	}
	h.clk.Advance(0)
	close(release)
	wg.Wait()
	close(results)
	for errno := range results {
		if errno != 0 {
			t.Fatalf("a waiting lookup answered %v", errno)
		}
	}
	if n := h.att.Calls("acme/widgets"); n != 1 {
		t.Fatalf("the control plane was asked %d times for one name, want once", n)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.opened["acme/widgets"] != 1 {
		t.Fatalf("the repository was opened %d times, want once", h.opened["acme/widgets"])
	}
}

// Catches a file system without a volume that still asks the control plane, or that takes the attached trees from a reader.
func TestAStoppedFileSystemServesItsTreesAndAsksForNoOther(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}, "acme/gadgets": {"b": "B"}})
	h.ready("acme/widgets")
	h.ready("acme/gadgets")
	owner := h.wantLookup(1, "acme", 0)
	tree := h.wantLookup(owner, "widgets", 0)
	h.fs.Stop()
	h.wantLookup(tree, "a", 0)
	if _, errno, _ := h.lookup(owner, "gadgets"); errno == 0 || h.att.Calls("acme/gadgets") != 0 {
		t.Fatalf("a new name answered %v after %d attaches", errno, h.att.Calls("acme/gadgets"))
	}
}

// tickerHook is a clock that calls hook when a VFS starts its statistics, which is the last step of its opening.
type tickerHook struct {
	quartz.Clock
	hook func()
}

func (c tickerHook) TickerFunc(ctx context.Context, d time.Duration, f func() error, tags ...string) quartz.Waiter {
	c.hook()
	return c.Clock.TickerFunc(ctx, d, f, tags...)
}

// Catches a tree that shows after the volume ended, because its attach was in its last step.
func TestAnAttachThatEndsAfterTheStopShowsNoTree(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}})
	h.ready("acme/widgets")
	open := h.cfg.Open
	h.cfg.Open = func(ctx context.Context, c grant.Claims) (lower.Config, error) {
		cfg, err := open(ctx, c)
		cfg.Clock = tickerHook{h.clk, func() { h.fs.Stop() }}
		return cfg, err
	}
	h.fs = repos.New(h.cfg)
	h.raw = fs.NewNodeFS(h.fs.Root(), &fs.Options{})
	h.raw.Init(&fuse.Server{})
	owner := h.wantLookup(1, "acme", 0)
	for range 2 {
		if _, errno, _ := h.lookup(owner, "widgets"); errno == 0 {
			t.Fatal("a stopped file system shows a new tree")
		}
		if err := h.fs.Settle(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if h.opened["acme/widgets"] != 1 {
		t.Fatalf("%d opens", h.opened["acme/widgets"])
	}
}

func TestAnAttachThatOutlastsTheBudgetAnswersAgainLaterAndIsNotRestarted(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 10*time.Second, map[string]map[string]string{"acme/big": {"a": "A"}})
	h.att.Set("acme/big", attach.Response{Status: attach.Pending, RetryAfterMS: 15_000})
	owner := h.wantLookup(1, "acme", 0)
	trap := h.clk.Trap().NewTimer()
	defer trap.Close()
	out := make(chan syscall.Errno, 1)
	go func() {
		_, errno, _ := h.lookup(owner, "big")
		out <- errno
	}()
	for range 2 {
		trap.MustWait(t.Context()).MustRelease(t.Context())
	}
	h.clk.Advance(10 * time.Second).MustWait(t.Context())
	if errno := <-out; errno != syscall.EAGAIN {
		t.Fatalf("a lookup over the budget answered %v, want EAGAIN", errno)
	}
	h.ready("acme/big")
	got := make(chan syscall.Errno, 1)
	go func() {
		_, errno, _ := h.lookup(owner, "big")
		got <- errno
	}()
	trap.MustWait(t.Context()).MustRelease(t.Context())
	h.clk.Advance(5 * time.Second).MustWait(t.Context())
	trap.Close()
	if errno := <-got; errno != 0 {
		t.Fatalf("the later lookup answered %v, want the tree", errno)
	}
	if n := h.att.Calls("acme/big"); n != 2 {
		t.Fatalf("the control plane was asked %d times, want 2: one attach that kept asking, not one for each lookup", n)
	}
}

func TestAFailureOfTheControlPlaneIsNotRemembered(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}})
	h.att.Fail("acme/widgets", errors.New("down"))
	owner := h.wantLookup(1, "acme", 0)
	h.wantLookup(owner, "widgets", syscall.EIO)
	h.ready("acme/widgets")
	h.wantLookup(owner, "widgets", 0)
}

func TestTheNameLevelIsReadOnly(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"a": "A"}})
	h.ready("acme/widgets")
	owner := h.wantLookup(1, "acme", 0)
	repo := h.wantLookup(owner, "widgets", 0)
	var out fuse.EntryOut
	if st := h.raw.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: repo}, Mode: 0o755}, "new", &out); syscall.Errno(st) != syscall.EROFS {
		t.Fatalf("mkdir answered %v, want EROFS", syscall.Errno(st))
	}
	if st := h.raw.Unlink(nil, &fuse.InHeader{NodeId: repo}, "a"); syscall.Errno(st) != syscall.EROFS {
		t.Fatalf("unlink answered %v, want EROFS", syscall.Errno(st))
	}
}

func TestTwoRepositoriesWithTheSamePathsHaveDistinctInodes(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/a": {"README": "one"}, "acme/b": {"README": "two!"}})
	h.ready("acme/a")
	h.ready("acme/b")
	owner := h.wantLookup(1, "acme", 0)
	ra, rb := h.wantLookup(owner, "a", 0), h.wantLookup(owner, "b", 0)
	fa, fb := h.wantLookup(ra, "README", 0), h.wantLookup(rb, "README", 0)
	if ra == rb || fa == fb {
		t.Fatalf("nodes a=%d b=%d files a=%d b=%d: two repositories share a node", ra, rb, fa, fb)
	}
	_, _, aa := h.lookup(ra, "README")
	_, _, ab := h.lookup(rb, "README")
	if aa.Ino == ab.Ino || aa.Size == ab.Size {
		t.Fatalf("attrs %+v and %+v: the files of two repositories collide", aa, ab)
	}
}

func (h *harness) readdir(id uint64) syscall.Errno {
	h.t.Helper()
	var o fuse.OpenOut
	if st := h.raw.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: id}}, &o); st != 0 {
		return syscall.Errno(st)
	}
	l := fuse.NewDirEntryList(make([]byte, 1<<14), 0)
	return syscall.Errno(h.raw.ReadDir(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: id}, Fh: o.Fh}, l))
}

func TestTheRootAndTheOwnerLevelCannotBeListedAndALookupAfterwardsStillAttaches(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"README": "hello"}, "acme/gadgets": {"a": "A"}})
	h.ready("acme/widgets")
	h.ready("acme/gadgets")
	owner := h.wantLookup(1, "acme", 0)
	h.wantLookup(owner, "widgets", 0)
	for name, id := range map[string]uint64{"root": 1, "owner": owner} {
		if got := h.readdir(id); got != syscall.ENOTSUP {
			t.Errorf("readdir of the %s level answered %v, want ENOTSUP: a listing would make a sandbox that caches it answer ENOENT for the names that it lacks", name, got)
		}
	}
	h.wantLookup(owner, "gadgets", 0)
	h.wantLookup(1, "other", 0)
	repo := h.wantLookup(owner, "widgets", 0)
	if got := h.readdir(repo); got != 0 {
		t.Errorf("readdir inside an attached tree answered %v, want its listing", got)
	}
}

func TestAReadAfterTheGrantWasRevokedAnswersEACCES(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"README": "hello"}})
	h.ready("acme/widgets")
	owner := h.wantLookup(1, "acme", 0)
	repo := h.wantLookup(owner, "widgets", 0)
	file := h.wantLookup(repo, "README", 0)
	h.revoked.Store(true)
	var out fuse.OpenOut
	st := syscall.Errno(h.raw.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: file}}, &out))
	if st == 0 {
		_, rst := h.raw.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: file}, Fh: out.Fh, Size: 5}, make([]byte, 5))
		st = syscall.Errno(rst)
	}
	if st != syscall.EACCES {
		t.Fatalf("a read of a blob that the revoked grant cannot fetch answered %v, want EACCES", st)
	}
}

func TestAnOpenOfAnAttachedRepositoryThatTheStoreRefusesAnswersEACCESAndAsksAgain(t *testing.T) {
	t.Parallel()
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"README": "hello"}})
	h.ready("acme/widgets")
	h.refuseOpen.Store(true)
	owner := h.wantLookup(1, "acme", 0)
	h.wantLookup(owner, "widgets", syscall.EACCES)
	h.refuseOpen.Store(false)
	h.wantLookup(owner, "widgets", 0)
}

func TestAnOwnerAndANameBeyondTheBoundAreRefusedWithoutAsking(t *testing.T) {
	t.Parallel()
	h := newHarnessMax(t, time.Minute, 2, 2, nil)
	h.wantLookup(1, "a", 0)
	h.wantLookup(1, "b", 0)
	h.wantLookup(1, "c", syscall.ENOSPC)
	h.wantLookup(1, "a", 0)
	a, b := h.wantLookup(1, "a", 0), h.wantLookup(1, "b", 0)
	h.wantLookup(a, "x", syscall.ENOENT)
	h.wantLookup(a, "y", syscall.ENOENT)
	h.wantLookup(b, "z", syscall.ENOSPC)
	if n := h.att.Calls("b/z"); n != 0 {
		t.Fatalf("the control plane was asked %d times for a name beyond the bound", n)
	}
}
