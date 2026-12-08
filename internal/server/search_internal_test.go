package server

import (
	"context"
	"golang.org/x/sys/unix"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/search/trigram"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/treeindex"
)

type contended struct {
	objects
	raw  []byte
	tree gitpack.SHA
	blob []byte
}

func (c *contended) TryReserve(int64) (func(), bool) { return nil, false }

func (c *contended) Reserve(context.Context, int64) (func(), error) { return func() {}, nil }

func (c *contended) Commit(_ context.Context, _ store.Repo, _ gitpack.SHA, grow func(int64) error) (store.CommitInfo, error) {
	return store.CommitInfo{Tree: c.tree}, grow(300)
}

func (c *contended) TreeIndex(_ context.Context, _ store.Repo, _ gitpack.SHA, ensure func(int64) error, idle func()) ([]byte, error) {
	idle()
	if err := ensure(8 << 10); err != nil {
		return nil, err
	}
	return c.raw, ensure(int64(len(c.raw)))
}

func (c *contended) BlobsEachWith(ctx context.Context, repo store.Repo, shas []gitpack.SHA, grow func(int64) error, _ store.BlobPool, fn func(gitpack.SHA, []byte) error) error {
	return c.BlobsEach(ctx, repo, shas, grow, fn)
}

func (c *contended) BlobsEach(_ context.Context, _ store.Repo, shas []gitpack.SHA, grow func(int64) error, fn func(gitpack.SHA, []byte) error) error {
	for _, sha := range shas {
		if err := grow(int64(len(c.blob))); err != nil {
			return err
		}
		if err := fn(sha, c.blob); err != nil {
			return err
		}
	}
	return nil
}

func TestASearchThatBuildsItsTreeIndexBehindAQueueKeepsTheMemoryItWaitedFor(t *testing.T) {
	t.Parallel()
	blob := []byte("alpha\n")
	es := []treeindex.Entry{{Name: "a.go", Mode: 0o100644, ID: gitpack.Hash(gitpack.Blob, blob), Size: int64(len(blob))}}
	tree := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(es))
	raw, err := treeindex.Encode(tree, []treeindex.Tree{{ID: tree, Entries: es}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{objects: &contended{raw: raw, tree: tree, blob: blob}, limits: Limits{}.withDefaults(), clock: clock.Real(), logger: slog.Default()}
	rec := httptest.NewRecorder()
	body := `{"commit":"` + strings.Repeat("1", 40) + `","pattern":"alpha"}`
	err = s.searchTree(rec, httptest.NewRequest(http.MethodPost, "/v1/vcs/search", strings.NewReader(body)), call{})
	if err != nil || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"a.go"`) {
		t.Errorf("a search whose every non-blocking reservation fails: %v %d %s", err, rec.Code, rec.Body.String())
	}
}

type recordedCharge struct{ held, peak int64 }

func (r *recordedCharge) charge(n int64) error {
	r.held += n
	r.peak = max(r.peak, r.held)
	return nil
}

func TestTheSearchJobChargesTheBuffersOfItsAdapters(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rec := &recordedCharge{}
	b := chargedUploads{Store: mem.New(), charge: rec.charge}
	if _, err := b.CreateFrom(ctx, "k", strings.NewReader("data")); err != nil {
		t.Fatal(err)
	}
	if rec.peak != searchUploadBuffer || rec.held != 0 {
		t.Errorf("an upload charged %d at its peak and left %d", rec.peak, rec.held)
	}
	rec = &recordedCharge{}
	blobs := chargedBlobs{blobs: fixedBlobs{}, charge: rec.charge}
	if err := blobs.Blobs(ctx, []string{"x"}, func(int, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if rec.peak != searchBlobBound || rec.held != 0 {
		t.Errorf("a blob read charged %d at its peak and left %d", rec.peak, rec.held)
	}
}

type fixedBlobs struct{}

func (fixedBlobs) Blobs(_ context.Context, ids []string, fn func(int, []byte) error) error {
	for i := range ids {
		if err := fn(i, []byte("x")); err != nil {
			return err
		}
	}
	return nil
}

func TestASweepWhileAProcessOpensItsScratchLeavesItsDirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner := newScratchRoot(root, 0)
	owner.locked = func() { newScratchRoot(root, 0).sweep() }
	defer owner.close()
	for range 2 {
		job, err := owner.job()
		if err != nil {
			t.Fatalf("a job of a process whose scratch was swept while it opened: %v", err)
		}
		job.remove()
	}
	if _, err := os.Stat(owner.dir); err != nil {
		t.Errorf("the scratch of the process: %v", err)
	}
}

func TestAScratchRootWhoseNameIsTakenLeavesTheOtherDirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	taken := filepath.Join(root, scratchPrefix+"taken")
	if err := os.MkdirAll(taken, 0o700); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Create(filepath.Join(taken, scratchLock))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	owner := newScratchRoot(root, 0)
	owner.named = func(string) string { return taken }
	if _, err := owner.job(); err == nil {
		t.Error("a root whose every name is taken opened a job")
	}
	owner.close()
	if _, err := os.Stat(filepath.Join(taken, scratchLock)); err != nil {
		t.Errorf("the directory of the other root: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(root, scratchInit+"*")); len(left) != 0 {
		t.Errorf("the root left its staging directories %v", left)
	}
}

func TestAnOlderDamageKeepsTheNewerMark(t *testing.T) {
	t.Parallel()
	var tips searchTips
	if !tips.markDamaged("r", trigram.Damage{Generation: 2}) || tips.markDamaged("r", trigram.Damage{Generation: 1}) {
		t.Fatal("the marks of generations 2 then 1")
	}
	tips.resolve("r", 1)
	if d, ok := tips.damagedAt("r"); !ok || d.Generation != 2 {
		t.Errorf("the mark after an older damage and its resolve: %+v, %v", d, ok)
	}
}
