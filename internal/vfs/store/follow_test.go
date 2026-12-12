package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func listing(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			fi, _ := d.Info()
			out[p] = fi.Size()
		}
		return nil
	})
	return out
}

func entryOf(b store.SegBlob, body string) store.Entry {
	return store.Entry{SHA: b.SHA(), Size: int64(len(body))}
}

func TestAFollowerReadsWhatTheOwnerSealedWritesNothingBesideItAndOwnsTheCacheAfterThePromotion(t *testing.T) {
	t.Parallel()
	root, scratch := t.TempDir(), filepath.Join(t.TempDir(), "scratch")
	owner, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatal(err)
	}
	sealed, open, fresh, late := store.NewSegBlob([]byte("sealed body")), store.NewSegBlob([]byte("open body")), store.NewSegBlob([]byte("fresh body")), store.NewSegBlob([]byte("late body"))
	if _, err := owner.Put([]store.SegBlob{sealed}); err != nil {
		t.Fatal(err)
	}
	if err := owner.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Put([]store.SegBlob{open}); err != nil {
		t.Fatal(err)
	}
	bigBody := string(bytes.Repeat([]byte("x"), store.SegmentBlobMax+1))
	big := store.NewSegBlob([]byte(bigBody))
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{open.SHA(): []byte("open body"), fresh.SHA(): []byte("fresh body"), late.SHA(): []byte("late body"), big.SHA(): []byte(bigBody)}}
	c := store.NewCache(st, root)
	if err := c.UseSegmentsFollowing(scratch); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if f, ok := c.OpenHeld(sealed.SHA()); !ok {
		t.Fatal("the follower lacks a blob that the owner sealed")
	} else {
		f.Close()
	}
	if _, ok := c.OpenHeld(open.SHA()); ok {
		t.Fatal("the follower serves a blob of a segment that the owner has not sealed")
	}
	before := listing(t, root)
	for _, b := range []struct {
		sb   store.SegBlob
		body string
	}{{open, "open body"}, {fresh, "fresh body"}, {big, bigBody}} {
		f, err := c.Open(t.Context(), entryOf(b.sb, b.body), nil)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	if after := listing(t, root); !maps.Equal(after, before) {
		t.Fatalf("the follower changed the cache directory: %v, was %v", after, before)
	}
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Promote(gone, nil); !errors.Is(err, store.ErrNodeCacheOwned) {
		t.Fatalf("Promote while the owner runs = %v, want ErrNodeCacheOwned", err)
	}
	owner.Abandon()
	if err := c.Promote(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if f, ok := c.OpenHeld(open.SHA()); !ok {
		t.Fatal("the promoted cache lost the segment that the owner left open")
	} else {
		f.Close()
	}
	st.calls.Store(0)
	for _, b := range []struct {
		sb    store.SegBlob
		body  string
		calls int64
	}{{fresh, "fresh body", 0}, {late, "late body", 1}} {
		f, err := c.Open(t.Context(), entryOf(b.sb, b.body), nil)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		if got := st.calls.Swap(0); got != b.calls {
			t.Fatalf("after the promotion %q cost %d store calls, want %d: the private copy is a read-only fallback", b.body, got, b.calls)
		}
	}
	if segs, _ := filepath.Glob(filepath.Join(root, "seg", "*.seg")); len(segs) != 3 {
		t.Fatalf("after the promotion the node cache has %d segments, want the two of the owner and its own", len(segs))
	}
}

func followerRig(t *testing.T, st store.Store) (*store.Cache, *store.SegStore, string) {
	t.Helper()
	root := t.TempDir()
	owner, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatal(err)
	}
	c := store.NewCache(st, root)
	if err := c.UseSegmentsFollowing(filepath.Join(t.TempDir(), "scratch")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, owner, root
}

func TestAFetchThatHasStoredItsBlobPrivatelyStillReadsItWhenTheCachePromotesBeforeTheRead(t *testing.T) {
	t.Parallel()
	for _, size := range []int{12, store.SegmentBlobMax + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			t.Parallel()
			body := bytes.Repeat([]byte("b"), size)
			b := store.NewSegBlob(body)
			c, owner, _ := followerRig(t, &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): body}})
			var once sync.Once
			c.AfterFetch(func() {
				once.Do(func() {
					owner.Abandon()
					if err := c.Promote(t.Context(), nil); err != nil {
						t.Error(err)
					}
				})
			})
			f, err := c.Open(t.Context(), entryOf(b, string(body)), nil)
			if err != nil {
				t.Fatalf("a read after a promotion that came between the fetch and the read: %v", err)
			}
			got := make([]byte, size)
			if _, err := f.F.ReadAt(got, f.Off); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("read %v, and the bytes are right: %v", err, bytes.Equal(got, body))
			}
			f.Close()
		})
	}
}

func TestAPromotionWaitsForTheOwnerToEndBeforeItTakesTheLock(t *testing.T) {
	t.Parallel()
	c, owner, root := followerRig(t, &countBlobs{})
	if _, err := owner.Put([]store.SegBlob{store.NewSegBlob([]byte("x"))}); err != nil {
		t.Fatal(err)
	}
	owner.Abandon()
	ctx, cancel := context.WithCancel(t.Context())
	waiting := make(chan struct{})
	err := make(chan error, 1)
	go func() {
		err <- c.Promote(ctx, func(ctx context.Context) error {
			close(waiting)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-waiting
	cancel()
	if got := <-err; !errors.Is(got, store.ErrNodeCacheOwned) {
		t.Fatalf("Promote with an owner that lives = %v, want ErrNodeCacheOwned", got)
	}
	again, oerr := store.OpenSegStore(filepath.Join(root, "seg"))
	if oerr != nil {
		t.Fatalf("a promotion that waits for the owner took the lock: %v", oerr)
	}
	again.Abandon()
	if err := c.Promote(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Promote after the owner ended: %v", err)
	}
}

func TestALooseBlobThatLostItsPathBetweenTheFetchAndTheOpenIsFetchedAgain(t *testing.T) {
	t.Parallel()
	body := bytes.Repeat([]byte("l"), store.SegmentBlobMax+1)
	b := store.NewSegBlob(body)
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): body}}
	c, _, _ := followerRig(t, st)
	var once sync.Once
	c.AfterFetch(func() { once.Do(func() { _ = os.Remove(c.BlobPath(b.SHA())) }) })
	f, err := c.Open(t.Context(), entryOf(b, string(body)), nil)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if st.calls.Load() != 2 {
		t.Fatalf("%d store calls, want 2: the lost file is a miss", st.calls.Load())
	}
}

func TestACacheThatClosesWhileItWaitsToPromoteNeverTakesTheLock(t *testing.T) {
	t.Parallel()
	c, owner, root := followerRig(t, &countBlobs{})
	done := make(chan error, 1)
	go func() { done <- c.Promote(t.Context(), nil) }()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	owner.Abandon()
	if err := <-done; err == nil {
		t.Fatal("Promote after Close succeeded")
	}
	again, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatalf("the closed cache kept the lock: %v", err)
	}
	again.Abandon()
}

func TestAFollowerThatHoldsASealedBlobKeepsReadingItWhenTheOwnerEvictsTheSegment(t *testing.T) {
	t.Parallel()
	b := store.NewSegBlob([]byte("evicted body"))
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): []byte("evicted body")}}
	root := t.TempDir()
	owner, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Put([]store.SegBlob{b}); err != nil {
		t.Fatal(err)
	}
	if err := owner.Seal(); err != nil {
		t.Fatal(err)
	}
	c := store.NewCache(st, root)
	if err := c.UseSegmentsFollowing(filepath.Join(t.TempDir(), "scratch")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	f, err := c.Open(t.Context(), entryOf(b, "evicted body"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if !owner.EvictOldest() {
		t.Fatal("nothing evicted")
	}
	if segs, _ := filepath.Glob(filepath.Join(root, "seg", "*.seg")); len(segs) != 0 {
		t.Fatalf("%d segments left", len(segs))
	}
	got := make([]byte, f.N)
	if _, err := f.F.ReadAt(got, f.Off); err != nil || string(got) != "evicted body" || st.calls.Load() != 0 {
		t.Fatalf("the held handle read %q, %v after the unlink, with %d store calls", got, err, st.calls.Load())
	}
}

func TestTheLockHoldersOfTheNodeCacheNameTheOwner(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Put([]store.SegBlob{store.NewSegBlob([]byte("x"))}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Abandon)
	pids, err := store.NodeCacheLockHolders(root)
	if err != nil {
		t.Skipf("no /proc/locks: %v", err)
	}
	if !slices.Contains(pids, os.Getpid()) {
		t.Fatalf("lock holders %v lack this process %d", pids, os.Getpid())
	}
}

func TestTheLockTableNamesTheExclusiveHoldersOfOneDeviceAndInode(t *testing.T) {
	t.Parallel()
	table := "1: FLOCK  ADVISORY  WRITE 4242 08:01:77 0 EOF\n" +
		"2: FLOCK  ADVISORY  WRITE 4343 08:01:78 0 EOF\n" +
		"3: FLOCK  ADVISORY  WRITE 4646 08:02:77 0 EOF\n" +
		"4: FLOCK  ADVISORY  READ 4747 08:01:77 0 EOF\n" +
		"5: -> FLOCK  ADVISORY  WRITE 4444 08:01:77 0 EOF\n" +
		"6: POSIX  ADVISORY  WRITE 4545 08:01:77 0 EOF\n"
	if got := store.ParseLockHolders(table, 8, 1, 77); !slices.Equal(got, []int{4242}) {
		t.Fatalf("holders %v, want [4242]", got)
	}
}

func TestALooseBlobThatThePromotionLeftWithAShortSharedFileIsFetchedAgain(t *testing.T) {
	t.Parallel()
	body := bytes.Repeat([]byte("s"), store.SegmentBlobMax+1)
	b := store.NewSegBlob(body)
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): body}}
	c, owner, _ := followerRig(t, st)
	var once sync.Once
	c.AfterFetch(func() {
		once.Do(func() {
			owner.Abandon()
			if err := c.Promote(t.Context(), nil); err != nil {
				t.Error(err)
			}
			if err := os.Remove(c.BlobPath(b.SHA())); err != nil {
				t.Error(err)
			}
			p := c.BlobPath(b.SHA())
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Error(err)
			}
			if err := os.WriteFile(p, []byte("short"), 0o644); err != nil {
				t.Error(err)
			}
		})
	})
	f, err := c.Open(t.Context(), entryOf(b, string(body)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got := make([]byte, len(body))
	if _, err := f.F.ReadAt(got, f.Off); err != nil || !bytes.Equal(got, body) || st.calls.Load() != 2 {
		t.Fatalf("read %v, right bytes %v, %d store calls, want the bytes of the blob after a second fetch", err, bytes.Equal(got, body), st.calls.Load())
	}
}

func TestAFetchThatChosePrivateStorageDoesNotMarkItsBlobWhenTheStoreFlipsBeforeTheCacheIsReset(t *testing.T) {
	t.Parallel()
	body := bytes.Repeat([]byte("p"), store.SegmentBlobMax+1)
	b := store.NewSegBlob(body)
	c1, owner, root := followerRig(t, &countBlobs{})
	var once sync.Once
	c2 := store.NewCache(&countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): body}}, root)
	var private, scratch string
	c2.BeforeMark(func() {
		once.Do(func() {
			private, scratch = c2.BlobPath(b.SHA()), c2.FollowScratch()
			owner.Abandon()
			if err := c1.Promote(t.Context(), nil); err != nil {
				t.Error(err)
			}
		})
	})
	if err := c2.UseSegmentsFollowing(filepath.Join(t.TempDir(), "scratch")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c2.Close() })
	f, err := c2.Open(t.Context(), entryOf(b, string(body)), nil)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if scratch == "" || !strings.HasPrefix(private, scratch) {
		t.Fatalf("the blob is at %q, not in the private directory %q: the fetch did not choose it", private, scratch)
	}
	if err := os.Remove(private); err != nil {
		t.Fatal(err)
	}
	if c2.HasBlob(b.SHA()) {
		t.Fatalf("the cache believes that the node cache holds a blob that only the private directory held")
	}
}
