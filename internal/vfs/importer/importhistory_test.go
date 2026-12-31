package importer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/tools/testcount"
)

type packSink struct {
	sizes, objects []int
	large          int
}

func (s *packSink) PutBlob(_ context.Context, sha gitpack.SHA, size int64, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil || int64(len(data)) != size || gitpack.Hash(gitpack.Blob, data) != sha {
		return fmt.Errorf("blob %s: %v, %d bytes of %d", sha, err, len(data), size)
	}
	s.large++
	return nil
}

func (s *packSink) Has(_ context.Context, shas []gitpack.SHA) ([]bool, error) {
	return make([]bool, len(shas)), nil
}

func (*packSink) HistoryMark(context.Context) (gitpack.SHA, int64, error) {
	return gitpack.SHA{}, 0, nil
}

func (*packSink) SetHistoryMark(context.Context, gitpack.SHA, gitpack.SHA, int64) error { return nil }

func (s *packSink) ImportPack(_ context.Context, idx, pack []byte) error {
	s.sizes = append(s.sizes, len(pack))
	s.objects = append(s.objects, int(binary.BigEndian.Uint32(idx[8+255*4:])))
	return nil
}

// historyOrigin makes a repository of commits with incompressible blobs of 1 MiB, and with a blob just over the pack
// limit of an object in the last commit when large is set.
func historyOrigin(t *testing.T, commits []int, large bool) string {
	dir := t.TempDir()
	git := func(args ...string) {
		cmd := testcount.Command(t, "git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q", "-b", "main")
	for i, blobs := range commits {
		for j := range blobs + boolInt(large && i == len(commits)-1) {
			b := make([]byte, 1<<20+boolInt(j == blobs)*gitpack.MaxObjectBytes)
			_, _ = rand.Read(b)
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%d_%d", i, j)), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		git("add", "-A")
		git("commit", "-q", "-m", fmt.Sprint(i))
		if i == len(commits)-2 {
			refs := filepath.Join(dir, ".git", "refs", "heads")
			tip, err := os.ReadFile(filepath.Join(refs, "main"))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(refs, "parent"), tip, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return dir
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestImportHistoryBoundsEveryPack: a root commit of 5 incompressible 1 MiB blobs, and three commits whose range
// packs above a 4 MiB threshold, each reach the store only as packs of at most historyPackBytes, hold every object,
// and an oversize pack is never read into memory. A depth import of a tree above the threshold is bounded the same
// way, where one pack of the whole tree is refused by the store, and a small tree still imports. A blob over 16 MiB
// reaches the store alone, by PutBlob, from a depth import and from a history import, and never in a pack.
func TestImportHistoryBoundsEveryPack(t *testing.T) {
	t.Parallel()
	historyPackBytes, historyChunkBytes = 4<<20, 2<<20
	t.Cleanup(func() { historyPackBytes, historyChunkBytes = 48<<20, 32<<20 })
	readFile = func(name string) ([]byte, error) {
		if fi, err := os.Stat(name); err == nil && fi.Size() > historyPackBytes {
			t.Errorf("read %s of %d bytes; want a pack over the threshold never loaded", name, fi.Size())
		}
		return os.ReadFile(name)
	}
	t.Cleanup(func() { readFile = os.ReadFile })
	origins := map[string]string{}
	for _, tc := range []struct {
		name    string
		commits []int
		objects int
		depth   int
		large   bool
	}{
		{"one commit above the threshold", []int{5}, 5 + 2, 0, false},
		{"a range above the threshold", []int{2, 2, 2}, 6 + 3 + 3, 0, false},
		{"a depth import of a tree above the threshold", []int{2, 2, 2}, 6 + 2, 1, false},
		{"a depth import of a small tree", []int{1}, 1 + 2, 1, false},
		{"a depth import of a large blob", []int{1}, 1 + 2, 1, true},
		{"a history import of a large blob", []int{1}, 1 + 2, 0, true},
	} {
		key := fmt.Sprint(tc.commits, tc.large)
		if origins[key] == "" {
			origins[key] = historyOrigin(t, tc.commits, tc.large)
		}
		origin := origins[key]
		if tc.depth == 1 && len(tc.commits) > 1 {
			t.Run("depth one sends only missing objects", func(t *testing.T) { checkDepthImport(t, origin) })
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var sink packSink
			var err error
			if tc.depth > 0 {
				_, err = Import(t.Context(), &sink, "https://fixture.test"+origin, "HEAD", tc.depth)
			} else {
				_, _, err = ImportHistory(t.Context(), &sink, "https://fixture.test"+origin, "HEAD", t.Logf)
			}
			if err != nil {
				t.Fatal(err)
			}
			total := 0
			for i, n := range sink.sizes {
				if int64(n) > historyPackBytes {
					t.Errorf("pack %d has %d bytes; want at most %d", i, n, historyPackBytes)
				}
				total += sink.objects[i]
			}
			if total != tc.objects || sink.large != boolInt(tc.large) {
				t.Errorf("packs hold %d objects and %d blobs went alone; want %d and %d", total, sink.large, tc.objects, boolInt(tc.large))
			}
		})
	}
}

type depthSink struct {
	packSink
	held  map[gitpack.SHA]bool
	fail  error
	packs []*gitpack.Pack
}

func (s *depthSink) Has(_ context.Context, names []gitpack.SHA) ([]bool, error) {
	held := make([]bool, len(names))
	for i, name := range names {
		held[i] = s.held[name]
	}
	return held, s.fail
}

func (s *depthSink) ImportPack(ctx context.Context, idx, data []byte) error {
	p, err := gitpack.NewPack(idx, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if err := p.Verify(ctx, idx, data); err != nil {
		return err
	}
	s.packs = append(s.packs, p)
	return nil
}

func checkDepthImport(t *testing.T, origin string) {
	t.Helper()
	remote := "https://fixture.test" + origin
	st := &depthSink{held: map[gitpack.SHA]bool{}}
	run := func() gitpack.SHA {
		t.Helper()
		st.packs = nil
		head, err := Import(t.Context(), st, remote, "HEAD", 1)
		if err != nil {
			t.Fatal(err)
		}
		return head
	}
	parent, err := Import(t.Context(), st, remote, "refs/heads/parent", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range st.packs {
		for name := range p.Names() {
			st.held[name] = true
		}
	}
	if !st.held[parent] {
		t.Fatal("parent not stored")
	}
	head := run()
	var blob gitpack.SHA
	sent := 0
	for _, p := range st.packs {
		for name := range p.Names() {
			if st.held[name] {
				t.Errorf("sent held object %s", name)
			}
			sent++
			kind, _, err := p.Get(name)
			if err != nil {
				t.Fatal(err)
			}
			if kind == gitpack.Blob {
				blob = name
			}
			st.held[name] = true
		}
	}
	if sent != 4 || !st.held[head] {
		t.Errorf("sent %d, want two blobs, tree and commit", sent)
	}
	delete(st.held, blob)
	run()
	if len(st.packs) != 1 || st.packs[0].Count() != 1 || !st.packs[0].Has(blob) {
		t.Error("a held tree and commit must not hide a missing blob")
	}
	st.held = map[gitpack.SHA]bool{blob: true}
	st.fail = errors.New("cannot check objects")
	st.packs = nil
	if _, err := Import(t.Context(), st, remote, "HEAD", 1); !errors.Is(err, st.fail) || len(st.packs) != 0 {
		t.Errorf("failed has: %v, %d packs", err, len(st.packs))
	}
	st.fail = nil
	run()
	if len(st.packs) < 2 || !st.packs[len(st.packs)-1].Has(head) {
		t.Fatal("want multiple packs with the commit last")
	}
	for i, p := range st.packs {
		if p.Has(blob) || i < len(st.packs)-1 && p.Has(head) {
			t.Errorf("pack %d contains a held blob or an early commit", i)
		}
	}
}

// TestChunkObjectsBoundsBytesAndCount: 300,000 small blobs stay under the byte bound but would make an index over
// the 8 MiB limit of the store, so a chunk also stops at maxObjects; a blob over the byte bound stands alone.
func TestChunkObjectsBoundsBytesAndCount(t *testing.T) {
	t.Parallel()
	var small []histObj
	for i := range 250 {
		small = append(small, histObj{0, 10, fmt.Sprint("b", i)})
	}
	for _, tc := range []struct {
		name  string
		in    []histObj
		bytes int64
		count int
		want  []int
	}{
		{"count", small, 1 << 20, 100, []int{100, 100, 50}},
		{"bytes", small, 1000, 1000, []int{100, 100, 50}},
		{"a blob over the bound", []histObj{{0, 500, "big"}, {0, 1, "a"}}, 100, 10, []int{1, 1}},
	} {
		var got []int
		for _, c := range chunkObjects(tc.in, tc.bytes, tc.count) {
			got = append(got, len(c))
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: chunk sizes %v; want %v", tc.name, got, tc.want)
		}
	}
}

// TestGitCallsCarryMemoryBounds: a git call that runs without the pack and mapping limits holds a window of
// objects for each CPU and maps the pack whole, so its memory follows the objects and the CPU count.
func TestGitCallsCarryMemoryBounds(t *testing.T) {
	t.Parallel()
	args := gitRepo{dir: t.TempDir()}.cmd(t.Context(), nil, "pack-objects").Args
	i := slices.Index(args, "pack-objects")
	for _, key := range []string{"pack.windowMemory=", "core.packedGitLimit=", "core.packedGitWindowSize=", "core.deltaBaseCacheLimit=", "pack.deltaCacheSize=", "pack.threads="} {
		if !slices.ContainsFunc(args[:i], func(a string) bool { return len(a) > len(key) && a[:len(key)] == key }) {
			t.Errorf("git call has no %s before its command: %v", key, args)
		}
	}
}

// TestGitFailureOnAFullDiskNamesTheTempDirectory: a git call that fails with ENOSPC returns ErrTempFull, so an
// operator sees what to resize and not a bare git status.
func TestGitFailureOnAFullDiskNamesTheTempDirectory(t *testing.T) {
	t.Parallel()
	if err := gitError("fetch", io.EOF, "fatal: write error: No space left on device"); !errors.Is(err, ErrTempFull) {
		t.Fatalf("err = %v, want ErrTempFull", err)
	}
	if err := gitError("fetch", io.EOF, "fatal: bad object"); errors.Is(err, ErrTempFull) {
		t.Fatalf("err = %v, want no ErrTempFull", err)
	}
}
