package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/testserver"
)

const (
	benchDirs  = 100
	benchFiles = 100
	benchBig   = 33 << 20
)

func benchText(r *rand.Rand, n int) []byte {
	words := []string{"func", "return", "if err != nil", "ctx", "store", "blob", "tree", "}", "{", "for", "range", "defer", "var", "const", "type", "struct"}
	var b strings.Builder
	for b.Len() < n {
		for range 1 + r.IntN(8) {
			b.WriteString(words[r.IntN(len(words))] + " " + strconv.Itoa(r.IntN(1000)) + " ")
		}
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

type benchTree struct {
	root    gitpack.SHA
	objects []gitpack.Object
	files   []store.Entry
	blobs   map[gitpack.SHA][]byte
}

func newBenchTree() *benchTree {
	r := rand.New(rand.NewPCG(1, 2))
	t := &benchTree{blobs: map[gitpack.SHA][]byte{}}
	var trees []gitpack.Object
	var root []byte
	for d := range benchDirs {
		var dir []byte
		for f := range benchFiles {
			data := benchText(r, 500+int(r.ExpFloat64()*3500))
			sha := gitpack.Hash(gitpack.Blob, data)
			t.objects = append(t.objects, gitpack.Object{Type: gitpack.Blob, Data: data})
			t.files = append(t.files, store.Entry{Name: fmt.Sprintf("f%03d", f), Mode: 0o100644, SHA: sha, Size: int64(len(data))})
			t.blobs[sha] = data
			dir = append(dir, fmt.Sprintf("100644 f%03d\x00", f)...)
			dir = append(dir, sha[:]...)
		}
		sha := gitpack.Hash(gitpack.Tree, dir)
		trees = append(trees, gitpack.Object{Type: gitpack.Tree, Data: dir})
		root = append(root, fmt.Sprintf("40000 d%03d\x00", d)...)
		root = append(root, sha[:]...)
	}
	t.objects = append(append(t.objects, trees...), gitpack.Object{Type: gitpack.Tree, Data: root})
	t.root = gitpack.Hash(gitpack.Tree, root)
	return t
}

func walkOrder(c *store.Cache, tr *store.Tree) []store.Entry {
	var flat []store.Entry
	for _, d := range tr.Entries {
		flat = append(flat, c.CachedTree(context.Background(), d.SHA).Entries...)
	}
	return flat
}

func readAll(b testing.TB, c *store.Cache, flat []store.Entry) {
	for i, e := range flat {
		f, err := c.Open(b.Context(), e, func(yield func(store.Entry) bool) {
			for _, x := range flat[i+1:] {
				if !yield(x) {
					return
				}
			}
		})
		if err != nil {
			b.Fatal(err)
		}
		f.Close()
	}
}

// BenchmarkColdRead needs -benchtime=1x: the second read of a replica is warm.
func BenchmarkColdRead(b *testing.B) {
	tree := newBenchTree()
	big := make([]byte, benchBig)
	rb := rand.New(rand.NewPCG(3, 4))
	for i := range big {
		big[i] = byte(rb.Uint32())
	}
	bigSHA := gitpack.Hash(gitpack.Blob, big)
	for _, l := range []time.Duration{0, 20 * time.Millisecond} {
		for _, segments := range []bool{false, true} {
			b.Run(fmt.Sprintf("latency=%s/segments=%v", l, segments), func(b *testing.B) {
				var lat atomic.Int64
				srv := testserver.Start(b, testserver.WithReplicas(1), testserver.WithFaults(testserver.Faults{BucketGet: func(context.Context, string) error {
					time.Sleep(time.Duration(lat.Load())) //lint:allow wallclock the wait stands in for the latency of an object store
					return nil
				}}))
				const repo = "gh:acme/widgets"
				ctx := b.Context()
				if _, err := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(b)), client.WithBudget(0)).Claim(ctx, "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
					b.Fatal(err)
				}
				grant := client.StaticGrant(srv.NodeGrant(b, "w1", 1, repo))
				writer := &store.HTTPStore{BaseURL: srv.URL, Grant: grant}
				for i := 0; i < len(tree.objects); i += 2000 {
					if err := writer.PutObjects(ctx, tree.objects[i:min(i+2000, len(tree.objects))]); err != nil {
						b.Fatal(err)
					}
				}
				if err := writer.PutBlob(ctx, bigSHA, int64(len(big)), bytes.NewReader(big)); err != nil {
					b.Fatal(err)
				}
				lat.Store(int64(l))
				b.ResetTimer()
				var treeT, filesT, bigT time.Duration
				for range b.N {
					dir := filepath.Join(b.TempDir(), "cache")
					c := store.NewCache(&store.HTTPStore{BaseURL: srv.Replicas[0], Grant: grant}, dir)
					if segments {
						if err := c.UseSegments(); err != nil {
							b.Fatal(err)
						}
					}
					t0 := time.Now()
					tr, err := c.Tree(ctx, tree.root)
					if err != nil {
						b.Fatal(err)
					}
					flat := walkOrder(c, tr)
					t1 := time.Now()
					readAll(b, c, flat)
					t2 := time.Now()
					f, err := c.Open(ctx, store.Entry{SHA: bigSHA, Mode: 0o100644, Size: int64(len(big))}, nil)
					if err != nil {
						b.Fatal(err)
					}
					f.Close()
					treeT, filesT, bigT = treeT+t1.Sub(t0), filesT+t2.Sub(t1), bigT+time.Since(t2)
					_ = c.Close()
					_ = os.RemoveAll(dir)
				}
				ms := func(d time.Duration) float64 { return float64(d.Milliseconds()) / float64(b.N) }
				b.ReportMetric(ms(treeT), "tree-ms")
				b.ReportMetric(ms(filesT), "files-ms")
				b.ReportMetric(ms(bigT), "large-ms")
			})
		}
	}
}

type benchBlobs struct {
	store.Store
	blobs map[gitpack.SHA][]byte
}

func (s benchBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

func BenchmarkCacheWrite(b *testing.B) {
	tree := newBenchTree()
	for _, mode := range []string{"files-1", "files-8", "segments"} {
		b.Run(mode, func(b *testing.B) {
			for range b.N {
				dir := filepath.Join(b.TempDir(), "cache")
				c := store.NewCache(benchBlobs{blobs: tree.blobs}, dir)
				switch mode {
				case "files-1":
					c.WriteWorkers = 1
				case "segments":
					if err := c.UseSegments(); err != nil {
						b.Fatal(err)
					}
				}
				readAll(b, c, tree.files)
				_ = c.Close()
				_ = os.RemoveAll(dir)
			}
		})
	}
}

type deadStore struct{ store.Store }

func (deadStore) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return gitpack.SHA{}, time.Time{}, errors.New("the store is not reachable")
}

func (deadStore) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	return nil, errors.New("the store is not reachable")
}

func (deadStore) Blobs(context.Context, []gitpack.SHA) ([][]byte, error) {
	return nil, errors.New("the store is not reachable")
}

func (deadStore) StreamBlobs(context.Context, []gitpack.SHA, func(gitpack.SHA, []byte) error) error {
	return errors.New("the store is not reachable")
}

func BenchmarkWarmRead(b *testing.B) {
	tree := newBenchTree()
	dir := b.TempDir()
	trees := store.NewTreeCache(store.DefaultTreeEntries)
	open := func(st store.Store) *store.Cache {
		c := store.NewCache(st, dir)
		c.Trees = trees
		if err := c.UseSegments(); err != nil {
			b.Fatal(err)
		}
		return c
	}
	for i := range benchDirs {
		dir := tree.files[i*benchFiles : (i+1)*benchFiles]
		trees.Add(store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(dir)), dir))
	}
	var root []store.Entry
	for i := range benchDirs {
		dir := tree.files[i*benchFiles : (i+1)*benchFiles]
		root = append(root, store.Entry{Name: fmt.Sprintf("d%03d", i), Mode: 0o40000, SHA: gitpack.Hash(gitpack.Tree, store.EncodeTree(dir))})
	}
	warm := open(benchBlobs{blobs: tree.blobs})
	readAll(b, warm, tree.files)
	_ = warm.Close()
	b.ResetTimer()
	for range b.N {
		c := open(deadStore{})
		for _, d := range root {
			if _, err := c.Tree(b.Context(), d.SHA); err != nil {
				b.Fatal(err)
			}
		}
		readAll(b, c, tree.files)
		_ = c.Close()
	}
}
