//go:build linux

package lower

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/testserver"
)

const (
	layerRoots = 24
	layerPkgs  = 560
	layerFiles = 8
)

type layerFixture struct {
	root     gitpack.SHA
	files    []string
	jsons    []string
	dirs     []string
	trees    int
	objects  int
	putBytes int64
}

type objectSink struct {
	ctx   context.Context
	st    *store.HTTPStore
	g     *errgroup.Group
	mu    sync.Mutex
	cur   []gitpack.Object
	trees []gitpack.Object
	size  int64
}

func (s *objectSink) add(o gitpack.Object) {
	s.mu.Lock()
	s.cur = append(s.cur, o)
	s.size += int64(len(o.Data))
	var flush []gitpack.Object
	if len(s.cur) >= 90000 || s.size >= 30<<20 {
		flush, s.cur, s.size = s.cur, nil, 0
	}
	s.mu.Unlock()
	if flush != nil {
		s.g.Go(func() error { return s.st.PutObjects(s.ctx, flush) })
	}
}

func (s *objectSink) tree(es []store.Entry) gitpack.SHA {
	data := store.EncodeTree(es)
	s.trees = append(s.trees, gitpack.Object{Type: gitpack.Tree, Data: data})
	return gitpack.Hash(gitpack.Tree, data)
}

func buildLayer(b testing.TB, ctx context.Context, st *store.HTTPStore) layerFixture {
	r := rand.New(rand.NewPCG(7, 8))
	var fx layerFixture
	g, _ := errgroup.WithContext(ctx)
	g.SetLimit(1)
	sink := &objectSink{ctx: ctx, st: st, g: g}
	file := func(name string, size int) store.Entry {
		data := make([]byte, size)
		n := copy(data, fmt.Sprintf("%s %d\n", name, fx.objects))
		for i := n; i < size; i++ {
			data[i] = byte('a' + r.IntN(26))
		}
		fx.objects++
		fx.putBytes += int64(size)
		sink.add(gitpack.Object{Type: gitpack.Blob, Data: data})
		return store.Entry{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, data), Size: int64(size)}
	}
	small := func() int { return min(100+int(r.ExpFloat64()*700), 60<<10) }
	var rootEntries []store.Entry
	for ri := range layerRoots {
		rname := fmt.Sprintf("root%02d", ri)
		var pkgs []store.Entry
		for pi := range layerPkgs {
			pname := fmt.Sprintf("pkg%04d", pi)
			base := path.Join(rname, pname)
			var top []store.Entry
			pj := file("package.json", 200+r.IntN(400))
			top = append(top, pj, file("index.js", small()), file("README.md", small()), file("LICENSE", 1100))
			fx.files = append(fx.files, path.Join(base, "package.json"), path.Join(base, "index.js"), path.Join(base, "README.md"), path.Join(base, "LICENSE"))
			fx.jsons = append(fx.jsons, path.Join(base, "package.json"))
			for _, sub := range []string{"lib", "dist"} {
				var es []store.Entry
				for fi := range layerFiles {
					name := fmt.Sprintf("m%02d.js", fi)
					es = append(es, file(name, small()))
					fx.files = append(fx.files, path.Join(base, sub, name))
				}
				top = append(top, store.Entry{Name: sub, Mode: 0o40000, SHA: sink.tree(es)})
				fx.dirs = append(fx.dirs, path.Join(base, sub))
				fx.trees++
			}
			fx.dirs = append(fx.dirs, base)
			pkgs = append(pkgs, store.Entry{Name: pname, Mode: 0o40000, SHA: sink.tree(top)})
			fx.trees++
		}
		rootEntries = append(rootEntries, store.Entry{Name: rname, Mode: 0o40000, SHA: sink.tree(pkgs)})
		fx.trees++
	}
	fx.root = sink.tree(rootEntries)
	fx.trees++
	sink.mu.Lock()
	rest := sink.cur
	sink.mu.Unlock()
	if err := st.PutObjects(ctx, rest); err != nil {
		b.Fatal(err)
	}
	if err := g.Wait(); err != nil {
		b.Fatal(err)
	}
	if err := st.PutObjects(ctx, sink.trees); err != nil {
		b.Fatal(err)
	}
	return fx
}

type countingStore struct {
	store.Store
	calls  atomic.Int64
	refuse bool
}

func (c *countingStore) count() error {
	c.calls.Add(1)
	if c.refuse {
		return errors.New("the store is not reachable")
	}
	return nil
}

func (c *countingStore) TreeBulk(ctx context.Context, sha gitpack.SHA, n int) ([]*store.Tree, error) {
	if err := c.count(); err != nil {
		return nil, err
	}
	return c.Store.TreeBulk(ctx, sha, n)
}

func (c *countingStore) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if err := c.count(); err != nil {
		return nil, err
	}
	return c.Store.Blobs(ctx, shas)
}

func (c *countingStore) StreamBlobs(ctx context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	if err := c.count(); err != nil {
		return err
	}
	return c.Store.(store.BlobStreamBatcher).StreamBlobs(ctx, shas, fn)
}

func parallel(paths []string, workers int, fn func(p string)) time.Duration {
	start := time.Now()
	var wg sync.WaitGroup
	var next atomic.Int64
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(paths) {
					return
				}
				fn(paths[i])
			}
		}()
	}
	wg.Wait()
	return time.Since(start)
}

func BenchmarkLayerFirstAccess(b *testing.B) {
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
	fx := buildLayer(b, ctx, &store.HTTPStore{BaseURL: srv.URL, Grant: grant})
	b.Logf("layer: %d files, %d trees, %d MiB", fx.objects, fx.trees, fx.putBytes>>20)
	lat.Store(int64(20 * time.Millisecond))
	for _, arm := range []string{"lazy", "prefetch", "prefetch-warm", "prefetch-pnpm"} {
		b.Run(arm, func(b *testing.B) {
			for range b.N {
				dir := b.TempDir()
				trees := store.NewTreeCache(store.DefaultTreeEntries)
				open := func(refuse bool) (*VFS, *countingStore, time.Duration) {
					st := &countingStore{Store: &store.HTTPStore{BaseURL: srv.Replicas[0], Grant: grant}, refuse: refuse}
					c := store.NewCache(st, dir)
					c.Trees = trees
					if err := c.UseSegments(); err != nil {
						b.Fatal(err)
					}
					t0 := time.Now()
					v, err := New(ctx, Config{Store: st, Cache: c, Tree: fx.root, TreeTime: time.Unix(1, 0), Prefetch: arm != "lazy"})
					if err != nil {
						b.Fatal(err)
					}
					return v, st, time.Since(t0)
				}
				if arm == "prefetch-warm" {
					v, _, _ := open(false)
					t0 := time.Now()
					<-v.treesReady
					b.Logf("first mount: trees ready after %v", time.Since(t0))
					waitPrefetch(v)
					b.Logf("first mount: blobs ready after %v", time.Since(t0))
					v.Close()
					v.c.Close()
				}
				v, st, mount := open(arm == "prefetch-warm")
				readyAt := time.Now()
				var treesT time.Duration
				if v.treesReady != nil && arm != "prefetch-pnpm" {
					<-v.treesReady
					treesT = time.Since(readyAt)
				}
				files, jsons := fx.files, fx.jsons
				if arm == "prefetch-pnpm" {
					files, jsons = nil, nil
				}
				statT := parallel(files, 16, func(p string) {
					if _, errno := v.resolve(ctx, p); errno != 0 {
						b.Error(p, errno)
					}
				})
				readT := parallel(jsons, 16, func(p string) {
					vw, errno := v.resolve(ctx, p)
					if errno != 0 {
						b.Error(p, errno)
						return
					}
					f, err := v.c.Open(ctx, vw.be, v.readAhead(context.Background(), p))
					if err != nil {
						b.Error(p, err)
						return
					}
					f.Close()
				})
				pnpmT := parallel(fx.dirs, 16, func(p string) {
					vw, errno := v.resolve(ctx, p)
					if errno != 0 {
						b.Error(p, errno)
						return
					}
					for _, e := range vw.baseTree.Entries {
						if e.IsDir() {
							continue
						}
						ev, _ := v.resolve(ctx, path.Join(p, e.Name))
						if strings.HasSuffix(e.Name, ".json") {
							f, err := v.c.Open(ctx, ev.be, v.readAhead(context.Background(), path.Join(p, e.Name)))
							if err != nil {
								b.Error(p, err)
								return
							}
							f.Close()
						}
					}
				})
				ms := func(d time.Duration) float64 { return float64(d.Milliseconds()) }
				b.ReportMetric(ms(mount), "mount-ms")
				b.ReportMetric(ms(treesT), "trees-ready-ms")
				b.ReportMetric(ms(statT), "stat-all-ms")
				b.ReportMetric(ms(readT), "read-pkgjson-ms")
				b.ReportMetric(ms(pnpmT), "pnpm-pass-ms")
				b.ReportMetric(float64(st.calls.Load()), "store-calls")
				v.Close()
				_ = v.c.Close()
			}
		})
	}
}

func waitPrefetch(v *VFS) {
	v.prefetchWG.Wait()
}
