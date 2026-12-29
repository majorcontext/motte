package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/signing"
)

const layerPrefetch = "vfs.layer.prefetch"

// nodeLog prints one line of JSON for each event of a node process.
type nodeLog struct {
	spanLog
	out   *json.Encoder
	fills sync.WaitGroup
}

func (l *nodeLog) say(e burstEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.out.Encode(e)
}

func (l *nodeLog) OnEnd(sp sdktrace.ReadOnlySpan) {
	if sp.Name() != layerPrefetch {
		return
	}
	text := ""
	for _, a := range sp.Attributes() {
		text += fmt.Sprintf("%s=%s ", a.Key, a.Value.Emit())
	}
	l.say(burstEvent{Kind: "fill", Ms: float64(sp.EndTime().Sub(sp.StartTime())) / 1e6, Failed: !strings.Contains(text, "outcome=done"), Text: text})
	l.fills.Done()
}

// timedCalls reports the time of each call to its headers and to the end of its body.
type timedCalls struct {
	rt  http.RoundTripper
	log *nodeLog
}

func (t timedCalls) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/vcs/"), "/")
	name := r.Method + " " + parts[0]
	if last := parts[len(parts)-1]; len(parts) > 1 && len(last) < 20 {
		name += "/" + last
	}
	res, err := t.rt.RoundTrip(r)
	e := burstEvent{Kind: "call", Name: name, HeadMs: float64(time.Since(start)) / 1e6}
	if err != nil {
		e.Ms, e.Failed = e.HeadMs, true
		t.log.say(e)
		return nil, err
	}
	var once sync.Once
	res.Body = &timedBody{ReadCloser: res.Body, end: func(cut bool) {
		once.Do(func() {
			e.Ms, e.Failed = float64(time.Since(start))/1e6, cut || res.StatusCode >= 400
			t.log.say(e)
		})
	}}
	return res, nil
}

type timedBody struct {
	io.ReadCloser
	// end takes whether the body failed before its end.
	end func(cut bool)
}

func (b *timedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.end(err != io.EOF)
	}
	return n, err
}

func (b *timedBody) Close() error {
	defer b.end(false)
	return b.ReadCloser.Close()
}

// runBurstNode mounts its workspaces as the node plugin does, up to the kernel: the base commit, then each layer, which the
// workspaces of a node share. A try that fails or passes its limit starts again after a pause that doubles.
func runBurstNode(ctx context.Context, in io.Reader, out io.Writer) error {
	var n burstNode
	if err := json.NewDecoder(in).Decode(&n); err != nil {
		return err
	}
	key, err := signing.ParsePrivate(n.Key)
	if err != nil {
		return err
	}
	base, err := gitpack.ParseSHA(n.Base)
	if err != nil {
		return err
	}
	log := &nodeLog{out: json.NewEncoder(out)}
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(log)))
	hc := &http.Client{Transport: timedCalls{&http.Transport{MaxIdleConnsPerHost: 64}, log}}
	signer := grant.Signer{Kid: "bench", Key: key}
	var mu sync.Mutex
	shared := map[string]*lower.VFS{}
	mount := func(ctx context.Context, m burstMount) (*lower.VFS, error) {
		ctx, cancel := context.WithTimeout(ctx, n.Limit)
		defer cancel()
		st := &store.HTTPStore{BaseURL: n.URL, Client: hc, Grant: func(context.Context) (string, error) {
			return signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: m.WS, Epoch: 1, Repo: n.Repo, Exp: time.Now().Add(grant.NodeLife).Unix()})
		}}
		cache := store.NewCache(st, filepath.Join(n.Dir, "cache"))
		cache.Trees = store.TreesOf(n.Repo)
		if err := cache.UseSegments(); err != nil {
			return nil, err
		}
		upper := filepath.Join(n.Dir, m.WS)
		if err := os.MkdirAll(upper, 0o700); err != nil {
			return nil, err
		}
		cfg := lower.Config{Store: st, CacheDir: cache.Dir, Cache: cache}
		bottom := cfg
		bottom.UpperDir, bottom.Base = upper, base
		v, err := lower.New(ctx, bottom)
		if err != nil {
			return nil, fmt.Errorf("base: %w", err)
		}
		for _, k := range n.Layers {
			row, err := st.Layer(ctx, k)
			if err != nil {
				return nil, fmt.Errorf("layer row: %w", err)
			}
			mu.Lock()
			if shared[k] == nil {
				c := cfg
				c.Cache, c.Trees = nil, store.TreesOfLayers()
				if c.Tree, err = gitpack.ParseSHA(row.Tree); err == nil {
					c.TreeTime, c.Layer, c.Prefetch = time.Unix(1700000000, 0), true, true
					if n.Chunks {
						c.LayerKey = k
					}
					log.fills.Add(1)
					if shared[k], err = lower.New(ctx, c); err != nil {
						shared[k] = nil
						log.fills.Done()
					}
				}
			}
			mu.Unlock()
			if err != nil {
				return nil, fmt.Errorf("layer: %w", err)
			}
		}
		return v, nil
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i, m := range n.Mounts {
		wg.Go(func() {
			pause := 500 * time.Millisecond
			_ = slowBucket{d: m.At - time.Since(start)}.wait(ctx)
			first := time.Now()
			for try := 1; ctx.Err() == nil; try++ {
				began := time.Now()
				v, err := mount(ctx, m)
				e := burstEvent{Kind: "try", Name: m.WS, Try: try, Ms: float64(time.Since(began)) / 1e6, Failed: err != nil}
				if err != nil {
					e.Text = err.Error()
				}
				log.say(e)
				if err != nil {
					_ = slowBucket{d: pause}.wait(ctx)
					pause = min(2*pause, 2*time.Minute)
					continue
				}
				log.say(burstEvent{Kind: "start", Name: m.WS, Try: try, Ms: float64(time.Since(first)) / 1e6})
				mu.Lock()
				mounted := maps.Clone(shared)
				mu.Unlock()
				began = time.Now()
				var g errgroup.Group
				g.SetLimit(8)
				for k, l := range mounted {
					for _, f := range n.Work[k] {
						g.Go(func() error {
							_, err := l.ReadFile(ctx, f)
							return err
						})
					}
				}
				err = g.Wait()
				log.say(burstEvent{Kind: "work", Name: m.WS, Try: i, Ms: float64(time.Since(began)) / 1e6, Failed: err != nil})
				for range 100 {
					began := time.Now()
					_, err := v.ReadFile(ctx, n.Files[rand.IntN(len(n.Files))])
					log.say(burstEvent{Kind: "open", Ms: float64(time.Since(began)) / 1e6, Failed: err != nil})
					_ = slowBucket{d: 100 * time.Millisecond}.wait(ctx)
				}
				return
			}
		})
	}
	wg.Wait()
	log.fills.Wait()
	return ctx.Err()
}

type burstRun struct {
	node  string
	plan  []burstNode
	url   string
	small int
	blobs []string
	grant client.GrantFunc
	waits *waitLog
	seen  *rangeLog
}

// burstReport runs the node processes beside the small requests, and prints what each saw.
func burstReport(ctx context.Context, r burstRun) error {
	var mu sync.Mutex
	ms, failed := map[string][]float64{}, map[string]int{}
	texts := map[string]int{}
	add := func(name string, d float64, bad bool) {
		mu.Lock()
		defer mu.Unlock()
		if bad {
			failed[name]++
		}
		ms[name] = append(ms[name], d)
	}
	self := r.node
	if self == "" {
		var err error
		if self, err = os.Executable(); err != nil {
			return err
		}
	}
	start := time.Now()
	busy, idle := context.WithCancel(ctx)
	defer idle()
	var small, nodes sync.WaitGroup
	c := client.New(r.url, r.grant, client.WithBudget(0))
	loop := func(name string, pause time.Duration, f func() error) {
		small.Go(func() {
			for busy.Err() == nil {
				began := time.Now()
				err := f()
				add(name, float64(time.Since(began))/1e6, err != nil)
				_ = slowBucket{d: pause}.wait(busy)
			}
		})
	}
	for range r.small {
		loop("small: read one blob", 100*time.Millisecond, func() error {
			_, err := c.Blobs(ctx, []string{r.blobs[rand.IntN(len(r.blobs))]})
			return err
		})
		loop("small: write one blob", 200*time.Millisecond, func() error {
			_, err := c.PutObjects(ctx, []client.Object{{Type: "blob", Data: fmt.Appendf(nil, "%d %d", rand.Int64(), rand.Int64())}})
			return err
		})
	}
	var heap, sys uint64
	small.Go(func() {
		for busy.Err() == nil {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			heap, sys = max(heap, m.HeapInuse), max(sys, m.Sys-m.HeapReleased)
			_ = slowBucket{d: 250 * time.Millisecond}.wait(busy)
		}
	})
	var firstErr error
	for i, n := range r.plan {
		in, err := json.Marshal(n)
		if err != nil {
			return err
		}
		nodes.Go(func() {
			cmd := exec.CommandContext(ctx, self, "burst-node")
			var stderr bytes.Buffer
			cmd.Stdin, cmd.Stderr = bytes.NewReader(in), &stderr
			out, err := cmd.StdoutPipe()
			if err == nil {
				err = cmd.Start()
			}
			if err == nil {
				for lines := bufio.NewScanner(out); lines.Scan(); {
					var e burstEvent
					if json.Unmarshal(lines.Bytes(), &e) != nil {
						continue
					}
					switch e.Kind {
					case "call":
						add("call: "+e.Name, e.Ms, e.Failed)
						add("call to headers: "+e.Name, e.HeadMs, e.Failed)
					case "try":
						add("mount: one try", e.Ms, e.Failed)
						if e.Failed {
							mu.Lock()
							texts[strings.SplitN(e.Text, "http://", 2)[0]]++
							mu.Unlock()
						}
					case "start":
						add("mount: first try to success", e.Ms, false)
					case "work":
						who := "first workspace of a node"
						if e.Try > 0 {
							who = "later workspace of a node"
						}
						add(who+": first read of many files", e.Ms, e.Failed)
					case "open":
						add("workspace: open one file", e.Ms, e.Failed)
					case "fill":
						add("fill of one layer", e.Ms, e.Failed)
					}
				}
				err = cmd.Wait()
			}
			if err != nil {
				mu.Lock()
				firstErr = fmt.Errorf("node %d: %w: %s", i, err, stderr.String())
				mu.Unlock()
			}
		})
	}
	nodes.Wait()
	took := time.Since(start)
	idle()
	small.Wait()
	report := struct {
		Seconds float64               `json:"seconds"`
		Times   map[string]burstStats `json:"times"`
		Waits   map[string]burstStats `json:"memory_waits"`
		Errors  map[string]int        `json:"mount_errors,omitempty"`
		Bucket  rangeStats            `json:"bucket"`
		HeapMiB uint64                `json:"heap_mib"`
		SysMiB  uint64                `json:"sys_mib"`
	}{Seconds: took.Seconds(), Times: map[string]burstStats{}, Waits: map[string]burstStats{}, Errors: texts,
		Bucket: r.seen.stats(), HeapMiB: heap >> 20, SysMiB: sys >> 20}
	for name, d := range ms {
		report.Times[name] = burstStat(d, failed[name])
	}
	r.waits.mu.Lock()
	for _, name := range slices.Sorted(maps.Keys(r.waits.by)) {
		report.Waits[name] = burstStat(r.waits.by[name], 0)
	}
	r.waits.mu.Unlock()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(report); err != nil {
		return err
	}
	return firstErr
}
