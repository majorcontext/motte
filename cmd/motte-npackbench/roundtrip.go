package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/npack"
)

type object struct {
	oid  gitpack.SHA
	kind gitpack.Type
	body []byte
}

type packFile struct {
	path string
	info npack.Info
}

type worker struct {
	dir     string
	limit   int64
	mu      sync.Mutex
	packs   []packFile
	where   map[gitpack.SHA]int
	f       *os.File
	bw      *bufio.Writer
	w       *npack.Writer
	written int64
	logical int64
	stats   map[string]int64
}

type report struct {
	Repo          string           `json:"repo"`
	Objects       int64            `json:"objects"`
	Kinds         map[string]int64 `json:"kinds"`
	Reps          map[string]int64 `json:"representations"`
	LogicalBytes  int64            `json:"logical_bytes"`
	NativeBytes   int64            `json:"native_bytes"`
	NativePacks   int              `json:"native_packs"`
	GitPackBytes  int64            `json:"git_pack_bytes"`
	WriteSeconds  float64          `json:"write_seconds"`
	VerifySeconds float64          `json:"verify_seconds"`
	Mismatches    int64            `json:"mismatches"`
	Oracle        string           `json:"oracle,omitempty"`
}

func roundtrip(args []string) error {
	fs := flag.NewFlagSet("roundtrip", flag.ContinueOnError)
	repo := fs.String("repo", "", "bare git repository")
	out := fs.String("out", "", "directory for the native packs")
	packMiB := fs.Int64("pack-mib", 64, "stored bytes of one native pack")
	workers := fs.Int("workers", runtime.NumCPU(), "writers")
	oracle := fs.Bool("oracle", false, "rebuild a git pack from the decoded objects and run git index-pack and git fsck --strict")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *repo == "" || *out == "" {
		return fmt.Errorf("-repo and -out are required")
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	ctx := context.Background()
	rep := report{Repo: filepath.Base(*repo), Kinds: map[string]int64{}, Reps: map[string]int64{}}
	ws := make([]*worker, *workers)
	for i := range ws {
		ws[i] = &worker{dir: filepath.Join(*out, strconv.Itoa(i)), limit: *packMiB << 20, where: map[gitpack.SHA]int{}, stats: map[string]int64{}}
		if err := os.MkdirAll(ws[i].dir, 0o755); err != nil {
			return err
		}
	}
	start := time.Now()
	owner := map[gitpack.SHA]int{}
	err := stream(ctx, *repo, func(chs []chan object) error {
		i := 0
		return catFile(ctx, *repo, func(o object) error {
			owner[o.oid] = i % len(chs)
			chs[i%len(chs)] <- o
			rep.Objects++
			rep.Kinds[o.kind.String()]++
			rep.LogicalBytes += int64(len(o.body))
			i++
			return nil
		})
	}, ws, func(w *worker, o object) error { return w.add(o) })
	if err != nil {
		return err
	}
	for _, w := range ws {
		if err := w.roll(); err != nil {
			return err
		}
		rep.NativePacks += len(w.packs)
		for _, p := range w.packs {
			rep.NativeBytes += p.info.Length
		}
	}
	rep.WriteSeconds = time.Since(start).Seconds()
	readers := make([][]*npack.Pack, len(ws))
	pages := npack.NewPageCache(256 << 20)
	for i, w := range ws {
		for _, p := range w.packs {
			f, err := os.Open(p.path)
			if err != nil {
				return err
			}
			pk, err := npack.Open(ctx, fileSource{f, p.info.Length}, p.info.TrailerSHA256, npack.Options{Pages: pages})
			if err != nil {
				return fmt.Errorf("open %s: %w", p.path, err)
			}
			if err := pk.CheckGraphCoverage(ctx); err != nil {
				return fmt.Errorf("check %s: %w", p.path, err)
			}
			readers[i] = append(readers[i], pk)
		}
	}
	var orc *oracleWriter
	if *oracle {
		if orc, err = newOracle(filepath.Join(*out, "oracle.git"), rep.Objects); err != nil {
			return err
		}
		orc.withSource(*repo)
	}
	var mu sync.Mutex
	start = time.Now()
	err = stream(ctx, *repo, func(chs []chan object) error {
		return catFile(ctx, *repo, func(o object) error { chs[owner[o.oid]] <- o; return nil })
	}, ws, func(w *worker, o object) error {
		i := ws2i(ws, w)
		pk := readers[i][w.where[o.oid]]
		e, ok, err := pk.Lookup(ctx, o.oid)
		if err != nil || !ok {
			return fmt.Errorf("lookup %s: %v", o.oid, err)
		}
		k, body, err := npack.Layers{pk}.Object(ctx, o.oid, npack.MaxLogical)
		mu.Lock()
		defer mu.Unlock()
		rep.Reps[[]string{"raw", "zstd", "concat"}[e.Rep]]++
		if err != nil || k != o.kind || !bytes.Equal(body, o.body) {
			rep.Mismatches++
			fmt.Fprintf(os.Stderr, "MISMATCH %s: %v\n", o.oid, err)
			return nil
		}
		if orc != nil {
			return orc.add(k, body)
		}
		return nil
	})
	if err != nil {
		return err
	}
	rep.VerifySeconds = time.Since(start).Seconds()
	rep.GitPackBytes = gitPackBytes(*repo)
	if orc != nil {
		if rep.Oracle, err = orc.check(); err != nil {
			return err
		}
	}
	return json.NewEncoder(os.Stdout).Encode(rep)
}

func ws2i(ws []*worker, w *worker) int {
	for i := range ws {
		if ws[i] == w {
			return i
		}
	}
	return -1
}

func stream(ctx context.Context, repo string, feed func([]chan object) error, ws []*worker, f func(*worker, object) error) error {
	chs := make([]chan object, len(ws))
	g, _ := errgroup.WithContext(ctx)
	for i, w := range ws {
		chs[i] = make(chan object, 64)
		g.Go(func() error {
			var first error
			for o := range chs[i] {
				if first == nil {
					first = f(w, o)
				}
			}
			return first
		})
	}
	err := feed(chs)
	for _, c := range chs {
		close(c)
	}
	return errorsJoin(err, g.Wait())
}

func errorsJoin(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

func catFile(ctx context.Context, repo string, f func(object) error) error {
	cmd := exec.CommandContext(ctx, "git", "-C", repo, "cat-file", "--batch-all-objects", "--batch", "--unordered")
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	r := bufio.NewReaderSize(out, 1<<20)
	for {
		line, err := r.ReadString('\n')
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		parts := strings.Fields(line)
		if len(parts) != 3 {
			return fmt.Errorf("cat-file: %q", line)
		}
		oid, err1 := gitpack.ParseSHA(parts[0])
		size, err2 := strconv.Atoi(parts[2])
		if err := errorsJoin(err1, err2); err != nil {
			return err
		}
		body := make([]byte, size+1)
		if _, err := io.ReadFull(r, body); err != nil {
			return err
		}
		if err := f(object{oid: oid, kind: gitpack.ParseType(parts[1]), body: body[:size]}); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return err
		}
	}
	return cmd.Wait()
}

func (w *worker) add(o object) error {
	if w.w == nil {
		f, err := os.Create(filepath.Join(w.dir, fmt.Sprintf("%05d.mnp", len(w.packs))))
		if err != nil {
			return err
		}
		w.f, w.bw = f, bufio.NewWriterSize(f, 1<<20)
		cw := &countWriter{w: w.bw, n: &w.written}
		w.w = npack.NewWriter(cw, npack.WriterOptions{})
	}
	oid, err := w.w.Add(o.kind, o.body)
	if err != nil {
		return err
	}
	if oid != o.oid {
		return fmt.Errorf("object %s hashes to %s", o.oid, oid)
	}
	w.where[oid] = len(w.packs)
	if w.written >= w.limit {
		return w.roll()
	}
	return nil
}

func (w *worker) roll() error {
	if w.w == nil {
		return nil
	}
	info, err := w.w.Close()
	if err == nil {
		err = w.bw.Flush()
	}
	if err == nil {
		err = w.f.Close()
	}
	if err != nil {
		return err
	}
	w.packs = append(w.packs, packFile{path: w.f.Name(), info: info})
	w.w, w.written = nil, 0
	return nil
}

type countWriter struct {
	w io.Writer
	n *int64
}

func (c *countWriter) Write(b []byte) (int, error) {
	n, err := c.w.Write(b)
	*c.n += int64(n)
	return n, err
}

type fileSource struct {
	f    *os.File
	size int64
}

func (s fileSource) Size() int64 { return s.size }

func (s fileSource) ReadRange(_ context.Context, off, n int64) ([]byte, error) {
	b := make([]byte, n)
	_, err := s.f.ReadAt(b, off)
	return b, err
}

func gitPackBytes(repo string) int64 {
	var total int64
	matches, _ := filepath.Glob(filepath.Join(repo, "objects", "pack", "*.pack"))
	for _, m := range matches {
		if st, err := os.Stat(m); err == nil {
			total += st.Size()
		}
	}
	return total
}
