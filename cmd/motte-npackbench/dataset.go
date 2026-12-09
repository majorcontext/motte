package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
)

type gitPackFile struct{ pack, idx string }

type Ref struct {
	OID  gitpack.SHA
	Kind gitpack.Type
	Size int64
}

type NativeLayer struct {
	Key  string
	Info npack.Info
}

type Dataset struct {
	Name    string
	Layers  int
	Native  []NativeLayer
	GitPack [][]gitPackFile
	Objects []Ref `json:"-"`
	First   []int `json:"-"`
	Tip     gitpack.SHA
	Current int
	Repo    string
}

func (d *Dataset) saveObjects(path string) error {
	b := make([]byte, 0, len(d.Objects)*29)
	for _, o := range d.Objects {
		b = append(b, o.OID[:]...)
		b = append(b, byte(o.Kind))
		b = binary.LittleEndian.AppendUint64(b, uint64(o.Size))
	}
	return os.WriteFile(path, b, 0o644)
}

func (d *Dataset) loadObjects(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	for ; len(b) >= 29; b = b[29:] {
		d.Objects = append(d.Objects, Ref{OID: gitpack.SHA(b[:20]), Kind: gitpack.Type(b[20]), Size: int64(binary.LittleEndian.Uint64(b[21:]))})
	}
	return nil
}

func gitOut(dir string, stdin string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out), nil
}

func rangePacks(repo, work, rev string, layers, maxPackMiB int) ([][]gitPackFile, gitpack.SHA, error) {
	out, err := gitOut(repo, "", "rev-list", "--first-parent", "--reverse", rev)
	if err != nil {
		return nil, gitpack.SHA{}, err
	}
	commits := strings.Fields(out)
	if len(commits) < layers {
		return nil, gitpack.SHA{}, fmt.Errorf("%d commits for %d layers", len(commits), layers)
	}
	tip, err := gitpack.ParseSHA(commits[len(commits)-1])
	if err != nil {
		return nil, gitpack.SHA{}, err
	}
	if err := os.MkdirAll(work, 0o755); err != nil {
		return nil, tip, err
	}
	var res [][]gitPackFile
	prev := ""
	for i := range layers {
		bound := commits[(i+1)*len(commits)/layers-1]
		in := bound + "\n"
		if prev != "" {
			in += "^" + prev + "\n"
		}
		prev = bound
		base := filepath.Join(work, fmt.Sprintf("l%03d", i))
		out, err := gitOut(repo, in, "pack-objects", "-q", "--revs", "--max-pack-size="+strconv.Itoa(maxPackMiB)+"m", base)
		if err != nil {
			return nil, tip, err
		}
		var files []gitPackFile
		for _, h := range strings.Fields(out) {
			files = append(files, gitPackFile{pack: base + "-" + h + ".pack", idx: base + "-" + h + ".idx"})
		}
		res = append(res, files)
	}
	return res, tip, nil
}

type fileReaderAt struct {
	*os.File
	size int64
}

func (f fileReaderAt) Size() int64 { return f.size }

func eachObject(repo string, files []gitPackFile, f func(gitpack.SHA, gitpack.Type, []byte) error) error {
	for _, pf := range files {
		idx, err := os.ReadFile(pf.idx)
		if err != nil {
			return err
		}
		fh, err := os.Open(pf.pack)
		if err != nil {
			return err
		}
		st, _ := fh.Stat()
		p, err := gitpack.NewPack(idx, fileReaderAt{fh, st.Size()})
		if err != nil {
			fh.Close()
			return err
		}
		names, err := packOrder(idx)
		if err != nil {
			fh.Close()
			return err
		}
		for _, s := range names {
			k, b, err := getAny(repo, p, s)
			if err == nil {
				err = f(s, k, b)
			}
			if err != nil {
				fh.Close()
				return err
			}
		}
		fh.Close()
	}
	return nil
}

func packOrder(idx []byte) ([]gitpack.SHA, error) {
	n, err := gitpack.IdxCount(idx)
	if err != nil {
		return nil, err
	}
	it := gitpack.NewIdxIter(context.Background(), n, func(_ context.Context, off, n int64) ([]byte, error) {
		if off < 0 || off+n > int64(len(idx)) {
			return nil, gitpack.ErrCorrupt
		}
		return idx[off : off+n], nil
	})
	type at struct {
		sha gitpack.SHA
		off int64
	}
	var all []at
	for {
		s, off, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		all = append(all, at{s, off})
	}
	slices.SortFunc(all, func(a, b at) int { return cmp.Compare(a.off, b.off) })
	out := make([]gitpack.SHA, len(all))
	for i, a := range all {
		out[i] = a.sha
	}
	return out, nil
}

func getAny(repo string, p *gitpack.Pack, s gitpack.SHA) (gitpack.Type, []byte, error) {
	k, b, err := p.Get(s)
	if err != gitpack.ErrTooLarge {
		return k, b, err
	}
	k, _, rc, err := p.Stream(s)
	if err != nil {
		objs, err := catBatch(repo, []string{hex.EncodeToString(s[:])})
		if err != nil {
			return 0, nil, err
		}
		return objs[0].Type, objs[0].Data, nil
	}
	defer rc.Close()
	b, err = io.ReadAll(rc)
	return k, b, err
}

func BuildDataset(ctx context.Context, name, repo, work string, layers int, b bucket.Store, keyOf func(i int) string) (*Dataset, error) {
	packs, tip, err := rangePacks(repo, filepath.Join(work, "git"), "HEAD", layers, 60)
	if err != nil {
		return nil, err
	}
	d := &Dataset{Name: name, Layers: layers, GitPack: packs, Tip: tip, Repo: repo}
	var earlier npack.Layers
	gen := func(s gitpack.SHA) uint32 {
		c, _, _ := earlier.Commit(ctx, s)
		return c.Gen
	}
	for i, files := range packs {
		d.First = append(d.First, len(d.Objects))
		pr, pw := io.Pipe()
		go func() {
			w := npack.NewWriter(pw, npack.WriterOptions{Generation: gen})
			err := eachObject(repo, files, func(s gitpack.SHA, k gitpack.Type, body []byte) error {
				if _, err := w.Add(k, body); err != nil {
					return err
				}
				d.Objects = append(d.Objects, Ref{OID: s, Kind: k, Size: int64(len(body))})
				return nil
			})
			if err == nil {
				var info npack.Info
				info, err = w.Close()
				d.Native = append(d.Native, NativeLayer{Info: info})
			}
			pw.CloseWithError(err)
		}()
		key := keyOf(i)
		if _, err := b.CreateFrom(ctx, key, pr); err != nil {
			return nil, err
		}
		n := &d.Native[len(d.Native)-1]
		n.Key = key
		p, err := npack.Open(ctx, KeySource{B: b, Key: key, Len: n.Info.Length}, n.Info.TrailerSHA256, npack.Options{})
		if err != nil {
			return nil, err
		}
		earlier = append(npack.Layers{p}, earlier...)
	}
	return d, nil
}

func (d *Dataset) Import(ctx context.Context, svc *store.Service, repo store.Repo) error {
	for _, files := range d.GitPack {
		for _, pf := range files {
			pack, err1 := os.ReadFile(pf.pack)
			idx, err2 := os.ReadFile(pf.idx)
			if err := errorsJoin(err1, err2); err != nil {
				return err
			}
			sum := sha256.Sum256(pack)
			err := svc.ImportPack(ctx, repo, hex.EncodeToString(sum[:]), idx, pack)
			if errors.Is(err, store.ErrTooLarge) {
				err = d.putSplit(ctx, svc, repo, pf)
			}
			if err != nil {
				return fmt.Errorf("import %s: %w", pf.pack, err)
			}
		}
	}
	return nil
}

type NativeCaches struct {
	Pages  *npack.PageCache
	Ranges *RangeCache
}

func NewNativeCaches() NativeCaches {
	return NativeCaches{Pages: npack.NewPageCache(npack.DefaultPageCache), Ranges: NewRangeCache(store.DefaultRangeCacheBytes)}
}

func (c NativeCaches) Bytes() int64 { return c.Pages.Bytes() + c.Ranges.Bytes() }

func (d *Dataset) OpenNative(ctx context.Context, b bucket.Store, c NativeCaches, keep int) (npack.Layers, error) {
	l := make(npack.Layers, min(keep, len(d.Native)))
	g, gctx := errgroup.WithContext(ctx)
	for i := range l {
		n := d.Native[len(d.Native)-1-i]
		g.Go(func() error {
			p, err := npack.Open(gctx, KeySource{B: b, Key: n.Key, Len: n.Info.Length, Cache: c.Ranges}, n.Info.TrailerSHA256, npack.Options{Pages: c.Pages})
			l[i] = p
			return err
		})
	}
	return l, g.Wait()
}

func (d *Dataset) Pick(r *rand.Rand, kind gitpack.Type) Ref {
	for {
		o := d.Objects[r.IntN(len(d.Objects))]
		if kind == 0 || o.Kind == kind {
			return o
		}
	}
}

func (d *Dataset) putSplit(ctx context.Context, svc *store.Service, repo store.Repo, pf gitPackFile) error {
	var small []gitpack.Object
	err := eachObject(d.Repo, []gitPackFile{pf}, func(s gitpack.SHA, k gitpack.Type, body []byte) error {
		if len(body) > gitpack.MaxObjectBytes {
			return svc.PutBlob(ctx, repo, s, int64(len(body)), bytes.NewReader(body))
		}
		small = append(small, gitpack.Object{Type: k, Data: body})
		return nil
	})
	if err != nil || len(small) == 0 {
		return err
	}
	for _, part := range putParts(small) {
		if _, err := svc.PutObjects(ctx, repo, part); err != nil {
			return err
		}
	}
	return nil
}
