package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/fs"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/internal/npack"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/meta/sqlite"
)

type LandReport struct {
	Lands             int              `json:"lands"`
	Objects           int              `json:"objects"`
	LogicalBytes      int64            `json:"logical_bytes"`
	CurrentCPUms      Dist             `json:"current_cpu_ms_per_land"`
	NativeCPUms       Dist             `json:"native_cpu_ms_per_land"`
	CurrentUploads    float64          `json:"current_uploads_per_land"`
	NativeUploads     float64          `json:"native_uploads_per_land"`
	CurrentBytes      map[string]int64 `json:"current_bytes_by_kind"`
	CurrentTotal      int64            `json:"current_total"`
	MaintainedBytes   map[string]int64 `json:"current_after_maintain_by_kind"`
	MaintainedTotal   int64            `json:"current_after_maintain_total"`
	MaintainedLayers  int              `json:"current_after_maintain_layers"`
	NativePerLand     int64            `json:"native_one_pack_per_land"`
	NativeCompacted   int64            `json:"native_one_pack"`
	GitDeltaCompacted int64            `json:"git_delta_pack_of_the_lands"`
}

type countingBucket struct {
	bucket.Store
	creates atomic.Int64
}

func (c *countingBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	c.creates.Add(1)
	return c.Store.Create(ctx, key, data)
}

func (c *countingBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	c.creates.Add(1)
	return c.Store.CreateFrom(ctx, key, r)
}

func landObjects(repo string, lands int) ([][]gitpack.Object, error) {
	out, err := gitOut(repo, "", "rev-list", "--first-parent", "-n", strconv.Itoa(lands+1), "HEAD")
	if err != nil {
		return nil, err
	}
	cs := strings.Fields(out)
	res := make([][]gitpack.Object, 0, lands)
	for i := len(cs) - 2; i >= 0; i-- {
		list, err := gitOut(repo, cs[i]+"\n^"+cs[i+1]+"\n", "rev-list", "--objects", "--stdin")
		if err != nil {
			return nil, err
		}
		var names []string
		for line := range strings.SplitSeq(list, "\n") {
			if f := strings.Fields(line); len(f) > 0 {
				names = append(names, f[0])
			}
		}
		objs, err := catBatch(repo, names)
		if err != nil {
			return nil, err
		}
		res = append(res, objs)
	}
	return res, nil
}

func catBatch(repo string, names []string) ([]gitpack.Object, error) {
	cmd := exec.Command("git", "-C", repo, "cat-file", "--batch")
	cmd.Stdin = strings.NewReader(strings.Join(names, "\n") + "\n")
	raw, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	r := bufio.NewReader(bytes.NewReader(raw))
	var objs []gitpack.Object
	for range names {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		f := strings.Fields(line)
		size, _ := strconv.Atoi(f[2])
		body := make([]byte, size+1)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		objs = append(objs, gitpack.Object{Type: gitpack.ParseType(f[1]), Data: body[:size]})
	}
	return objs, nil
}

func Lands(ctx context.Context, repo, dir string, lands int, seed uint64) (LandReport, error) {
	rep := LandReport{Lands: lands}
	all, err := landObjects(repo, lands)
	if err != nil {
		return rep, err
	}
	root, err := fs.New(filepath.Join(dir, "bucket"))
	if err != nil {
		return rep, err
	}
	cb := &countingBucket{Store: root.Bucket("lands")}
	m, err := sqlite.Open(ctx, filepath.Join(dir, "meta.db"))
	if err != nil {
		return rep, err
	}
	defer m.Close()
	svc := store.New(cb, m, store.WithGrace(time.Nanosecond))
	defer svc.StopKept()
	var curCPU, natCPU []float64
	var natUploads int64
	compacted := npack.NewWriter(io.Discard, npack.WriterOptions{})
	for _, objs := range all {
		rep.Objects += len(objs)
		for _, o := range objs {
			rep.LogicalBytes += int64(len(o.Data))
		}
		t0 := cpuNow()
		for _, part := range putParts(objs) {
			if _, err := svc.PutObjects(ctx, benchRepo, part); err != nil {
				return rep, err
			}
		}
		curCPU = append(curCPU, float64(cpuNow()-t0)/1e6)
		t0 = cpuNow()
		var buf bytes.Buffer
		w := npack.NewWriter(&buf, npack.WriterOptions{})
		for _, o := range objs {
			if _, err := w.Add(o.Type, o.Data); err != nil {
				return rep, err
			}
		}
		info, err := w.Close()
		if err != nil {
			return rep, err
		}
		natCPU = append(natCPU, float64(cpuNow()-t0)/1e6)
		natUploads++
		rep.NativePerLand += info.Length
		for _, o := range objs {
			if _, err := compacted.Add(o.Type, o.Data); err != nil {
				return rep, err
			}
		}
	}
	info, err := compacted.Close()
	if err != nil {
		return rep, err
	}
	rep.NativeCompacted = info.Length
	rep.CurrentCPUms, rep.NativeCPUms = dist(curCPU, seed), dist(natCPU, seed)
	rep.CurrentUploads = float64(cb.creates.Load()) / float64(lands)
	rep.NativeUploads = float64(natUploads) / float64(lands)
	if rep.CurrentBytes, rep.CurrentTotal, err = bucketBytes(ctx, cb, filepath.Join(dir, "bucket", "lands")); err != nil {
		return rep, err
	}
	for range 50 {
		before, _ := m.Manifest(ctx, benchRepo.String())
		if err := svc.Maintain(ctx, benchRepo); err != nil {
			return rep, err
		}
		if after, _ := m.Manifest(ctx, benchRepo.String()); after.Generation == before.Generation {
			break
		}
	}
	if err := svc.Maintain(ctx, benchRepo); err != nil {
		return rep, err
	}
	if rep.MaintainedBytes, rep.MaintainedTotal, err = bucketBytes(ctx, cb, filepath.Join(dir, "bucket", "lands")); err != nil {
		return rep, err
	}
	man, err := m.Manifest(ctx, benchRepo.String())
	if err != nil {
		return rep, err
	}
	mf, err := midx.DecodeManifest(man.Body)
	if err != nil {
		return rep, err
	}
	rep.MaintainedLayers = len(mf.Layers)
	rep.GitDeltaCompacted, err = gitDeltaOf(repo, lands)
	return rep, err
}

func bucketBytes(ctx context.Context, b bucket.Store, root string) (map[string]int64, int64, error) {
	by := map[string]int64{}
	var total int64
	after := ""
	for {
		keys, err := b.List(ctx, "", after, 1000)
		if err != nil || len(keys) == 0 {
			return by, total, err
		}
		for _, k := range keys {
			n, err := fileSize(root, k)
			if err != nil {
				return nil, 0, err
			}
			by[filepathExt(k)] += n
			total += n
		}
		after = keys[len(keys)-1]
	}
}

func filepathExt(k string) string {
	if i := strings.LastIndexByte(k, '.'); i >= 0 && !strings.Contains(k[i:], "/") {
		return k[i:]
	}
	return "other"
}

func gitDeltaOf(repo string, lands int) (int64, error) {
	out, err := gitOut(repo, "", "rev-list", "--first-parent", "-n", strconv.Itoa(lands+1), "HEAD")
	if err != nil {
		return 0, err
	}
	cs := strings.Fields(out)
	cmd := exec.Command("git", "-C", repo, "pack-objects", "--revs", "--stdout", "-q")
	cmd.Stdin = strings.NewReader(cs[0] + "\n^" + cs[len(cs)-1] + "\n")
	b, err := cmd.Output()
	return int64(len(b)), err
}

func fileSize(root, key string) (int64, error) {
	name := keyFile(key)
	st, err := os.Stat(filepath.Join(root, name[:2], name))
	if err != nil {
		return 0, fmt.Errorf("size of %s: %w", key, err)
	}
	return st.Size() - 4096, nil
}

func putParts(objs []gitpack.Object) [][]gitpack.Object {
	var parts [][]gitpack.Object
	start, bytes := 0, 0
	for i, o := range objs {
		if i > start && (bytes+len(o.Data) > 60<<20 || i-start >= 90000) {
			parts = append(parts, objs[start:i])
			start, bytes = i, 0
		}
		bytes += len(o.Data)
	}
	return append(parts, objs[start:])
}
