package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/majorcontext/motte/internal/gitpack"
)

type Storage struct {
	Dataset      string           `json:"dataset"`
	Layers       int              `json:"layers"`
	Current      map[string]int64 `json:"current_bytes_by_kind"`
	CurrentTotal int64            `json:"current_total"`
	Native       int64            `json:"native_total"`
	GitDelta     int64            `json:"git_delta_pack"`
}

func tally(ctx context.Context, p *Prepared, repo string) (Storage, error) {
	s := Storage{Dataset: p.Dataset.Name, Layers: p.Dataset.Layers, Current: map[string]int64{}, GitDelta: gitPackBytes(repo)}
	after := ""
	for {
		keys, err := p.Bucket.List(ctx, "", after, 1000)
		if err != nil {
			return s, err
		}
		if len(keys) == 0 {
			return s, nil
		}
		for _, k := range keys {
			name := keyFile(k)
			info, err := os.Stat(filepath.Join(p.Dir, "bucket", "bench", name[:2], name))
			if err != nil {
				return s, err
			}
			size := info.Size() - 4096
			if strings.HasPrefix(k, "native/"+p.Dataset.Name+"/") {
				s.Native += size
				continue
			}
			s.Current[path.Ext(k)] += size
			s.CurrentTotal += size
		}
		after = keys[len(keys)-1]
	}
}

func truthParents(repo string) (map[gitpack.SHA][]gitpack.SHA, error) {
	out, err := gitOut(repo, "", "rev-list", "--parents", "HEAD")
	if err != nil {
		return nil, err
	}
	shallow := map[string]bool{}
	if b, err := os.ReadFile(filepath.Join(repo, "shallow")); err == nil {
		for _, l := range strings.Fields(string(b)) {
			shallow[l] = true
		}
	}
	par := map[gitpack.SHA][]gitpack.SHA{}
	for line := range strings.SplitSeq(out, "\n") {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		c, err := gitpack.ParseSHA(f[0])
		if err != nil {
			return nil, err
		}
		var ps []gitpack.SHA
		for _, h := range f[1:] {
			p, err := gitpack.ParseSHA(h)
			if err != nil {
				return nil, err
			}
			ps = append(ps, p)
		}
		if shallow[f[0]] {
			ps = append(ps, gitpack.SHA{0xde, 0xad})
		}
		par[c] = ps
	}
	return par, nil
}

func keyFile(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}
