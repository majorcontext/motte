package layers

import (
	"errors"
	"fmt"
	"io/fs"
	"sort"

	"go.majorcontext.com/motte/internal/layerkey"
	"go.majorcontext.com/motte/internal/strictjson"
	"go.majorcontext.com/motte/volume"
)

const FilePath = ".motte/layers.json"

const (
	maxFileBytes    = 64 << 10
	maxFileLayers   = 4
	maxLayerListLen = 64
)

type file struct {
	Version int         `json:"version"`
	Layers  []fileLayer `json:"layers"`
}

type fileLayer struct {
	Roots []string `json:"roots"`
	Files []string `json:"files"`
	Tools []string `json:"tools"`
}

// ErrFile is a layer file that no layer can come from.
var ErrFile = errors.New("layers: bad layer file")

func Resolve(read func(name string) ([]byte, error), env volume.LayerEnv) ([]Declaration, error) {
	raw, err := read(FilePath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(raw) > maxFileBytes {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrFile, len(raw), maxFileBytes)
	}
	var f file
	if err := strictjson.Decode(raw, &f); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrFile, err)
	}
	if f.Version != 1 || len(f.Layers) > maxFileLayers {
		return nil, fmt.Errorf("%w: version %d with %d layers, want version 1 with at most %d", ErrFile, f.Version, len(f.Layers), maxFileLayers)
	}
	var out []Declaration
	var skipped []error
	for i, l := range f.Layers {
		if len(l.Roots) > maxLayerListLen || len(l.Files) > maxLayerListLen || len(l.Tools) > maxLayerListLen {
			return nil, fmt.Errorf("%w: layer %d has more than %d roots, files or tools", ErrFile, i, maxLayerListLen)
		}
		for _, root := range l.Roots {
			if layerkey.ControlRoot(root) {
				return nil, fmt.Errorf("%w: layer %d has a control name in a root", ErrFile, i)
			}
		}
		d := Declaration{Platform: env.Platform, Mount: env.Mount, Roots: l.Roots, Files: l.Files, Index: i}
		names := append([]string(nil), l.Tools...)
		sort.Strings(names)
		missing := false
		for _, name := range names {
			version, ok := env.Tools[name]
			if !ok {
				skipped = append(skipped, fmt.Errorf("layer %d names the tool %q, which the environment has no version for", i, name))
				missing = true
				break
			}
			d.Tools = append(d.Tools, Tool{Name: name, Version: version})
		}
		if !missing {
			out = append(out, d)
		}
	}
	return out, errors.Join(skipped...)
}
