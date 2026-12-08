package searchmeta

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/mtsx"
	"github.com/majorcontext/motte/internal/search/trigram"
	"github.com/majorcontext/motte/meta"
)

type Publisher struct {
	Meta  meta.Store
	Repo  string
	Clock clock.Clock
	Wall  func() time.Time
}

func (p *Publisher) wall() time.Time {
	if p.Wall != nil {
		return p.Wall()
	}
	return time.Now()
}

var _ trigram.Publisher = (*Publisher)(nil)

type wireLayer struct {
	Key      string `json:"key"`
	Root     string `json:"root"`
	Size     int64  `json:"size"`
	Checksum uint32 `json:"checksum"`
	Names    int    `json:"names"`
}

type wireState struct {
	RefGen int64       `json:"ref_gen"`
	Tree   string      `json:"tree"`
	Layers []wireLayer `json:"layers"`
}

func (p *Publisher) Load(ctx context.Context, ref string) (trigram.State, error) {
	m, err := p.Meta.SearchManifest(ctx, p.Repo, ref)
	if errors.Is(err, meta.ErrNotFound) {
		return trigram.State{}, nil
	}
	if err != nil {
		return trigram.State{}, err
	}
	var w wireState
	if err := json.Unmarshal(m.Body, &w); err != nil {
		return trigram.State{}, &trigram.CorruptState{Generation: m.Generation, Err: fmt.Errorf("%w: the search state of %s: %v", mtsx.ErrCorrupt, ref, err)}
	}
	s := trigram.State{Generation: m.Generation, RefGen: w.RefGen, Tree: w.Tree}
	for _, l := range w.Layers {
		var id mtsx.Identity
		if len(l.Root) != hex.EncodedLen(len(id.Root)) || l.Key == "" || l.Size < 0 || l.Names < 0 {
			return trigram.State{}, &trigram.CorruptState{Generation: m.Generation, Err: fmt.Errorf("%w: a layer of the search state of %s", mtsx.ErrCorrupt, ref)}
		}
		if _, err := hex.Decode(id.Root[:], []byte(l.Root)); err != nil {
			return trigram.State{}, &trigram.CorruptState{Generation: m.Generation, Err: fmt.Errorf("%w: a layer root of the search state of %s", mtsx.ErrCorrupt, ref)}
		}
		id.Size, id.Checksum = l.Size, l.Checksum
		s.Layers = append(s.Layers, trigram.Layer{Key: l.Key, ID: id, Names: l.Names})
	}
	return s, nil
}

func (p *Publisher) Retire(ctx context.Context, keys []string) error {
	return p.Meta.RetireFiles(ctx, p.Repo, keys, clock.Or(p.Clock).Now())
}

func (p *Publisher) Swap(ctx context.Context, ref string, generation int64, next trigram.State, retired []string, notAfter time.Time) error {
	w := wireState{RefGen: next.RefGen, Tree: next.Tree, Layers: []wireLayer{}}
	named := make([]string, 0, len(next.Layers))
	for _, l := range next.Layers {
		w.Layers = append(w.Layers, wireLayer{Key: l.Key, Root: hex.EncodeToString(l.ID.Root[:]), Size: l.ID.Size, Checksum: l.ID.Checksum, Names: l.Names})
		named = append(named, l.Key)
	}
	body, err := json.Marshal(w)
	if err != nil {
		return err
	}
	wall := p.wall()
	now := clock.Or(p.Clock).Now()
	deadline := wall.Add(24 * 365 * time.Hour)
	if !notAfter.IsZero() {
		deadline = wall.Add(notAfter.Sub(now))
	}
	freed := slices.DeleteFunc(slices.Clone(retired), func(k string) bool { return slices.Contains(named, k) })
	_, err = p.Meta.SwapSearchManifest(ctx, p.Repo, ref, generation, body, named, freed, now, deadline)
	switch {
	case errors.Is(err, meta.ErrManifestStale):
		return trigram.ErrConflict
	case errors.Is(err, meta.ErrSearchLate):
		return trigram.ErrDeadline
	}
	return err
}
