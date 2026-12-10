package store

import (
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"go.majorcontext.com/motte/internal/npack"
)

var NativeFallbackReasons = [...]string{"objects", "budget", "load", "cap", "coverage"}

const (
	fallbackObjects = iota
	fallbackBudget
	fallbackLoad
	fallbackCap
	fallbackCoverage
)

type NativeStats struct {
	Writes, WriteObjects, WriteBytes int64
	Fallbacks                        [len(NativeFallbackReasons)]int64
	AheadReads, BodyReads            int64
	AheadSkipped, AheadOff           int64
	GraphCapGaps                     int64
	Conversions, ConvertDiscards     int64
	ConvertBarriers                  int64
	ConvertMeta, ConvertBlob         int64
	ConvertLarge                     int64
	CopyRuns, CopyRunBytes           int64
	CopyObjects, CopyBytes           int64
	Corruptions                      int64
}

type nativeCounters struct {
	writes, writeObjects, writeBytes atomic.Int64
	fallbacks                        [len(NativeFallbackReasons)]atomic.Int64
	aheadReads, bodyReads            atomic.Int64
	aheadSkipped, aheadOff           atomic.Int64
	graphCapGaps                     atomic.Int64
	conversions, convertDiscards     atomic.Int64
	convertBarriers                  atomic.Int64
	convertMeta, convertBlob         atomic.Int64
	convertLarge                     atomic.Int64
	copyRuns, copyRunBytes           atomic.Int64
	copyObjects, copyBytes           atomic.Int64
	corruptions                      atomic.Int64
	repos                            sync.Map
}

type repoNative struct {
	writes      atomic.Int64
	fallbacks   [len(NativeFallbackReasons)]atomic.Int64
	corruptions atomic.Int64
}

// NativeRepoStats counts for this process only, so a sum over replicas gives the total.
type NativeRepoStats struct {
	Repo        string
	Writes      int64
	Fallbacks   [len(NativeFallbackReasons)]int64
	Corruptions int64
	TailBytes   int64
}

func (s *Service) nrepo(prefix string) *repoNative {
	if r, ok := s.nst.repos.Load(prefix); ok {
		return r.(*repoNative)
	}
	r, _ := s.nst.repos.LoadOrStore(prefix, &repoNative{})
	return r.(*repoNative)
}

func (s *Service) corrupt(prefix string) {
	s.nst.corruptions.Add(1)
	s.nrepo(prefix).corruptions.Add(1)
}

func repoName(prefix string) string {
	rest, ok := strings.CutPrefix(prefix, "repos/")
	forge, enc, cut := strings.Cut(rest, "/")
	path, err := base64.RawURLEncoding.DecodeString(enc)
	if !ok || !cut || err != nil {
		return prefix
	}
	return Repo{Prefix: forge, Path: string(path)}.String()
}

func (s *Service) NativeRepos() []NativeRepoStats {
	at := map[string]*NativeRepoStats{}
	get := func(prefix string) *NativeRepoStats {
		if r := at[prefix]; r != nil {
			return r
		}
		r := &NativeRepoStats{Repo: repoName(prefix)}
		at[prefix] = r
		return r
	}
	s.nst.repos.Range(func(k, v any) bool {
		c, r := v.(*repoNative), get(k.(string))
		r.Writes, r.Corruptions = c.writes.Load(), c.corruptions.Load()
		for i := range c.fallbacks {
			r.Fallbacks[i] = c.fallbacks[i].Load()
		}
		return true
	})
	s.stats.mu.Lock()
	for name, t := range s.stats.native {
		if r, err := ParseRepo(name); err == nil {
			if p, err := repoPrefix(r); err == nil && at[p] != nil {
				at[p].TailBytes = t.bytes
			}
		}
	}
	s.stats.mu.Unlock()
	out := make([]NativeRepoStats, 0, len(at))
	for _, r := range at {
		out = append(out, *r)
	}
	slices.SortFunc(out, func(a, b NativeRepoStats) int { return strings.Compare(a.Repo, b.Repo) })
	return out
}

func (s *Service) NativeStats() NativeStats {
	c := &s.nst
	out := NativeStats{
		Writes: c.writes.Load(), WriteObjects: c.writeObjects.Load(), WriteBytes: c.writeBytes.Load(),
		AheadReads: c.aheadReads.Load(), BodyReads: c.bodyReads.Load(), AheadSkipped: c.aheadSkipped.Load(), AheadOff: c.aheadOff.Load(),
		GraphCapGaps: c.graphCapGaps.Load(),
		Conversions:  c.conversions.Load(), ConvertDiscards: c.convertDiscards.Load(), ConvertBarriers: c.convertBarriers.Load(),
		ConvertMeta: c.convertMeta.Load(), ConvertBlob: c.convertBlob.Load(), ConvertLarge: c.convertLarge.Load(),
		CopyRuns: c.copyRuns.Load(), CopyRunBytes: c.copyRunBytes.Load(),
		CopyObjects: c.copyObjects.Load(), CopyBytes: c.copyBytes.Load(),
		Corruptions: c.corruptions.Load(),
	}
	for i := range c.fallbacks {
		out.Fallbacks[i] = c.fallbacks[i].Load()
	}
	return out
}

func (s *Service) nativeErr(prefix string, err error) error {
	if errors.Is(err, npack.ErrCorrupt) || errors.Is(err, npack.ErrNotFound) {
		s.corrupt(prefix)
	}
	return nativeErr(err)
}
