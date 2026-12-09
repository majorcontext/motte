package midx

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Entry is one layer of a manifest. A key that ends in ".idx" names the v2 index of one pack, which is a layer of one
// pack. A key under "midx/" names a layer file of this package.
type Entry struct {
	Key     string `json:"k"`
	Objects int    `json:"n"`
	// Bytes is the total size of the packs of the layer.
	Bytes int64 `json:"b"`
	// NPacks is the number of packs of the layer.
	NPacks int `json:"np"`
	// Size and Dir are the length of a layer file and of its directory tail. They are zero for an index layer.
	Size int64 `json:"sz,omitempty"`
	Dir  int   `json:"d,omitempty"`
	// Packs lists the pack of an index layer.
	Packs []Pack `json:"p,omitempty"`
	// Class is ClassMeta or ClassBlob when every pack of the layer holds only that class of object, and empty when a
	// pack may hold both.
	Class string `json:"c,omitempty"`
	// Graph is the key of the commit graph file of the layer, Commits the number of commits that it holds and GraphSize
	// the length of the file. All three are empty for a layer that has no graph.
	Graph     string `json:"g,omitempty"`
	Commits   int    `json:"gn,omitempty"`
	GraphSize int64  `json:"gs,omitempty"`
	// Sizes is the key of the size file of the layer: the inflated size of each of its records. A layer that has none
	// has no key, and a release that does not know the field ignores it.
	Sizes      string `json:"z,omitempty"`
	FileSum    string `json:"fs,omitempty"`
	TrailerSum string `json:"ts,omitempty"`
}

// The classes of a layer. Metadata is commits, trees and tags.
const (
	ClassMeta = "m"
	ClassBlob = "b"
	// ClassLarge is the layer of a pack that holds one blob over the in-memory limit of a read. Maintenance never merges
	// or compacts it, because a compaction reads its packs whole.
	ClassLarge  = "l"
	ClassNative = "n"
)

func (e Entry) IsNative() bool { return e.Class == ClassNative }

// IsIndex reports whether the layer is the v2 index of one pack.
func (e Entry) IsIndex() bool { return strings.HasSuffix(e.Key, ".idx") }

// Manifest is the consistent set of layers of one repository, oldest layer first.
type Manifest struct {
	Version int     `json:"v"`
	Layers  []Entry `json:"l"`
}

// Encode returns the stored form of m.
func (m Manifest) Encode() ([]byte, error) {
	m.Version = 1
	return json.Marshal(m)
}

// DecodeManifest reads the stored form.
func DecodeManifest(b []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return Manifest{}, fmt.Errorf("midx: decode manifest: %w", err)
	}
	if m.Version != 1 {
		return Manifest{}, fmt.Errorf("midx: manifest version %d", m.Version)
	}
	return m, nil
}

// Plan is a run of the newest layers to rewrite as one.
type Plan struct{ Lo, Hi int }

// Factor is the geometric ratio. A run takes the next older layer while that layer is at most Factor times the size of
// the run, so a layer that stays is more than Factor times as large as the layer after it, and a repository of N
// objects has about log N layers.
const Factor = 2

// plan scans the end of a window from the newest layer to the oldest. A window of layers grows toward the old end
// while the next older layer is at most Factor times the window, the window stays under limit, and it has at most
// fanIn layers. The first window that is worth its cost is the plan. A run in the middle can need a merge when a
// newer layer is large, so the window does not always end at the newest layer.
func plan(layers []Entry, size func(Entry) int64, limit int64, fanIn int, fits, worth func(lo, hi int) bool) (Plan, bool) {
	for hi := len(layers); hi >= 1; hi-- {
		lo := hi - 1
		sum := size(layers[lo])
		if sum > limit {
			continue
		}
		for lo > 0 && hi-lo < fanIn {
			prev := size(layers[lo-1])
			if prev > Factor*sum || sum+prev > limit || !fits(lo-1, hi) {
				break
			}
			lo--
			sum += prev
		}
		if worth(lo, hi) {
			return Plan{lo, hi}, true
		}
	}
	return Plan{}, false
}

// SmallPackBytes is the average pack size under which the packs of a layer count as small, so the tail compaction takes
// them and a merge counts them.
const SmallPackBytes = 1 << 20

// SmallRunTooBig reports whether packs, of bytes in all, are small packs, with an average under SmallPackBytes, that
// more than maxPacks packs or more than maxBytes bytes make too many for one compaction run: a layer that holds them
// could not be compacted by the tail compaction. A maxPacks of 0 turns the rule off.
func SmallRunTooBig(packs int, bytes int64, maxPacks int, maxBytes int64) bool {
	return maxPacks > 0 && bytes/int64(max(packs, 1)) < SmallPackBytes && (packs > maxPacks || bytes > maxBytes)
}

// PlanMerge picks the newest window of layers to merge into one layer file, by object count. The merged layer holds at
// most maxObjects records and the window at most fanIn layers. A window whose packs hold more than compactBytes, with
// an average pack under half of it, is not merged: a layer that big is never compacted, so its small packs would stay.
// A window of small packs that SmallRunTooBig refuses is not merged either, because the tail compaction takes at most
// that many packs and bytes, so a layer above it could not be compacted.
func PlanMerge(layers []Entry, maxObjects, fanIn int, compactBytes int64, maxSmallPacks int, maxSmallBytes int64) (Plan, bool) {
	fits := func(lo, hi int) bool {
		var bytes int64
		packs := 0
		for _, e := range layers[lo:hi] {
			bytes += e.Bytes
			packs += e.NPacks
		}
		if SmallRunTooBig(packs, bytes, maxSmallPacks, maxSmallBytes) {
			return false
		}
		return bytes <= compactBytes || bytes/int64(max(packs, 1)) >= compactBytes/2
	}
	return plan(layers, func(e Entry) int64 { return int64(e.Objects) }, int64(maxObjects), fanIn, fits, func(lo, hi int) bool { return hi-lo >= 2 })
}

// PlanCompact picks the newest window of layers whose packs to rewrite as one pack, by pack bytes. The new pack has at
// most maxBytes and at most maxObjects objects, and the window holds at least two packs and, when maxPacks is not 0, at
// most maxPacks. A single layer that holds several packs, which merges of the index alone made, is a window. A window
// that would pass maxPacks stops growing, and a single layer above it is no window unless loneAboveCap is true, so the
// packs that come before it can still be compacted.
func PlanCompact(layers []Entry, maxBytes int64, maxObjects, fanIn, maxPacks int, loneAboveCap bool) (Plan, bool) {
	packsOf := func(lo, hi int) (n int) {
		for _, e := range layers[lo:hi] {
			n += e.NPacks
		}
		return n
	}
	fits := func(lo, hi int) bool { return maxPacks == 0 || packsOf(lo, hi) <= maxPacks }
	worthPacks := func(lo, hi int) bool { return fits(lo, hi) || loneAboveCap && hi-lo == 1 }
	return plan(layers, func(e Entry) int64 { return e.Bytes }, maxBytes, fanIn, fits, func(lo, hi int) bool {
		objects := 0
		for _, e := range layers[lo:hi] {
			objects += e.Objects
		}
		packs := packsOf(lo, hi)
		return packs >= 2 && worthPacks(lo, hi) && objects <= maxObjects
	})
}

// PlanNative picks the newest window of native layers to rewrite as one native file, by stored bytes. layers is the
// native sequence of a manifest, oldest first, and no window holds or crosses a layer for which barrier is true:
// a concatenated object finds its later chunks only in its own file and older native files, so a window that skipped
// a native layer could move a chunk above a recipe that needs it. The window holds at least two files, at most fanIn,
// at most maxBytes and at most maxObjects objects.
func PlanNative(layers []Entry, barrier func(Entry) bool, maxBytes int64, maxObjects, fanIn int) (Plan, bool) {
	hi := len(layers)
	for hi > 0 {
		lo := hi
		for lo > 0 && !barrier(layers[lo-1]) {
			lo--
		}
		seg := layers[lo:hi]
		objects := func(a, b int) (n int) {
			for _, e := range seg[a:b] {
				n += e.Objects
			}
			return n
		}
		fits := func(a, b int) bool { return objects(a, b) <= maxObjects }
		if p, ok := plan(seg, func(e Entry) int64 { return e.Bytes }, maxBytes, fanIn, fits, func(a, b int) bool { return b-a >= 2 && fits(a, b) }); ok {
			return Plan{lo + p.Lo, lo + p.Hi}, true
		}
		hi = lo - 1
	}
	return Plan{}, false
}
