package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestAReadOfADeepDeltaChainReadsItsBasesTogether(t *testing.T) {
	t.Parallel()
	for _, padding := range []int{1 << 20, 0} {
		t.Run(fmt.Sprint("padding=", padding), func(t *testing.T) {
			t.Parallel()
			readDeltaChain(t, padding)
		})
	}
}

// chainPack is a pack of one blob and a chain of deltas on it, links blobs in all, behind padding bytes of another blob.
func chainPack(links, padding int) (pack, idx []byte, last gitpack.SHA) {
	rng := rand.New(rand.NewPCG(13, 14))
	count := byte(links)
	if padding > 0 {
		count++
	}
	body := []byte{'P', 'A', 'C', 'K', 0, 0, 0, 2, 0, 0, 0, count}
	var es []gitpack.IdxEntry
	if padding > 0 {
		pad := make([]byte, padding)
		fillRandom(rng, pad)
		es = append(es, gitpack.IdxEntry{Name: gitpack.Hash(gitpack.Blob, pad), Off: uint32(len(body))})
		body = append(body, entryBytes(3, nil, pad)...)
	}
	prev := 0
	var prevData []byte
	for i := range links {
		data := make([]byte, 300)
		fillRandom(rng, data)
		at := len(body)
		if i == 0 {
			body = append(body, entryBytes(3, nil, data)...)
		} else {
			body = append(body, entryBytes(6, gitpack.EncodeOfs(int64(at-prev)), insertDelta(len(prevData), data))...)
		}
		last = gitpack.Hash(gitpack.Blob, data)
		es = append(es, gitpack.IdxEntry{Name: last, Off: uint32(at)})
		prev, prevData = at, data
	}
	sum := sha1.Sum(body)
	slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	return append(body, sum[:]...), gitpack.BuildIdx(es, sum), last
}

func TestAnImportRefusesADeltaChainOverTheDepthOfGit(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for links, want := range map[int]error{gitpack.MaxImportDepth + 1: nil, gitpack.MaxImportDepth + 2: store.ErrDeltaDepth} {
		pack, idx, _ := chainPack(links, 0)
		id := sha256.Sum256(pack)
		if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), idx, pack); !errors.Is(err, want) {
			t.Errorf("an import of a blob and a chain of %d deltas on it: %v, want %v", links-1, err, want)
		}
	}
}

func readDeltaChain(t *testing.T, padding int) {
	w := newWorld(t)
	const links = 24
	pack, idx, last := chainPack(links, padding)
	id := sha256.Sum256(pack)
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	spy := &headerSpy{Store: w.mem, key: hex.EncodeToString(id[:]), size: int64(len(pack))}
	svc := store.New(spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	rd, err := svc.Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rd.Get(t.Context(), last); err != nil {
		t.Fatal(err)
	}
	if n := spy.header.Load(); n != 0 {
		t.Errorf("%d reads of the pack left the bounds [12, size) of the pack", n)
	}
	if got := svc.CacheStats().RangeReads; got > 3 {
		t.Errorf("a delta chain of %d links took %d range reads, want at most 3", links, got)
	}
}

type headerSpy struct {
	bucket.Store
	key    string
	size   int64
	header atomic.Int64
}

func (b *headerSpy) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.Contains(key, b.key) && (off < 12 || off+n > b.size) {
		b.header.Add(1)
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestAReadWindowServesObjectsThatLieNearEachOtherWithOneRead(t *testing.T) {
	t.Parallel()
	reads := func(window int64) (int64, []gitpack.SHA) {
		w := newWorld(t)
		rng := rand.New(rand.NewPCG(5, 6))
		const objects = 40
		body := []byte{'P', 'A', 'C', 'K', 0, 0, 0, 2, 0, 0, 0, objects}
		var es []gitpack.IdxEntry
		var names []gitpack.SHA
		for range objects {
			data := make([]byte, 6<<10)
			fillRandom(rng, data)
			name := gitpack.Hash(gitpack.Blob, data)
			es = append(es, gitpack.IdxEntry{Name: name, Off: uint32(len(body))})
			names = append(names, name)
			body = append(body, entryBytes(3, nil, data)...)
		}
		sum := sha1.Sum(body)
		pack := append(body, sum[:]...)
		slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
		id := sha256.Sum256(pack)
		if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), gitpack.BuildIdx(es, sum), pack); err != nil {
			t.Fatal(err)
		}
		svc := store.New(w.mem, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
		rd, err := svc.Reader(t.Context(), repo)
		if err != nil {
			t.Fatal(err)
		}
		if window > 0 {
			rd = rd.WithReadWindow(window)
		}
		for _, name := range names {
			if _, _, err := rd.Get(t.Context(), name); err != nil {
				t.Fatal(err)
			}
		}
		return svc.CacheStats().RangeReads, names
	}
	alone, _ := reads(0)
	together, _ := reads(512 << 10)
	if together*10 > alone {
		t.Errorf("40 objects of 6 KiB took %d range reads alone and %d with a window of 512 KiB, want at most a tenth", alone, together)
	}
}
