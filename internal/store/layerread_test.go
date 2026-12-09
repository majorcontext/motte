package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
)

type kindPack struct {
	pack                    []byte
	base, delta, lost, flip gitpack.SHA
	big                     gitpack.SHA
	deltaData               []byte
	lostAt, flipAt, bigAt   int
}

func hashWith(prefix string, ok func(gitpack.SHA) bool) []byte {
	for i := 0; ; i++ {
		d := fmt.Appendf(nil, "%s %d %s", prefix, i, strings.Repeat("x", 64))
		if ok(gitpack.Hash(gitpack.Blob, d)) {
			return d
		}
	}
}

func (w *world) importKinds() kindPack {
	w.t.Helper()
	base := hashWith("base", func(s gitpack.SHA) bool { return s[0] < 0x20 })
	data := hashWith("delta", func(s gitpack.SHA) bool { return s[0] > 0xe0 })
	lost := []byte("a delta whose base name the test breaks")
	flip, big := []byte(strings.Repeat("whole blob that the test corrupts ", 8)), bytes.Repeat([]byte("a blob whose header the test grows "), 9000)
	kp := kindPack{base: gitpack.Hash(gitpack.Blob, base), delta: gitpack.Hash(gitpack.Blob, data), lost: gitpack.Hash(gitpack.Blob, lost),
		flip: gitpack.Hash(gitpack.Blob, flip), big: gitpack.Hash(gitpack.Blob, big), deltaData: data}
	body := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x05")
	var es []gitpack.IdxEntry
	add := func(name gitpack.SHA, e []byte) int {
		es = append(es, gitpack.IdxEntry{Name: name, Off: uint32(len(body))})
		body = append(body, e...)
		return len(body) - len(e)
	}
	add(kp.base, entryBytes(3, nil, base))
	add(kp.delta, entryBytes(7, kp.base[:], insertDelta(len(base), data)))
	kp.lostAt = add(kp.lost, entryBytes(7, kp.base[:], insertDelta(len(base), lost))) + 1
	kp.flipAt = add(kp.flip, entryBytes(3, nil, flip)) + 8
	kp.bigAt = add(kp.big, entryBytes(3, nil, big))
	sum := sha1.Sum(body)
	kp.pack = append(body, sum[:]...)
	slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	id := sha256.Sum256(kp.pack)
	if err := w.svc.ImportPack(w.t.Context(), repo, hex.EncodeToString(id[:]), gitpack.BuildIdx(es, sum), kp.pack); err != nil {
		w.t.Fatal(err)
	}
	return kp
}

func (w *world) damage(kp kindPack) {
	w.t.Helper()
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	for k, v := range w.mem.m {
		if bytes.Equal(v, kp.pack) {
			v[kp.lostAt] ^= 0xff
			v[kp.flipAt] ^= 0xff
			n := 20 << 20
			copy(v[kp.bigAt:], []byte{0x80 | 3<<4 | byte(n&15), 0x80 | byte(n>>4&0x7f), 0x80 | byte(n>>11&0x7f), byte(n >> 18 & 0x7f)})
			w.mem.m[k] = v
			return
		}
	}
	w.t.Fatal("no stored pack")
}

func (w *world) manifest() midx.Manifest {
	w.t.Helper()
	w.svc.WaitKept()
	row, err := w.meta.Manifest(w.t.Context(), repo.String())
	if err != nil {
		w.t.Fatal(err)
	}
	m, err := midx.DecodeManifest(row.Body)
	if err != nil {
		w.t.Fatal(err)
	}
	return m
}

func kindWorld(t *testing.T, file bool) (*world, kindPack, midx.Entry) {
	w := newWorld(t)
	if !file {
		w.push(600)
	}
	kp := w.importKinds()
	for i := 0; file && i < 12; i++ {
		w.push(50)
	}
	id := sha256.Sum256(kp.pack)
	for _, e := range w.manifest().Layers {
		if slices.ContainsFunc(e.Packs, func(p midx.Pack) bool { return p.ID == hex.EncodeToString(id[:]) }) {
			if e.IsIndex() == file {
				t.Fatalf("the pack is in layer %s, want a layer file: %v", e.Key, file)
			}
			if file && e.Objects <= 2*midx.BlockRecords {
				t.Fatalf("the layer file holds %d objects, want more than two blocks", e.Objects)
			}
			w.damage(kp)
			return w, kp, e
		}
	}
	t.Fatal("no layer holds the pack")
	return nil, kp, midx.Entry{}
}

func TestLayerReadersKeepTheErrorsOfEachRead(t *testing.T) {
	t.Parallel()
	for _, file := range []bool{false, true} {
		t.Run(fmt.Sprint("file=", file), func(t *testing.T) {
			t.Parallel()
			w, kp, _ := kindWorld(t, file)
			rd, err := w.cold().Reader(t.Context(), repo)
			if err != nil {
				t.Fatal(err)
			}
			var absent gitpack.SHA
			absent[0] = 0x7f
			has, err := rd.Has(t.Context(), []gitpack.SHA{kp.base, kp.delta, absent})
			if err != nil || !slices.Equal(has, []bool{true, true, false}) {
				t.Errorf("has = %v, %v; want true, true, false", has, err)
			}
			var asked []int64
			before := func(n int64) error { asked = append(asked, n); return nil }
			if _, d, err := rd.GetSized(t.Context(), kp.delta, before); err != nil || !bytes.Equal(d, kp.deltaData) {
				t.Errorf("delta = %q, %v", d, err)
			}
			if _, _, err := rd.GetSized(t.Context(), kp.lost, before); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("a delta with a missing base: %v, want ErrNotFound", err)
			}
			if _, _, err := rd.OpenBlob(t.Context(), kp.lost, before); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("a stream of a delta with a missing base: %v, want ErrNotFound", err)
			}
			if _, _, err := rd.GetSized(t.Context(), kp.big, before); !errors.Is(err, store.ErrTooLarge) {
				t.Errorf("a blob over the limit: %v, want ErrTooLarge", err)
			}
			if !slices.Equal(asked, []int64{gitpack.MaxObjectBytes, gitpack.MaxObjectBytes, gitpack.MaxObjectBytes}) {
				t.Errorf("before got %v, want the footprint of a delta for each delta read and none for the large blob", asked)
			}
			if _, _, err := rd.Get(t.Context(), kp.flip); !errors.Is(err, store.ErrInvalid) {
				t.Errorf("a corrupt blob: %v, want ErrInvalid", err)
			}
			if _, rc, err := rd.OpenBlob(t.Context(), kp.flip, nil); err == nil {
				if _, err = io.ReadAll(rc); err == nil {
					t.Error("a stream of a corrupt blob read to its end")
				}
			}
			n, rc, err := rd.OpenBlob(t.Context(), kp.delta, nil)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(rc)
			if err != nil || n != int64(len(kp.deltaData)) || !bytes.Equal(got, kp.deltaData) {
				t.Errorf("a stream of a delta: %d, %q, %v", n, got, err)
			}
		})
	}
}

type failLayer struct {
	bucket.Store
	key   string
	reads atomic.Int64
	err   error
}

func (b *failLayer) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, b.key) && b.reads.Add(1) > 2 {
		return nil, b.err
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestAFailedReadOfADeltaBaseIsNotAMissingObject(t *testing.T) {
	t.Parallel()
	w, kp, e := kindWorld(t, true)
	fail := &failLayer{Store: w.mem, key: e.Key, err: errors.New("injected")}
	_, _, err := store.New(fail, w.meta).Get(t.Context(), repo, kp.delta)
	if !errors.Is(err, fail.err) {
		t.Errorf("a failed read of the base: %v, want the read error", err)
	}
}
