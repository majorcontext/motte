//go:build linux

package lower

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

func shaOf(i int) gitpack.SHA { return sha1.Sum(binary.BigEndian.AppendUint32(nil, uint32(i))) }

func sketchOf(from, to int) [sketchSlots]uint64 {
	var s readSketch
	for i := from; i < to; i++ {
		s.add(shaOf(i))
	}
	return s.mins
}

func splitmix(x uint64) uint64 {
	z := x + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func TestTheSlotsAreTheLeastHashesOfTheBlobs(t *testing.T) {
	t.Parallel()
	var s readSketch
	for i := range 3 {
		s.add(shaOf(i))
	}
	for slot := range sketchSlots {
		want := uint64(math.MaxUint64)
		for i := range 3 {
			x := shaOf(i)
			want = min(want, splitmix(binary.LittleEndian.Uint64(x[:8])^splitmix(uint64(slot)+1)))
		}
		if s.mins[slot] != want {
			t.Errorf("slot %d = %x, want %x", slot, s.mins[slot], want)
		}
	}
	distinct := map[uint64]bool{}
	for _, m := range s.mins {
		distinct[m] = true
	}
	if len(distinct) < sketchSlots-1 {
		t.Errorf("the slots hold %d distinct values, want a value for each slot", len(distinct))
	}
}

func TestTheSketchEstimatesTheJaccardIndexOfTwoSets(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		a, b         [sketchSlots]uint64
		exact        float64
		wantMaxError float64
	}{
		{"same set", sketchOf(0, 200), sketchOf(0, 200), 1, 0},
		{"half overlap", sketchOf(0, 200), sketchOf(100, 300), 100.0 / 300, 0.2},
		{"most overlap", sketchOf(0, 200), sketchOf(20, 220), 180.0 / 220, 0.2},
		{"disjoint", sketchOf(0, 200), sketchOf(1000, 1200), 0, 0.1},
	} {
		if got := SketchJaccard(tc.a, tc.b); math.Abs(got-tc.exact) > tc.wantMaxError {
			t.Errorf("%s: estimate %.3f, exact %.3f, allowed error %.2f", tc.name, got, tc.exact, tc.wantMaxError)
		}
	}
}

type logLines struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (rt *rawTree) openLogged(t *testing.T, logs *logLines) *VFS {
	t.Helper()
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8, InodeSalt: t.Name(), Telemetry: tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(logs, nil))}})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func (rt *rawTree) openMany(t *testing.T, v *VFS, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		vw, errno := v.resolve(t.Context(), fmt.Sprintf("many/f%03d", i))
		if errno != 0 {
			t.Fatal(errno)
		}
		bf, err := v.openBlob(t.Context(), fmt.Sprintf("many/f%03d", i), vw.be)
		if err != nil {
			t.Fatal(err)
		}
		bf.Close()
	}
}

func TestAMountLogsOneSketchAtItsTwoHundredthOpenAndAnotherAtItsCloseWhenItOpenedFewer(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	var logs logLines
	v := rt.openLogged(t, &logs)
	rt.openMany(t, v, 0, sketchReads-1)
	if strings.Contains(logs.String(), "vfs.read_sketch") {
		t.Fatal("a sketch was logged before the 200th open")
	}
	rt.openMany(t, v, sketchReads-1, sketchReads)
	out := logs.String()
	rt.openMany(t, v, sketchReads, 250)
	v.Close()
	if n := strings.Count(logs.String(), `"msg":"vfs.read_sketch"`); n != 1 {
		t.Fatalf("later opens and the close made %d sketch records in all, want 1: %s", n, logs.String())
	}
	if n := strings.Count(out, `"msg":"vfs.read_sketch"`); n != 1 || !strings.Contains(out, `"reads":200`) || !strings.Contains(out, `"final":false`) {
		t.Fatalf("want one record of 200 opens, got %s", out)
	}
	var want readSketch
	for i := range sketchReads {
		vw, _ := v.resolve(t.Context(), fmt.Sprintf("many/f%03d", i))
		want.add(vw.be.SHA)
	}
	var packed []byte
	for _, m := range want.mins {
		packed = binary.BigEndian.AppendUint64(packed, m)
	}
	if !strings.Contains(out, `"mins":"`+hex.EncodeToString(packed)+`"`) {
		t.Errorf("the record lacks the slots of the first 200 blobs: %s", out)
	}
	if strings.Contains(out, "many") || strings.Contains(out, "f000") {
		t.Errorf("the record holds a path: %s", out)
	}

	var short logLines
	w := rt.openLogged(t, &short)
	rt.openMany(t, w, 0, 3)
	w.Close()
	if !strings.Contains(short.String(), `"reads":3`) || !strings.Contains(short.String(), `"final":true`) {
		t.Errorf("want a final record of 3 opens, got %s", short.String())
	}
	var none logLines
	rt.openLogged(t, &none).Close()
	if strings.Contains(none.String(), "vfs.read_sketch") {
		t.Errorf("a mount with no open logged a sketch: %s", none.String())
	}
}
