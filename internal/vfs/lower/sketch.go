package lower

import (
	"encoding/binary"
	"encoding/hex"
	"log/slog"
	"math"
	"sync"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	sketchSlots = 32
	sketchReads = 200
)

type readSketch struct {
	mu    sync.Mutex
	reads int
	mins  [sketchSlots]uint64
	done  bool
}

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}

func sketchSlot(sha gitpack.SHA, i int) uint64 {
	return mix(binary.LittleEndian.Uint64(sha[:8]) ^ mix(uint64(i)+1))
}

// add counts one open. When it is the sketchReads-th, it freezes the sample under the lock and returns it, so no later
// open joins it and the close finds it taken.
func (s *readSketch) add(sha gitpack.SHA) (mins [sketchSlots]uint64, reads int, full bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return mins, 0, false
	}
	if s.reads == 0 {
		for i := range s.mins {
			s.mins[i] = math.MaxUint64
		}
	}
	for i := range s.mins {
		s.mins[i] = min(s.mins[i], sketchSlot(sha, i))
	}
	s.reads++
	if s.reads < sketchReads {
		return mins, 0, false
	}
	s.done = true
	return s.mins, s.reads, true
}

func (s *readSketch) take() (mins [sketchSlots]uint64, reads int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.reads == 0 {
		return mins, 0, false
	}
	s.done = true
	return s.mins, s.reads, true
}

func (v *VFS) noteRead(sha gitpack.SHA) {
	if mins, reads, full := v.sketch.add(sha); full {
		v.logSketch(mins, reads, false)
	}
}

func (v *VFS) emitSketch() {
	if mins, reads, ok := v.sketch.take(); ok {
		v.logSketch(mins, reads, true)
	}
}

func (v *VFS) logSketch(mins [sketchSlots]uint64, reads int, final bool) {
	var b []byte
	for _, m := range mins {
		b = binary.BigEndian.AppendUint64(b, m)
	}
	v.tel.Log().Info("vfs.read_sketch", append(v.tel.Corr.LogAttrs(), slog.Int("reads", reads), slog.Int("slots", sketchSlots), slog.String("mins", hex.EncodeToString(b)), slog.Bool("final", final))...)
}

func SketchJaccard(a, b [sketchSlots]uint64) float64 {
	same := 0
	for i := range a {
		if a[i] == b[i] {
			same++
		}
	}
	return float64(same) / sketchSlots
}
