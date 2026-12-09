package store

import (
	"testing"
	"unsafe"

	"go.majorcontext.com/motte/internal/npack"
)

func TestTheCopyPlanFitsTheBytesThatTheFetchReservesForEachObject(t *testing.T) {
	t.Parallel()
	if got := unsafe.Sizeof(copyPlace{}); got != 40 {
		t.Errorf("copyPlace takes %d bytes, the reservation of the pack write counts 40", got)
	}
	if got := unsafe.Sizeof(npack.Entry{}); got != 88 {
		t.Errorf("npack.Entry takes %d bytes, the reservation of the pack write counts 88", got)
	}
	ents := make(nativeEntries, 0, 3)
	ents.add([]placed{{nat: true, ne: npack.Entry{Stored: 7}}, {}, {nat: true, ne: npack.Entry{Stored: 9}}})
	ents.add(nil)
	ents.add([]placed{{nat: true, ne: npack.Entry{Stored: 11}}})
	if cap(ents) != 3 || cap(ents[0]) != 2 || cap(ents[1]) != 0 || ents.at(1).Stored != 9 || ents.at(2*placeBatch).Stored != 11 {
		t.Errorf("native entries %v: each batch must take its own entries and no more", ents)
	}
	var planned int64
	runs, skipped := new(aheadBuf).planNative("k", []npack.Entry{{Offset: 16, Stored: 9e5}, {Offset: 900016, Stored: 9e5}, {Offset: 1800016, Stored: 9e5}})
	for _, run := range runs {
		planned += run.end - run.start
	}
	if planned > maxSpanBytes/2 || len(runs)+skipped != 3 {
		t.Errorf("a read ahead planned %d bytes of one file in %d runs and left out %d entries, want at most %d bytes and every entry planned or left out", planned, len(runs), skipped, maxSpanBytes/2)
	}
	if got := unsafe.Sizeof(copyRun{}); got != 48 {
		t.Errorf("copyRun takes %d bytes, the reservation of the pack write counts 48", got)
	}
}
