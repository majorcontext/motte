package merged_test

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func TestReadingTheFilesOfOneDirectoryFetchesTheirBlobsInOneBatch(t *testing.T) {
	t.Parallel()
	const files = 6
	leaves := map[string]string{}
	for i := range files {
		leaves[fmt.Sprintf("d/f%d", i)] = fmt.Sprintf("body of file %d", i)
	}
	var calls atomic.Int64
	x := newFxOn(t, buildBaseCounted(t, leaves, nil, false, &calls))
	for i := range files {
		h := x.walk(fmt.Sprintf("d/f%d", i))
		ok(t, x.fs.Open(t.Context(), h.Handle, 0))
		if got, want := x.read(h.Handle), fmt.Sprintf("body of file %d", i); got != want {
			t.Fatalf("file %d reads %q, want %q", i, got, want)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("reading %d files of one directory made %d blob fetches, want 1: the first fetch brings its neighbours", files, got)
	}
}
