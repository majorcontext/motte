package history_test

import (
	"bytes"
	"runtime"
	"testing"

	"go.majorcontext.com/motte/internal/history"
)

func TestParseCommitReadsTheHeaderWithoutSplittingIt(t *testing.T) {
	var data []byte
	data = append(data, "tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\nparent 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n"...)
	data = append(data, bytes.Repeat([]byte("x\n"), 1<<19)...)
	data = append(data, "\nmessage\n"...)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c, err := history.ParseCommit(data)
	runtime.ReadMemStats(&after)
	if err != nil || len(c.Parents) != 1 {
		t.Fatalf("%v, %d parents", err, len(c.Parents))
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 64<<10 {
		t.Errorf("a header of 524288 lines took %d bytes of heap, want at most 65536", got)
	}
}
