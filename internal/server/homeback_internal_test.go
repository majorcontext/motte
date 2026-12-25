package server

import (
	"testing"

	"go.majorcontext.com/motte/meta"
)

func TestReplacedViewEndsAtTheLastPage(t *testing.T) {
	t.Parallel()
	rows := []meta.ReplacedRef{{Kind: "stored", Name: "a"}, {Kind: "stored", Name: "b"}, {Kind: "tip", Name: "a"}}
	for have, want := range map[int]string{1: "", 2: "", 3: "stored/b"} {
		if got := replacedView(rows[:have], 2); got.Cursor != want || len(got.Refs) != min(have, 2) {
			t.Errorf("a page of 2 from %d rows = %+v, want the cursor %q", have, got, want)
		}
	}
}
