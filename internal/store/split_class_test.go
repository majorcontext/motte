package store

import (
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

func TestAPackWithADeltaOfAnUnknownBaseDoesNotProveItsClasses(t *testing.T) {
	t.Parallel()
	blob := gitpack.Span{Off: 0, Type: gitpack.Blob}
	for _, c := range []struct {
		name  string
		spans []gitpack.Span
		want  bool
	}{
		{"whole blob and its delta", []gitpack.Span{blob, {Off: 10, Delta: 6, BaseOff: 0}}, true},
		{"reference delta of a base elsewhere", []gitpack.Span{blob, {Off: 10, Delta: 7, BaseName: gitpack.Hash(gitpack.Tree, nil)}}, false},
		{"offset delta of no entry", []gitpack.Span{blob, {Off: 10, Delta: 6, BaseOff: 5}}, false},
		{"cycle of deltas", []gitpack.Span{blob, {Off: 10, Delta: 6, BaseOff: 20}, {Off: 20, Delta: 6, BaseOff: 10}}, false},
	} {
		cls, proven := entryClasses(c.spans, map[gitpack.SHA]int64{})
		if proven != c.want || cls[0] != classBlob {
			t.Errorf("%s: proven %v, first class %d; want proven %v and a blob: a split must not put an entry of unproven type in the blob pack", c.name, proven, cls[0], c.want)
		}
	}
}
