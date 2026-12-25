package server

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/store"
)

// TestAnswersThatWaitForTheirRecordStayUnderTheLimit covers two lists that are small enough and too large when joined.
func TestAnswersThatWaitForTheirRecordStayUnderTheLimit(t *testing.T) {
	t.Parallel()
	calls := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "calls"}, []string{"home", "call", "result"})
	h := &homePeer{ctx: t.Context(), calls: calls, tips: map[store.Repo]*homeSeen{}, recording: true}
	list := func(prefix string) []api.Ref {
		refs := make([]api.Ref, homeTipsHeld/3)
		for i := range refs {
			refs[i] = api.Ref{Name: fmt.Sprint(prefix, i), Generation: 1}
		}
		return refs
	}
	for _, repo := range []string{"a", "b"} {
		hr := &homeRead{h: h, repo: store.Repo{Path: repo}}
		(&Server{}).sawRefs(hr, true, list("one"))
		(&Server{}).sawRefs(hr, true, list("two"))
		held := 0
		for _, seen := range h.tips {
			held += seen.size()
		}
		if held != h.tipsHeld || held > homeTipsHeld {
			t.Fatalf("%d names wait and %d are counted, want at most %d", held, h.tipsHeld, homeTipsHeld)
		}
	}
}
