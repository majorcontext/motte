package sqlcore

import (
	"errors"
	"testing"

	"go.majorcontext.com/motte/meta"
)

func TestReadClosedRefusesACopyThatOpenedAndClosedAgain(t *testing.T) {
	t.Parallel()
	h := HomeState{Found: true, Home: "west", Kid: "kid", ID: "hm_first"}
	_, err := ReadClosed(func(h HomeState) error { return h.Closed("kid") },
		func() (HomeState, meta.RefRules, int64, error) { return h, meta.RefRules{}, 1, nil },
		func() ([]meta.Ref, error) {
			h.ID = "hm_second"
			return []meta.Ref{{Name: "main"}}, nil
		})
	if !errors.Is(err, meta.ErrHomeChanged) {
		t.Fatalf("refs of the first close with the ID of the second = %v", err)
	}
}
