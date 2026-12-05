package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

type neverReserves struct{ objects }

func (neverReserves) Reserve(ctx context.Context, _ int64) (func(), error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestTheTimeLimitOfALayerCoversTheWaitForMemory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &Server{objects: neverReserves{}, limits: Limits{}.withDefaults()}
		ctx, cancel := context.WithTimeout(t.Context(), s.limits.LayerTimeout)
		defer cancel()
		r := httptest.NewRequest("PUT", "/v1/vcs/layers/x", nil).WithContext(ctx)
		start := time.Now()
		_, err := s.storeLayer(ctx, r, call{}, "k", api.PutLayerRequest{}, gitpack.SHA{})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != s.limits.LayerTimeout {
			t.Errorf("error %v after %v, want the deadline after %v", err, time.Since(start), s.limits.LayerTimeout)
		}
	})
}

type recordingBulk struct {
	objects
	answers []error
}

func (r *recordingBulk) TreeBulk(_ context.Context, _ store.Repo, _ gitpack.SHA, _ int, grow func(int64) error) ([]store.Tree, error) {
	for _, b := range []int64{100, 200} {
		r.answers = append(r.answers, grow(b))
	}
	return nil, nil
}

func TestTheFirstTreeOfABulkReadIsReservedAboveTheByteLimit(t *testing.T) {
	t.Parallel()
	rb := &recordingBulk{}
	s := &Server{objects: rb, limits: Limits{LayerBulkBytes: 1}.withDefaults()}
	var reserved []int64
	if _, _, err := s.layerClosure(t.Context(), store.Repo{}, gitpack.SHA{}, func(b int64) error { reserved = append(reserved, b); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(reserved) != 1 || reserved[0] < 100 || rb.answers[0] != nil || !errors.Is(rb.answers[1], store.ErrBulkStop) {
		t.Errorf("reservations %v, answers %v: want the first tree reserved and the second stopped", reserved, rb.answers)
	}
}
