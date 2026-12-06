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

type walkObjects struct {
	objects
	data     []byte
	reserved []int64
}

func (w *walkObjects) Reserve(_ context.Context, n int64) (func(), error) {
	w.reserved = append(w.reserved, n)
	return func() {}, nil
}

func (w *walkObjects) CommitWalk(_ context.Context, _ store.Repo, _ gitpack.SHA, _ int, _ int64, grow func(held, footprint int64) error) ([]store.RawCommit, error) {
	if err := grow(0, int64(len(w.data))); err != nil {
		return nil, err
	}
	return []store.RawCommit{{SHA: gitpack.Hash(gitpack.Commit, w.data), Data: w.data}}, nil
}

func TestTheReservationOfACommitWalkCoversTheAnswerThatItBuilds(t *testing.T) {
	t.Parallel()
	const size = 6 << 20
	w := &walkObjects{data: make([]byte, size)}
	s := &Server{objects: w, limits: Limits{}.withDefaults()}
	sha := gitpack.Hash(gitpack.Commit, w.data).String()
	r := httptest.NewRequest("GET", "/v1/vcs/commit-walk/"+sha+"?limit=1", nil)
	r.SetPathValue("sha", sha)
	if err := s.getCommitWalk(httptest.NewRecorder(), r, call{}); err != nil {
		t.Fatal(err)
	}
	var most int64
	for _, n := range w.reserved {
		most = max(most, n)
	}
	if most < 5*size {
		t.Errorf("reservations %v: the largest is below 5 times the %d bytes of the answer, which the raw commit, its base64 and the encoder buffer need", w.reserved, size)
	}
}
