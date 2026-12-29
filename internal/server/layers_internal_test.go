package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type neverReserves struct{ objects }

func (neverReserves) Reserve(ctx context.Context, _ int64) (func(), error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestTheTimeLimitOfALayerCoversTheWaitForMemory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &Server{objects: neverReserves{}, memory: newMemoryGate(), clock: clock.Real(), limits: Limits{}.withDefaults()}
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
	s := &Server{objects: rb, memory: newMemoryGate(), clock: clock.Real(), limits: Limits{LayerBulkBytes: 1}.withDefaults()}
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

func (w *walkObjects) CommitWalkNear(_ context.Context, _ store.Repo, _ gitpack.SHA, _ int, _ int64, grow func(held, footprint int64) error, _ *store.Near) ([]store.RawCommit, error) {
	if err := grow(0, int64(len(w.data))); err != nil {
		return nil, err
	}
	return []store.RawCommit{{SHA: gitpack.Hash(gitpack.Commit, w.data), Data: w.data}}, nil
}

func TestTheReservationOfACommitWalkCoversTheAnswerThatItBuilds(t *testing.T) {
	t.Parallel()
	const size = 6 << 20
	w := &walkObjects{data: make([]byte, size)}
	s := &Server{objects: w, memory: newMemoryGate(), clock: clock.Real(), limits: Limits{}.withDefaults()}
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

type opObjects struct {
	objects
	cached   bool
	reserved []int64
}

func (o *opObjects) CachedOp(context.Context, string, store.OpKind, string) ([]byte, func(), error) {
	if !o.cached {
		return nil, nil, nil
	}
	return []byte("op\x00\xff"), func() {}, nil
}

func (o *opObjects) GetOpIn(context.Context, store.Repo, string, store.OpKind, string) ([]byte, error) {
	return []byte("op\x00\xff"), nil
}

func (o *opObjects) GetOp(context.Context, string, store.OpKind, string) ([]byte, error) {
	return []byte("op\x00\xff"), nil
}

func (o *opObjects) Reserve(_ context.Context, n int64) (func(), error) {
	o.reserved = append(o.reserved, n)
	return func() {}, nil
}

func TestAnOpFromTheCacheTakesNoReservation(t *testing.T) {
	t.Parallel()
	for _, cached := range []bool{true, false} {
		o := &opObjects{cached: cached}
		rec := httptest.NewRecorder()
		if err := (&Server{objects: o, memory: newMemoryGate(), limits: Limits{}.withDefaults(), clock: clock.Real()}).getOp(rec, httptest.NewRequest("GET", "/v1/vcs/ops/operations/x", nil), call{}); err != nil {
			t.Fatal(err)
		}
		want, _ := json.Marshal(api.OpObject{Data: b64([]byte("op\x00\xff"))})
		if reserved := len(o.reserved) > 0; reserved == cached || rec.Code != 200 || rec.Body.String() != string(want)+"\n" {
			t.Errorf("cached %v: reservations %v, answer %d %q; want a reservation only for an op that is not cached, and %s", cached, o.reserved, rec.Code, rec.Body, want)
		}
	}
}

type chunkRecorder struct {
	*httptest.ResponseRecorder
	writes []int
}

func (c *chunkRecorder) Write(b []byte) (int, error) {
	c.writes = append(c.writes, len(b))
	return c.ResponseRecorder.Write(b)
}

// A cached op streams its answer, and the stall deadline of the server bounds each write, so a write of a few bytes
// would let a slow reader hold an answer slot far below the rate that the deadline asks for.
func TestACachedOpIsWrittenInWholeChunks(t *testing.T) {
	t.Parallel()
	rec := &chunkRecorder{ResponseRecorder: httptest.NewRecorder()}
	writeOp(rec, make([]byte, 400<<10))
	if n := len(rec.writes); n < 2 || slices.ContainsFunc(rec.writes[:n-1], func(w int) bool { return w != writeChunk }) {
		t.Errorf("writes %v; want chunks of %d", rec.writes, writeChunk)
	}
}
