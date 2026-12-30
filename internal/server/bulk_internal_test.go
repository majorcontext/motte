package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/meta"
)

func TestTheBulkRequestsOfOneCallerLeaveAPartOfTheShareToOthers(t *testing.T) {
	t.Parallel()
	g := newMemoryGate()
	first, err := g.enter(t.Context(), "a", laneBulk, callerBulk)
	if err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := g.enter(gone, "a", laneBulk, 1); err == nil {
		t.Error("a caller passed its share")
	}
	small, err := g.enter(t.Context(), "a", laneSmall, callerSmall)
	if err != nil {
		t.Fatalf("a small request of a caller whose bulk share is taken: %v", err)
	}
	if _, ok := g.callerSmall.tryEnter("a", 1); ok {
		t.Error("a request grew past the small share of its caller")
	}
	if _, ok := g.tryGrow("c", smallHold, 1); ok {
		t.Error("a small reservation grew to a bulk one past the line of the bulk requests")
	}
	grown, ok := g.tryGrow("c", smallHold+1, bulkShare-callerBulk)
	if !ok || g.bulk.TryAcquire(callerBulk-smallHold) {
		t.Error("a bulk reservation grew without the common share")
	}
	grown()
	other, err := g.enter(t.Context(), "b", laneBulk, bulkShare-callerBulk)
	if err != nil {
		t.Fatalf("another caller, with a part of the share free: %v", err)
	}
	first()
	small()
	other()
	if !g.bulk.TryAcquire(bulkShare) || len(g.callerSmall.uses)+len(g.callerBulk.uses) != 0 {
		t.Errorf("after all left, the gate keeps the use of a caller or a part of its share")
	}
}

func TestOnlyAGrantOfAConfiguredKeyNamesItsCaller(t *testing.T) {
	t.Parallel()
	device := &meta.Actor{Principal: "p", Device: "dk_1", Agent: "ak_1"}
	for _, tc := range []struct {
		claims grant.Claims
		signer *meta.Actor
		want   string
	}{
		{grant.Claims{Kid: "ak_1", Subject: "x", WS: "w1"}, device, "key:dk_1"},
		{grant.Claims{Subject: "p"}, &meta.Actor{}, "person:p"},
		{grant.Claims{Kid: "nk_1", WS: "w1"}, &meta.Actor{Principal: "n1", Device: "nk_1", Class: meta.KeyNode}, "ws:w1"},
		{grant.Claims{Kid: "cp", Subject: "x", WS: "w1", OnBehalf: &grant.OnBehalf{Device: "dk_1"}}, &meta.Actor{}, "ws:w1"},
		{grant.Claims{Kid: "cp", Subject: "x"}, &meta.Actor{}, "for:cp:x"},
	} {
		if got := callerOf(tc.claims, tc.signer); got != tc.want {
			t.Errorf("the caller of %+v is %q, want %q", tc.claims, got, tc.want)
		}
	}
}

func TestACallerThatWaitsForItsShareLeavesUploadPlacesToOthers(t *testing.T) {
	t.Parallel()
	for _, size := range []int{1, smallUpload + 1} {
		synctest.Test(t, func(t *testing.T) {
			s := &Server{now: time.Now, memory: newMemoryGate(), limits: Limits{}.withDefaults(), clock: clock.Real(), readers: newPlaces(uploadReaders), smallReaders: newPlaces(smallUploadReaders), objects: budget{reserve: func(int64) {}}}
			upload := func(ctx context.Context, caller string) error {
				r := httptest.NewRequestWithContext(context.WithValue(ctx, callerKey{}, caller), "POST", "/", strings.NewReader(strings.Repeat("a", size)))
				_, release, err := s.receive(deadlineWriter{httptest.NewRecorder()}, r, 2*smallUpload, func(n int64) int64 { return n })
				if err == nil {
					release()
				}
				return err
			}
			full, err := s.memory.enter(t.Context(), "a", laneSmall, callerSmall)
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			for range smallUploadReaders {
				wg.Go(func() {
					if err := upload(t.Context(), "a"); err != nil {
						t.Error(err)
					}
				})
			}
			synctest.Wait()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := upload(ctx, "b"); err != nil {
				t.Errorf("an upload of %d bytes beside a caller that waits for its share: %v", size, err)
			}
			full()
			wg.Wait()
		})
	}
}

func TestAGrowthThatNeedsNoMoreShareDoesNotWaitBehindTheQueue(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, queued string
		held         int64
	}{{"of the caller", "a", callerBulk + 1<<20}, {"of all callers", "b", bulkShare}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				g := newMemoryGate()
				leave, err := g.enter(t.Context(), "a", laneBulk, c.held)
				if err != nil {
					t.Fatal(err)
				}
				go func() {
					if leave, err := g.enter(t.Context(), c.queued, laneBulk, 1<<20); err == nil {
						leave()
					}
				}()
				synctest.Wait()
				grown, ok := g.tryGrow("a", c.held, 1<<20)
				if !ok {
					t.Errorf("a growth past the share %s was refused while another request waits: it takes nothing from the share", c.name)
				} else {
					grown()
				}
				leave()
			})
		})
	}
}

// slowBody is a body whose bytes come only when its request ends.
type slowBody struct{ ctx context.Context }

func (b slowBody) Read([]byte) (int, error) { <-b.ctx.Done(); return 0, b.ctx.Err() }

func TestSlowBodiesOfOneCallerLeavePlacesToOthers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &Server{now: time.Now, memory: newMemoryGate(), limits: Limits{}.withDefaults(), clock: clock.Real(), readers: newPlaces(uploadReaders), smallReaders: newPlaces(smallUploadReaders), requestReaders: newPlaces(requestReaders), fetchReaders: newPlaces(fetchReaders), smallFetchReaders: newPlaces(smallFetchReaders), objects: budget{reserve: func(int64) {}}}
		zero := func(int64) int64 { return 0 }
		kinds := map[string]func(r *http.Request) error{
			"a JSON body": func(r *http.Request) error {
				r.ContentLength = 2
				return s.decodeBody(deadlineWriter{httptest.NewRecorder()}, r, smallBodyMax, &struct{}{})
			},
			"a small fetch": func(r *http.Request) error {
				r.ContentLength = 2
				_, _, err := s.receiveFetch(deadlineWriter{httptest.NewRecorder()}, r, zero)
				return err
			},
			"a chunked fetch": func(r *http.Request) error {
				r.ContentLength = -1
				_, _, err := s.receiveFetch(deadlineWriter{httptest.NewRecorder()}, r, zero)
				return err
			},
			"a large upload": func(r *http.Request) error {
				r.ContentLength = -1
				_, _, err := s.receive(deadlineWriter{httptest.NewRecorder()}, r, 2*smallUpload, zero)
				return err
			},
		}
		request := func(ctx context.Context, caller string, body io.Reader) *http.Request {
			return httptest.NewRequestWithContext(context.WithValue(ctx, callerKey{}, caller), "POST", "/", body)
		}
		slow, end := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for name, kind := range kinds {
			for range requestReaders {
				wg.Go(func() {
					if kind(request(slow, "a", slowBody{slow})) == nil {
						t.Errorf("%s that never came was read", name)
					}
				})
			}
		}
		synctest.Wait()
		for name, kind := range kinds {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			if err := kind(request(ctx, "b", strings.NewReader("{}"))); err != nil {
				t.Errorf("%s beside a caller with many slow bodies: %v", name, err)
			}
			cancel()
		}
		end()
		wg.Wait()
	})
}

func TestFetchesThatWaitForMemoryLeavePlacesToJSONBodies(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &Server{now: time.Now, memory: newMemoryGate(), limits: Limits{}.withDefaults(), clock: clock.Real(), requestReaders: newPlaces(requestReaders), smallFetchReaders: newPlaces(smallFetchReaders), objects: budget{reserve: func(int64) {}}}
		request := func(ctx context.Context, caller string) *http.Request {
			return httptest.NewRequestWithContext(context.WithValue(ctx, callerKey{}, caller), "POST", "/", strings.NewReader("{}"))
		}
		var wg sync.WaitGroup
		var full []func()
		for _, caller := range []string{"a", "b"} {
			leave, err := s.memory.enter(t.Context(), caller, laneSmall, callerSmall)
			if err != nil {
				t.Fatal(err)
			}
			full = append(full, leave)
			for range smallFetchReaders {
				wg.Go(func() {
					_, release, err := s.receiveFetch(deadlineWriter{httptest.NewRecorder()}, request(t.Context(), caller), func(int64) int64 { return 1 })
					if err != nil {
						t.Error(err)
						return
					}
					release()
				})
			}
		}
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := s.decodeBody(deadlineWriter{httptest.NewRecorder()}, request(ctx, "c"), smallBodyMax, &struct{}{}); err != nil {
			t.Errorf("a JSON body beside fetches that wait for memory: %v", err)
		}
		for _, leave := range full {
			leave()
		}
		wg.Wait()
	})
}

func TestALateBodyOfALargePutIsNamedLate(t *testing.T) {
	t.Parallel()
	if _, err := (bodyReader{iotest.ErrReader(os.ErrDeadlineExceeded)}).Read(make([]byte, 1)); !errors.Is(err, errBodyLate) {
		t.Errorf("a read past the deadline = %v, want errBodyLate", err)
	}
}

type deadlines struct {
	*httptest.ResponseRecorder
	set int
}

func (d *deadlines) SetReadDeadline(time.Time) error { d.set++; return nil }

func TestABodyThatHasEndedGetsNoDeadline(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		body io.ReadCloser
		set  int
	}{"none": {http.NoBody, 0}, "read before": {storedBody{bytes.NewReader([]byte("{}"))}, 0}, "to read": {io.NopCloser(strings.NewReader("{}")), 1}} {
		r := httptest.NewRequest("POST", "/", nil)
		r.Body = c.body
		w := &deadlines{ResponseRecorder: httptest.NewRecorder()}
		if err := bodyDeadline(w, r, time.Second); err != nil || w.set != c.set {
			t.Errorf("a body %s got %d deadlines, %v, want %d", name, w.set, err, c.set)
		}
	}
}

func TestABodyGetsNoDeadlineAfterItsLastRead(t *testing.T) {
	t.Parallel()
	d := &deadlines{ResponseRecorder: httptest.NewRecorder()}
	p := &pacedBody{Reader: strings.NewReader("a"), rc: http.NewResponseController(d), pause: time.Hour, end: time.Now().Add(time.Hour)}
	if _, err := io.ReadAll(p); err != nil || d.set != 3 {
		t.Errorf("a body of one read and its end: %v, %d deadlines set, want one before each read and one after the read that is not the end", err, d.set)
	}
	d = &deadlines{ResponseRecorder: httptest.NewRecorder()}
	r := httptest.NewRequest("POST", "/", nil)
	r.Body = io.NopCloser(iotest.DataErrReader(strings.NewReader("a")))
	s := &Server{limits: Limits{BodyStart: time.Hour, BodyPause: time.Hour}}
	if err := s.bodyBegun(d, r); err != nil {
		t.Fatal(err)
	}
	err := bodyDeadline(d, r, time.Hour)
	if b, readErr := io.ReadAll(r.Body); err != nil || readErr != nil || string(b) != "a" || d.set != 1 {
		t.Errorf("a body that ends with its first byte: %q, %v, %v, %d deadlines set, want only the one of the first byte", b, err, readErr, d.set)
	}
}
