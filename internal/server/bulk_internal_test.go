package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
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
