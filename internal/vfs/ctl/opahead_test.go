package ctl

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func opID(n int) []byte { return bytes.Repeat([]byte{byte(n)}, opIDBytes) }

func opHex(n int) string { return hex.EncodeToString(opID(n)) }

func opBytes(view int, parents ...int) []byte {
	b := append([]byte{0x0a, opIDBytes}, opID(view)...)
	for _, p := range parents {
		b = append(b, 0x12, opIDBytes)
		b = append(b, opID(p)...)
	}
	return append(b, 0x1a, 0)
}

type opChain struct {
	mu      sync.Mutex
	objects map[string][]byte
	asked   []string
	hold    chan struct{}
	holdKey string
	inside  atomic.Int64
	peak    atomic.Int64
}

func (s *opChain) PutOp(context.Context, string, string, []byte) error { return nil }

func (s *opChain) GetOp(ctx context.Context, kind, id string) ([]byte, error) {
	s.mu.Lock()
	s.asked = append(s.asked, kind+"/"+id)
	first := len(s.asked) == 1
	s.mu.Unlock()
	if n := s.inside.Add(1); n > s.peak.Load() {
		s.peak.Store(n)
	}
	defer s.inside.Add(-1)
	if s.hold != nil && !first && (s.holdKey == "" || s.holdKey == kind+"/"+id) {
		select {
		case <-s.hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.objects[kind+"/"+id]; ok {
		return d, nil
	}
	return nil, errors.New("not found")
}

func (s *opChain) count(kind string, id int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, a := range s.asked {
		if a == kind+"/"+opHex(id) {
			n++
		}
	}
	return n
}

func (s *opChain) reads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.asked)
}

func chainOf(n int) *opChain {
	st := &opChain{objects: map[string][]byte{}}
	for i := 1; i <= n; i++ {
		parents := []int{i - 1}
		if i == 1 {
			parents = nil
		}
		st.objects["operations/"+opHex(i)] = opBytes(100+i, parents...)
		st.objects["views/"+opHex(100+i)] = []byte{byte(i)}
	}
	return st
}

func getop(s *Server, st *opChain, kind string, id int) (dataAnswer, bool) {
	a, ok := s.getOp(context.Background(), st, request{Op: "getop", Type: kind, SHA: opHex(id)}).(dataAnswer)
	return a, ok
}

// TestAnOperationAnswersBeforeItsReadAheadEndsAndTheRestAnswersFromIt: the first reply does not wait for the walk, the view
// and the parent of an operation are read at the same time, and each later read takes its object from the walk once.
func TestAnOperationAnswersBeforeItsReadAheadEndsAndTheRestAnswersFromIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(5)
		st.hold = make(chan struct{})
		s := &Server{}
		if a, ok := getop(s, st, "operations", 5); !ok || a.Data == "" {
			t.Fatalf("the first getop = %+v, want the operation before the walk ends", a)
		}
		synctest.Wait()
		if st.peak.Load() != 2 || st.reads() != 3 {
			t.Errorf("the walk held %d reads in %d, want the view and the parent of the head and no more", st.peak.Load(), st.reads())
		}
		close(st.hold)
		s.opReads.Wait()
		if st.reads() != 10 {
			t.Errorf("the chain took %d reads, want the head, 4 ancestors and 5 views", st.reads())
		}
		before := st.reads()
		for i := 4; i >= 1; i-- {
			if a, _ := getop(s, st, "operations", i); a.Data != b64(st.objects["operations/"+opHex(i)]) {
				t.Errorf("operation %d answered %q", i, a.Data)
			}
			if a, _ := getop(s, st, "views", 100+i); a.Data != b64([]byte{byte(i)}) {
				t.Errorf("view %d answered %q", 100+i, a.Data)
			}
		}
		s.opReads.Wait()
		if st.reads() != before {
			t.Errorf("the reads of the chain made %d store reads, want 0", st.reads()-before)
		}
		getop(s, st, "operations", 4)
		s.opReads.Wait()
		if n := st.count("operations", 4); n != 2 {
			t.Errorf("operation 4 was read %d times, want once by the walk and once by the second getop", n)
		}
	})
}

func TestTheReadAheadReadsSixteenLevelsOfAChainAndNoMore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(40)
		s := &Server{}
		getop(s, st, "operations", 40)
		s.opReads.Wait()
		asked := map[string]bool{}
		for _, a := range st.asked {
			asked[a] = true
		}
		if !asked["operations/"+opHex(24)] || asked["operations/"+opHex(23)] {
			t.Errorf("the walk from operation 40 must end at operation 24: asked %v", st.asked)
		}
	})
}

func TestAnObjectOfTheReadAheadAnswersNoReadAfterItsLifeEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(3)
		s := &Server{}
		getop(s, st, "operations", 3)
		s.opReads.Wait()
		time.Sleep(opAheadTTL + time.Second)
		getop(s, st, "operations", 2)
		s.opReads.Wait()
		if n := st.count("operations", 2); n != 2 {
			t.Errorf("operation 2 was read %d times, want once by the walk and once after its life ended", n)
		}
	})
}

func TestTheLifeOfAnObjectOfTheWalkBeginsWhenItsStoreReadBegins(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(3)
		st.hold = make(chan struct{})
		st.holdKey = "operations/" + opHex(2)
		s := &Server{}
		getop(s, st, "operations", 3)
		time.Sleep(opAheadTTL - time.Second)
		close(st.hold)
		s.opReads.Wait()
		time.Sleep(2 * time.Second)
		getop(s, st, "operations", 2)
		s.opReads.Wait()
		if n := st.count("operations", 2); n != 2 {
			t.Errorf("operation 2 was read %d times, want 2: a read that took 9 s must not extend the life", n)
		}
	})
}

func TestAnEntryThatExpiredBehindALaterStartedReadAnswersNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opBuffer
		start := time.Now()
		a, b := opKey{"operations", "a"}, opKey{"operations", "b"}
		c.add(0, b, []byte("b"), start.Add(5*time.Second))
		c.add(0, a, []byte("a"), start)
		time.Sleep(opAheadTTL + 2*time.Second)
		if c.has(a) {
			t.Error("an entry past its life is held")
		}
		if _, ok := c.take(a); ok {
			t.Error("an entry past its life answered")
		}
		if _, ok := c.take(b); !ok {
			t.Error("an entry inside its life did not answer")
		}
	})
}

func TestAFailedReadOfTheWalkLeavesTheLaterReadToTheStore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(3)
		lost := st.objects["operations/"+opHex(2)]
		delete(st.objects, "operations/"+opHex(2))
		s := &Server{}
		getop(s, st, "operations", 3)
		s.opReads.Wait()
		if _, ok := getop(s, st, "operations", 2); ok {
			t.Fatal("a missing operation answered")
		}
		st.objects["operations/"+opHex(2)] = lost
		if a, ok := getop(s, st, "operations", 2); !ok || a.Data != b64(lost) {
			t.Errorf("the retry answered %+v, want the operation", a)
		}
	})
}

func TestTheWalkEndsWithItsBudgetAndStartsNoReadAfterIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(10)
		st.objects["operations/"+opHex(50)] = opBytes(150, 1, 2, 3, 4, 5, 6, 7, 8)
		st.hold = make(chan struct{})
		s := &Server{}
		getop(s, st, "operations", 50)
		synctest.Wait()
		if st.reads() != 1+opAheadWidth {
			t.Fatalf("the walk began %d reads, want the head and %d at a time", st.reads(), opAheadWidth)
		}
		time.Sleep(opAheadBudget + time.Second)
		s.opReads.Wait()
		if st.inside.Load() != 0 || s.opWalks.Load() != 0 || st.reads() != 1+opAheadWidth {
			t.Errorf("after the budget %d reads run, %d walks hold a slot, %d reads began", st.inside.Load(), s.opWalks.Load(), st.reads())
		}
	})
}

func TestARefusalOfTheClaimDropsTheObjectsOfTheWalkAndTheFillsInFlight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := chainOf(4)
		st.hold = make(chan struct{})
		st.holdKey = "operations/" + opHex(3)
		s := &Server{}
		getop(s, st, "operations", 4)
		synctest.Wait()
		s.ObserveRefusal(api.CodeClaimLost)
		close(st.hold)
		s.opReads.Wait()
		getop(s, st, "operations", 3)
		getop(s, st, "views", 104)
		s.opReads.Wait()
		if a, b := st.count("operations", 3), st.count("views", 104); a != 2 || b != 2 {
			t.Errorf("after the refusal operation 3 was read %d times and view 104 %d times, want 2 each: the filled object and the fill in flight both go back to the store", a, b)
		}
	})
}

func TestAnOperationThatIsNotAnOperationEndsTheWalk(t *testing.T) {
	t.Parallel()
	good := opBytes(1, 2)
	for name, b := range map[string][]byte{
		"empty":            nil,
		"field zero":       append([]byte{0x02, 0x00}, good...),
		"view as varint":   append([]byte{0x08, 0x01}, good[len(opID(1))+2:]...),
		"parent as varint": append([]byte{0x10, 0x01}, good...),
		"short view":       {0x0a, 0x02, 1, 1},
		"short parent":     append(good[:len(opID(1))+2:len(opID(1))+2], 0x12, 0x01, 0x01),
		"truncated":        good[:len(good)/2],
		"overflow varint":  append(bytes.Repeat([]byte{0xff}, 10), 0x7f),
		"two views":        append(append([]byte(nil), good...), good[:len(opID(1))+2]...),
	} {
		if _, _, ok := parseOp(b); ok {
			t.Errorf("%s: parseOp accepted %x", name, b)
		}
	}
	if v, p, ok := parseOp(append(good, 0x20, 0x07)); !ok || v != opHex(1) || len(p) != 1 || p[0] != opHex(2) {
		t.Errorf("parseOp of a valid operation = %q %v %v", v, p, ok)
	}
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func TestTheOpGetsOfARealStoreCarryTheirOriginOnTheirSpans(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":"` + b64(opBytes(1)) + `"}`))
	}))
	defer srv.Close()
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: func(context.Context) (string, error) { return "g", nil }, Tel: tel.Telemetry{Tracer: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)).Tracer("t")}}
	s := &Server{}
	s.getOp(t.Context(), st, request{Op: "getop", Type: "operations", SHA: opHex(1)})
	s.opReads.Wait()
	if e := rec.Ended(); len(e) != 2 || !slices.Contains(e[0].Attributes(), attribute.String("origin", "client")) || !slices.Contains(e[1].Attributes(), attribute.String("origin", "opahead")) {
		t.Errorf("spans of the op gets = %d, want the request read as client and then the walk read as opahead", len(e))
	}

}
