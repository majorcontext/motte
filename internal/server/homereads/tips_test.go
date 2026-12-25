package homereads

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

// tipStore tells each call of the recorder on did, and a read of the tips waits for a value of read.
type tipStore struct {
	meta.Store
	did  chan string
	read chan error
}

func (s *tipStore) HomeTips(ctx context.Context, repo string, names ...string) ([]meta.HomeTip, error) {
	s.did <- "read"
	if err := <-s.read; err != nil {
		return nil, err
	}
	return s.Store.HomeTips(ctx, repo, names...)
}

func (s *tipStore) AddHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	err := s.Store.AddHomeTips(ctx, repo, homeID, tips)
	s.did <- "add"
	return err
}

func (s *tipStore) EndHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	err := s.Store.EndHomeTips(ctx, repo, homeID, tips)
	s.did <- "end"
	return err
}

// TestTheLastTipOfEachRefIsRecorded covers what is left of the refs when their home is lost.
func TestTheLastTipOfEachRefIsRecorded(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s := &tipStore{Store: db, did: make(chan string, 64), read: make(chan error, 64)}
	r := hometest.NewOn(t, testserver.WithMeta(s))
	t.Cleanup(func() { close(s.read) })
	node := r.Node(1)
	list := func() {
		t.Helper()
		if _, err := r.Reader().Refs(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// A request ends before its record, which waits here for its read. A write that is not in want shows in the next
	// call, because one recorder makes all calls in order.
	recorded := func(want ...string) {
		t.Helper()
		s.read <- nil
		for _, call := range append([]string{"read"}, want...) {
			if got := <-s.did; got != call {
				t.Errorf("the recorder made the call %q, want %q", got, call)
				return
			}
		}
	}
	tips := func(gone ...string) {
		t.Helper()
		got, err := db.HomeTips(t.Context(), hometest.Repo)
		if err != nil {
			t.Fatal(err)
		}
		for _, tip := range got {
			if slices.Contains(gone, tip.Name) {
				if tip.GoneAt.IsZero() {
					t.Errorf("%s is not gone", tip.Name)
				}
				continue
			}
			if at := r.AtHome(tip.Name); !tip.GoneAt.IsZero() || tip.Commit != at.Commit || tip.Generation != at.Generation {
				t.Errorf("tip = %+v, want %+v", tip, at)
			}
		}
	}

	one := r.Grow("one", "main")
	r.Grow("topic", "topic")
	list()
	recorded("add")
	tips()
	list()
	recorded()

	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		r.Set(nil)
		r.Forward(w, q, nil)
		r.Grow("two", "main", one)
		r.Grow("new", "new")
		list()
		recorded("add")
		return true
	})
	list()
	recorded()
	tips()

	home := client.New(r.Home.URL, client.StaticGrant(r.Home.MergeGrant(t, hometest.Repo)), hometest.Patient)
	if err := home.DeleteRef(t.Context(), "topic", r.AtHome("topic").Generation); err != nil {
		t.Fatal(err)
	}
	list()
	recorded("end")
	tips("topic")
	r.Grow("again", "topic")
	if _, err := r.Reader().Ref(t.Context(), "topic"); err != nil {
		t.Fatal(err)
	}
	recorded("add")
	tips()

	_, err = r.Reader().Ref(t.Context(), "none")
	hometest.FailsWith(t, err, 404, api.CodeNotFound, nil)
	recorded()
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
		if q.Method != http.MethodGet && strings.HasPrefix(q.URL.Path, "/v1/vcs/refs/") {
			recorded()
		}
		return false
	})
	pushed := r.Store(node, "pushed")
	ref, err := node.SwapRef(t.Context(), "pushed", 0, pushed[2])
	if err != nil {
		t.Fatal(err)
	}
	recorded("add")
	tips()
	if err := node.DeleteRef(t.Context(), "pushed", ref.Generation); err != nil {
		t.Fatal(err)
	}
	recorded("end")
	tips("pushed")

	// The later lists wait for the recorder together. The last one lacks "new", which moved in the one before, and "short",
	// which only that one has.
	r.Set(nil)
	r.Grow("three", "main", one)
	list()
	if got := <-s.did; got != "read" {
		t.Fatalf("the recorder made the call %q, want a read", got)
	}
	list()
	r.Grow("short", "short")
	r.Grow("newer", "new")
	list()
	for _, name := range []string{"new", "short"} {
		if err := home.DeleteRef(t.Context(), name, r.AtHome(name).Generation); err != nil {
			t.Fatal(err)
		}
	}
	list()
	s.read <- errors.New("the database is away")
	recorded("add", "end")
	tips("pushed", "new", "short")
}
