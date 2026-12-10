package ctlhost

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

type source struct {
	commit gitpack.SHA
	pack   []byte
	err    error
	calls  int
}

func (s *source) HistoryPack(context.Context, gitpack.SHA, int, *gitpack.SHA, int64) (hist.Answer, error) {
	s.calls++
	if s.err != nil {
		return hist.Answer{}, s.err
	}
	return hist.Answer{Window: []gitpack.SHA{s.commit}, SinceFound: true, Complete: true, Packs: [][]byte{s.pack}}, nil
}

func newSource(err error) *source {
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("blob")}
	sha := gitpack.Hash(gitpack.Blob, blob.Data)
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 f\x00"), sha[:]...)}
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte("tree " + gitpack.Hash(gitpack.Tree, tree.Data).String() + "\n\nmsg\n")}
	pack, _, _ := gitpack.Build([]gitpack.Object{blob, tree, commit})
	return &source{commit: gitpack.Hash(gitpack.Commit, commit.Data), pack: pack, err: err}
}

func TestServeFetchesTheHistoryOfTheMountOnceForTheNodeAndAFailureLeavesTheMountAlone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d, err := hist.Open(t.TempDir(), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		src := newSource(nil)
		var stops []func()
		for range 2 {
			h := &Host{Srv: &ctl.Server{Store: &hostStore{source: src}}, Hist: d, Commit: src.commit}
			stops = append(stops, h.startHydrate())
			synctest.Wait()
		}
		if !d.Holds(src.commit) || src.calls != 1 {
			t.Errorf("held %v after %d requests for two workspaces, want held after 1", d.Holds(src.commit), src.calls)
		}
		for _, c := range []struct {
			err      error
			failures int64
			logged   bool
		}{{errors.New("reset"), 1, true}, {hist.ErrUnsupported, 0, false}} {
			failing := newSource(c.err)
			other, err := hist.Open(t.TempDir(), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			var logs bytes.Buffer
			h := &Host{Srv: &ctl.Server{Store: &hostStore{source: failing}}, Hist: other, Commit: failing.commit,
				Tel: tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}}
			stops = append(stops, h.startHydrate())
			synctest.Wait()
			if n := other.Stats.FetchFailures.Load(); n != c.failures || other.Bytes() != 0 || (logs.Len() != 0) != c.logged {
				t.Errorf("%v: fetch failures %d, bytes %d, log %q, want %d, 0 and logged %v", c.err, n, other.Bytes(), logs.String(), c.failures, c.logged)
			}
		}
		if (&Host{Srv: &ctl.Server{}, Hist: d}).startHydrate() != nil {
			t.Error("a host whose store has no history route started a hydrate")
		}
		for _, stop := range stops {
			stop()
		}
	})
}

type hostStore struct {
	store.Store
	*source
}
