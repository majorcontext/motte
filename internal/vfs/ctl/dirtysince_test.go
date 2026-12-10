package ctl

import (
	"context"
	"sync/atomic"
	"testing"
)

type ftok struct {
	s string
	n int64
}

func (t ftok) String(string) string { return t.s }
func (t ftok) UpperEntries() int64  { return t.n }

type fworkspace struct {
	Workspace
	tok   ftok
	dirty atomic.Int64
}

func (w *fworkspace) BaseTree() string { return "base" }

func (w *fworkspace) Token([]string) (Token, error) { return w.tok, nil }

func (w *fworkspace) Dirty(context.Context, []string) ([]DirtyEntry, Token, error) {
	w.dirty.Add(1)
	return []DirtyEntry{{Path: "a"}}, w.tok, nil
}

func TestDirtyWithTheCurrentSinceAnswersUnchangedWithoutTheSetAndOtherwiseTheSetWithTheCount(t *testing.T) {
	t.Parallel()
	w := &fworkspace{tok: ftok{"b:1", 7}}
	s := &Server{Workspace: w}
	got, _ := s.dirty(t.Context(), request{Op: "dirty", Since: "b:1"}).(dirtyAnswer)
	if !got.Unchanged || len(got.Entries) != 0 || got.Entries == nil || w.dirty.Load() != 0 || got.UpperEntries == nil || *got.UpperEntries != 7 {
		t.Errorf("same since: %+v after %d dirty calls, want unchanged with no entries and the count", got, w.dirty.Load())
	}
	for _, since := range []string{"", "b:0"} {
		got, _ = s.dirty(t.Context(), request{Op: "dirty", Since: since}).(dirtyAnswer)
		if got.Unchanged || len(got.Entries) != 1 || got.Token != "b:1" {
			t.Errorf("since %q: %+v, want the dirty set", since, got)
		}
	}
	if f, ok := s.dirty(t.Context(), request{Op: "dirty", Since: string(make([]byte, 257))}).(failure); !ok || f.Code != CodeInvalidRequest {
		t.Errorf("a since of 257 bytes answered %+v, want invalid_request", f)
	}
}
