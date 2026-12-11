package ctl

import (
	"context"
	"encoding/json"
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

type relWorkspace struct {
	fworkspace
	got RelBase
}

func (w *relWorkspace) DirtyRel(_ context.Context, _ []string, _ func(Token) bool, rel RelBase) (RelDirty, error) {
	w.got = rel
	if rel.Match == nil {
		return RelDirty{Entries: []DirtyEntry{{Path: "a"}}, Token: w.tok}, nil
	}
	return RelDirty{Entries: []DirtyEntry{{Path: "r"}}, Token: w.tok, BaseTree: rel.Tree, MountTree: "mount"}, nil
}

func TestDirtyWithARelTokenAndATreeAnswersAgainstThatTreeAndOtherwiseAgainstTheMount(t *testing.T) {
	t.Parallel()
	w := &relWorkspace{fworkspace: fworkspace{tok: ftok{"b:1", 7}}}
	s := &Server{Workspace: w}
	tree := "0123456789abcdef0123456789abcdef01234567"
	got, _ := s.dirty(t.Context(), request{Op: "dirty", RelToken: bootID + ":x", RelTree: tree}).(dirtyAnswer)
	if got.BaseTree != tree || got.MountTree != "mount" || len(got.Entries) != 1 || got.Entries[0].Path != "r" {
		t.Errorf("rel answer %+v, want the tree %s and the mount tree", got, tree)
	}
	raw, _ := json.Marshal(got)
	var fields map[string]any
	_ = json.Unmarshal(raw, &fields)
	if fields["base_tree"] != tree || fields["mount_tree"] != "mount" {
		t.Errorf("wire answer %s, want base_tree %s and mount_tree", raw, tree)
	}
	if !w.got.Match(ftokBoot{bootID + ":x"}) || w.got.Match(ftokBoot{"other"}) {
		t.Errorf("the match does not compare the token text with rel_token")
	}
	for _, rq := range []request{{Op: "dirty", RelToken: "b:x"}, {Op: "dirty", RelToken: "b:x", RelTree: "short"}, {Op: "dirty", RelTree: tree}} {
		got, _ = s.dirty(t.Context(), rq).(dirtyAnswer)
		if got.BaseTree != "base" || got.MountTree != "" || got.Entries[0].Path != "a" || w.got.Match != nil {
			t.Errorf("%+v: %+v, want the whole set against the mount", rq, got)
		}
	}
}

type ftokBoot struct{ s string }

func (t ftokBoot) String(string) string { return t.s }
