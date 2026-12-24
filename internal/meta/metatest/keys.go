package metatest

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var keyCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a key is stored once and listed with the revoked", keyStored},
	{"revoke keeps the first time, records an unknown agent key and refuses another unknown kid", keyRevoke},
	{"audit entries filter by principal, key, repo and time", auditFilters},
	{"audit pages are stable and newest first", auditPages},
	{"a ref update with an actor writes one audit entry and a lost one writes none", auditRefUpdate},
	{"a merge write with an actor writes one audit entry and a lost one writes none", auditMergeWrite},
	{"a merge delete with an actor writes one audit entry and a lost one writes none", auditMergeDelete},
	{"a key add, a new repository list and a key revoke write one audit entry each and a refused one writes none", auditKeyChanges},
	{"a land that an actor asked for keeps the actor in the queue and writes one audit entry when it lands", auditLand},
}

const unseenAgent = "ak_00000000000000000000000000000009"

func keyStored(t *testing.T, s meta.Store) {
	want := meta.Key{Kid: "dk_1", Principal: "dev@example.test", Public: []byte{1, 2, 3}, Class: meta.KeyEnclave, Scopes: []string{"read", "write"}, Repos: []string{"native:repo_A"}}
	ok(t, s.CreateKey(ctx, want, meta.Actor{}))
	is(t, s.CreateKey(ctx, meta.Key{Kid: "dk_1", Principal: "x", Class: meta.KeyFile}, meta.Actor{}), meta.ErrExists)
	ok(t, s.CreateKey(ctx, meta.Key{Kid: "dk_2", Principal: "dev@example.test", Public: []byte{4}, Class: meta.KeyServer, Scopes: []string{"read"}, Repos: []string{"native:repo_B"}}, meta.Actor{}))
	ok(t, s.RevokeKey(ctx, "dk_2", meta.Actor{}))
	got, err := s.Keys(ctx)
	ok(t, err)
	if len(got) != 2 || got[0].CreatedAt.IsZero() || !got[0].RevokedAt.IsZero() || got[1].RevokedAt.IsZero() || got[1].Kid != "dk_2" {
		t.Fatalf("keys = %+v, want dk_1 then revoked dk_2", got)
	}
	got[0].CreatedAt = time.Time{}
	if !reflect.DeepEqual(got[0], want) {
		t.Errorf("read = %+v, want %+v", got[0], want)
	}
}

func keyRevoke(t *testing.T, s meta.Store) {
	ok(t, s.CreateKey(ctx, meta.Key{Kid: "dk_1", Principal: "a@b", Public: []byte{1}, Class: meta.KeyFile}, meta.Actor{}))
	ok(t, s.RevokeKey(ctx, "dk_1", meta.Actor{}))
	first, err := s.Keys(ctx)
	ok(t, err)
	ok(t, s.RevokeKey(ctx, "dk_1", meta.Actor{}))
	ok(t, s.RevokeKey(ctx, unseenAgent, meta.Actor{}))
	ok(t, s.RevokeKey(ctx, unseenAgent, meta.Actor{}))
	is(t, s.RevokeKey(ctx, "ak_9", meta.Actor{}), meta.ErrNotFound)
	again, err := s.Keys(ctx)
	ok(t, err)
	if len(again) != 2 || first[0].RevokedAt.IsZero() || !again[0].RevokedAt.Equal(first[0].RevokedAt) {
		t.Fatalf("revoked at %v then %+v, want one fixed time and an agent row", first, again)
	}
	if a := again[1]; a.Kid != unseenAgent || a.Class != meta.KeyAgent || a.RevokedAt.IsZero() || len(a.Public) != 0 || a.Principal != "" {
		t.Errorf("unknown agent key = %+v, want a revoked agent row with no key", a)
	}
	is(t, s.RevokeKey(ctx, "dk_none", meta.Actor{}), meta.ErrNotFound)
	is(t, s.CreateKey(ctx, meta.Key{Kid: unseenAgent, Principal: "a@b", Class: meta.KeyAgent}, meta.Actor{}), meta.ErrExists)
}

func auditSeed(t *testing.T, s meta.Store) time.Time {
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	for i, e := range []meta.AuditEntry{
		{Repo: "r1", Actor: meta.Actor{Principal: "a@b", Device: "dk_1"}},
		{Repo: "r2", Actor: meta.Actor{Principal: "a@b", Device: "dk_1", Agent: "ak_1", Label: "bot", Class: meta.KeyAgent}},
		{Repo: "r1", Actor: meta.Actor{Principal: "c@d", Device: "dk_2"}},
	} {
		e.ID, e.At, e.Route, e.Ref, e.Result, e.RequestID = fmt.Sprintf("au_%d", i), base.Add(time.Duration(i)*time.Minute), "ref", "main", "updated", "req"
		ok(t, s.AppendAudit(ctx, e))
	}
	return base
}

func auditIDs(t *testing.T, s meta.Store, f meta.AuditFilter) []string {
	t.Helper()
	got, _, err := s.Audit(ctx, f, "", 10)
	ok(t, err)
	var ids []string
	for _, e := range got {
		ids = append(ids, e.ID)
	}
	return ids
}

func auditFilters(t *testing.T, s meta.Store) {
	base := auditSeed(t, s)
	is(t, s.AppendAudit(ctx, meta.AuditEntry{ID: "au_0", At: base}), meta.ErrExists)
	for _, c := range []struct {
		f    meta.AuditFilter
		want []string
	}{
		{meta.AuditFilter{}, []string{"au_2", "au_1", "au_0"}},
		{meta.AuditFilter{Principal: "a@b"}, []string{"au_1", "au_0"}},
		{meta.AuditFilter{Kid: "dk_1"}, []string{"au_1", "au_0"}},
		{meta.AuditFilter{Kid: "ak_1"}, []string{"au_1"}},
		{meta.AuditFilter{Repo: "r1"}, []string{"au_2", "au_0"}},
		{meta.AuditFilter{Since: base.Add(time.Minute)}, []string{"au_2", "au_1"}},
	} {
		if got := auditIDs(t, s, c.f); !reflect.DeepEqual(got, c.want) {
			t.Errorf("filter %+v = %v, want %v", c.f, got, c.want)
		}
	}
	got, _, err := s.Audit(ctx, meta.AuditFilter{Kid: "ak_1"}, "", 10)
	ok(t, err)
	want := meta.AuditEntry{ID: "au_1", At: base.Add(time.Minute), Route: "ref", Repo: "r2", Ref: "main", Result: "updated", RequestID: "req",
		Actor: meta.Actor{Principal: "a@b", Device: "dk_1", Agent: "ak_1", Label: "bot", Class: meta.KeyAgent}}
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Errorf("entry = %+v, want %+v", got, want)
	}
}

func auditPages(t *testing.T, s meta.Store) {
	base := auditSeed(t, s)
	ok(t, s.AppendAudit(ctx, meta.AuditEntry{ID: "au_x", At: base.Add(2 * time.Minute)}))
	var ids []string
	cursor := ""
	for {
		page, next, err := s.Audit(ctx, meta.AuditFilter{}, cursor, 2)
		ok(t, err)
		for _, e := range page {
			ids = append(ids, e.ID)
		}
		if cursor == "" {
			ok(t, s.AppendAudit(ctx, meta.AuditEntry{ID: "au_new", At: base.Add(time.Hour)}))
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if want := []string{"au_x", "au_2", "au_1", "au_0"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("pages = %v, want %v", ids, want)
	}
	_, _, err := s.Audit(ctx, meta.AuditFilter{}, "nope", 2)
	is(t, err, meta.ErrBadCursor)
}

func auditRefUpdate(t *testing.T, s meta.Store) {
	actor := &meta.Actor{Principal: "a@b", Device: "dk_1", Class: meta.KeyEnclave, RequestID: "req-1"}
	_, err := s.UpdateRef(ctx, repoText, "x", "", commitA, meta.WriterWrite, actor)
	ok(t, err)
	_, err = s.UpdateRef(ctx, repoText, "x", commitB, commitA, meta.WriterWrite, actor)
	var lost *meta.RefConflict
	if !errors.As(err, &lost) {
		t.Fatalf("lost update = %v, want a ref conflict", err)
	}
	_, err = s.UpdateRef(ctx, repoText, "x", commitA, commitB, meta.WriterWrite, nil)
	ok(t, err)
	_, err = s.UpdateRef(ctx, repoText, "x", commitB, "", meta.WriterWrite, actor)
	ok(t, err)
	_, err = s.UpdateRefNumbered(ctx, repoText, "y", "", commitA, meta.WriterWrite, meta.Numbering{Shas: []string{commitA}}, actor)
	ok(t, err)
	got, _, err := s.Audit(ctx, meta.AuditFilter{Repo: repoText, Since: time.Now().Add(-time.Hour)}, "", 10)
	ok(t, err)
	if len(got) != 3 || got[0].Ref != "y" || got[0].Result != "created" {
		t.Fatalf("numbered audit = %+v, want one created entry for y first", got)
	}
	got = got[1:]
	stored := *actor
	stored.RequestID = ""
	if len(got) != 2 || got[0].Result != "deleted" || got[1].Result != "created" || got[1].Route != "ref" || got[1].Repo != repoText || got[1].Ref != "x" || got[1].Actor != stored || got[1].At.IsZero() || got[1].ID == "" || got[1].RequestID != "req-1" {
		t.Errorf("audit = %+v, want a created and a deleted entry of the actor and none for the lost or nil write", got)
	}
}

func auditMergeWrite(t *testing.T, s meta.Store) {
	actor := &meta.Actor{Principal: "a@b", Device: "dk_1", Agent: "ak_1", Label: "bot", Class: meta.KeyFile, RequestID: "req-2"}
	r, err := s.MergeRefNumbered(ctx, repoText, "m", 0, commitA, meta.WriterMerge, meta.Numbering{}, actor)
	ok(t, err)
	_, err = s.MergeRefNumbered(ctx, repoText, "m", r.Generation+100, commitB, meta.WriterMerge, meta.Numbering{}, actor)
	var lost *meta.RefConflict
	if !errors.As(err, &lost) {
		t.Fatalf("lost merge write = %v, want a ref conflict", err)
	}
	_, err = s.MergeRefNumbered(ctx, repoText, "m", r.Generation, commitB, meta.WriterWrite, meta.Numbering{}, actor)
	ok(t, err)
	events, err := s.Events(ctx, meta.Partition(repoText, "m"), 0, 10)
	if ok(t, err); len(events) != 2 || events[0].Kind != meta.WriterMerge || events[1].Kind != meta.WriterWrite {
		t.Errorf("events = %+v, want the kind of each write", events)
	}
	got, _, err := s.Audit(ctx, meta.AuditFilter{Repo: repoText, Kid: "ak_1"}, "", 10)
	ok(t, err)
	stored := *actor
	stored.RequestID = ""
	if len(got) != 2 || got[0].Result != "updated" || got[1].Result != "created" || got[1].Route != "ref" || got[1].Ref != "m" || got[1].Actor != stored || got[1].RequestID != "req-2" {
		t.Errorf("audit = %+v, want an updated and a created entry of the actor and none for the lost write", got)
	}
}

func auditLand(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	actor := &meta.Actor{Principal: "a@b", Device: "dk_1", Agent: "ak_1", Label: "bot", Class: meta.KeyEnclave, RequestID: "req-3"}
	for _, id := range []string{"a", "b", "c"} {
		_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: id, Repo: repoText, Ref: landRef, Base: commitA, Head: commitB, Kind: meta.WriterMerge, Actor: actor}, t0)
		ok(t, err)
	}
	lead(t, s, "o1")
	items, err := s.ClaimLands(ctx, repoText, landRef, "o1", t0, 10)
	ok(t, err)
	if len(items) != 3 || items[0].Actor == nil || *items[0].Actor != *actor {
		t.Fatalf("claimed %+v, want the actor on each item", items)
	}
	lost := landMove(commitB, commitC, "a")
	lost.Results[0].Actor = actor
	_, err = s.LandRef(ctx, lost, "o1", t0)
	var conflict *meta.RefConflict
	if !errors.As(err, &conflict) {
		t.Fatalf("lost land = %v, want a ref conflict", err)
	}
	move := landMove(commitA, commitB, "a", "b", "c")
	move.Results[0].Actor = actor
	move.Results[1].Actor = actor
	_, err = s.LandRef(ctx, move, "o1", t0)
	ok(t, err)
	got, _, err := s.Audit(ctx, meta.AuditFilter{Repo: repoText, Principal: "a@b"}, "", 10)
	ok(t, err)
	stored := *actor
	stored.RequestID = ""
	if len(got) != 1 || got[0].Route != "land" || got[0].Result != "landed" || got[0].Ref != landRef || got[0].Actor != stored || got[0].RequestID != "req-3" {
		t.Errorf("audit = %+v, want one land entry, for the item that landed with an actor, and none for the lost move", got)
	}
}

func auditMergeDelete(t *testing.T, s meta.Store) {
	actor := &meta.Actor{Principal: "a@b", Device: "dk_1", Agent: "ak_1", Class: meta.KeyFile, RequestID: "req-4"}
	r, err := s.MergeRefNumbered(ctx, repoText, "gone", 0, commitA, meta.WriterMerge, meta.Numbering{}, nil)
	ok(t, err)
	var lost *meta.RefConflict
	if err := s.MergeDeleteRef(ctx, repoText, "gone", r.Generation+100, meta.WriterMerge, actor); !errors.As(err, &lost) {
		t.Fatalf("lost delete = %v, want a ref conflict", err)
	}
	if got, _, err := s.Audit(ctx, meta.AuditFilter{Principal: "a@b"}, "", 10); err != nil || len(got) != 0 {
		t.Fatalf("audit after a lost delete = %+v, %v, want none", got, err)
	}
	ok(t, s.MergeDeleteRef(ctx, repoText, "gone", r.Generation, meta.WriterMerge, actor))
	got, _, err := s.Audit(ctx, meta.AuditFilter{Principal: "a@b"}, "", 10)
	ok(t, err)
	stored := *actor
	stored.RequestID = ""
	if len(got) != 1 || got[0].Route != "ref" || got[0].Result != "deleted" || got[0].Ref != "gone" || got[0].Actor != stored || got[0].RequestID != "req-4" {
		t.Errorf("audit = %+v, want one deleted entry of the actor", got)
	}
}

func auditKeyChanges(t *testing.T, s meta.Store) {
	op := meta.Actor{Principal: "op@x", RequestID: "req-5"}
	key := meta.Key{Kid: "dk_1", Principal: "a@b", Public: []byte{1}, Class: meta.KeyFile}
	ok(t, s.CreateKey(ctx, key, op))
	is(t, s.CreateKey(ctx, key, op), meta.ErrExists)
	is(t, s.RevokeKey(ctx, "dk_none", op), meta.ErrNotFound)
	server := meta.Key{Kid: "sk_1", Principal: "west", Public: []byte{2}, Class: meta.KeyServer, Scopes: []string{"read"}, Repos: []string{"native:a", "native:b"}}
	ok(t, s.CreateKey(ctx, server, op))
	ok(t, s.SetKeyRepos(ctx, "sk_1", []string{"native:c"}, op))
	keys, err := s.Keys(ctx)
	ok(t, err)
	if server.Repos = []string{"native:c"}; len(keys) != 2 || !slices.ContainsFunc(keys, func(k meta.Key) bool {
		k.CreatedAt = time.Time{}
		return reflect.DeepEqual(k, server)
	}) {
		t.Errorf("keys = %+v, want %+v with only its list changed", keys, server)
	}
	ok(t, s.RevokeKey(ctx, "sk_1", op))
	for _, kid := range []string{"dk_1", "sk_1", "sk_none"} {
		is(t, s.SetKeyRepos(ctx, kid, []string{"native:d"}, op), meta.ErrNotFound)
	}
	ok(t, s.RevokeKey(ctx, "dk_1", op))
	ok(t, s.RevokeKey(ctx, unseenAgent, op))
	got, _, err := s.Audit(ctx, meta.AuditFilter{Principal: "op@x"}, "", 10)
	ok(t, err)
	var seen []string
	for _, e := range got {
		seen = append(seen, e.Route+" "+e.Ref+" "+e.Result+" "+e.RequestID)
	}
	slices.Sort(seen)
	want := []string{"key-add dk_1 added req-5", "key-revoke " + unseenAgent + " revoked req-5", "key-revoke dk_1 revoked req-5",
		"key-add sk_1 added req-5", "key-repos sk_1 replaced req-5", "key-revoke sk_1 revoked req-5"}
	slices.Sort(want)
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("audit = %v, want %v", seen, want)
	}
}
