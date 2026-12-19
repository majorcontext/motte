package metatest

import (
	"errors"
	"fmt"
	"reflect"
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
}

func keyStored(t *testing.T, s meta.Store) {
	want := meta.Key{Kid: "dk_1", Principal: "dev@example.test", Public: []byte{1, 2, 3}, Class: meta.KeyEnclave, Scopes: []string{"read", "write"}, Repos: []string{"native:repo_A"}}
	ok(t, s.CreateKey(ctx, want))
	is(t, s.CreateKey(ctx, meta.Key{Kid: "dk_1", Principal: "x", Class: meta.KeyFile}), meta.ErrExists)
	ok(t, s.CreateKey(ctx, meta.Key{Kid: "dk_2", Principal: "dev@example.test", Public: []byte{4}, Class: meta.KeyFile, Scopes: []string{"read"}, Repos: []string{"native:repo_B"}}))
	ok(t, s.RevokeKey(ctx, "dk_2"))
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
	ok(t, s.CreateKey(ctx, meta.Key{Kid: "dk_1", Principal: "a@b", Public: []byte{1}, Class: meta.KeyFile}))
	ok(t, s.RevokeKey(ctx, "dk_1"))
	first, err := s.Keys(ctx)
	ok(t, err)
	ok(t, s.RevokeKey(ctx, "dk_1"))
	ok(t, s.RevokeKey(ctx, "ak_9"))
	ok(t, s.RevokeKey(ctx, "ak_9"))
	again, err := s.Keys(ctx)
	ok(t, err)
	if len(again) != 2 || first[0].RevokedAt.IsZero() || !again[0].RevokedAt.Equal(first[0].RevokedAt) {
		t.Fatalf("revoked at %v then %+v, want one fixed time and an agent row", first, again)
	}
	if a := again[1]; a.Kid != "ak_9" || a.Class != meta.KeyAgent || a.RevokedAt.IsZero() || len(a.Public) != 0 || a.Principal != "" {
		t.Errorf("unknown agent key = %+v, want a revoked agent row with no key", a)
	}
	is(t, s.RevokeKey(ctx, "dk_none"), meta.ErrNotFound)
	is(t, s.CreateKey(ctx, meta.Key{Kid: "ak_9", Principal: "a@b", Class: meta.KeyAgent}), meta.ErrExists)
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
