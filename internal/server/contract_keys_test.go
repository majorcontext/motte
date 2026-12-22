package server_test

import (
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

func failsWith(t *testing.T, err error, status int, code api.Code) {
	t.Helper()
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Status != status || ce.Code != code {
		t.Fatalf("error = %v, want status %d code %s", err, status, code)
	}
}

func keyRequest(t *testing.T, pub *signing.Private, scopes []string, repos ...string) api.CreateKeyRequest {
	t.Helper()
	return api.CreateKeyRequest{Principal: "dev@example.test", PublicKey: base64.StdEncoding.EncodeToString(pub.Public().Raw()), Class: "file", Scopes: scopes, Repos: repos}
}

func TestKeyRoutesRegisterAndRevokeAtOnce(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	op, ctx := r.Client(r.OperatorToken()), t.Context()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	failsWith(t, func() error {
		_, err := r.Client(r.WriteGrant(t, r.Text)).CreateKey(ctx, keyRequest(t, priv, []string{"write"}, r.Text))
		return err
	}(), 403, api.CodeRepoForbidden)
	for _, scope := range []string{"operator", "merge", "node", "import", "land", ""} {
		_, err := op.CreateKey(ctx, keyRequest(t, priv, []string{"write", scope}, r.Text))
		failsWith(t, err, 400, api.CodeInvalidBody)
	}
	for name, mutate := range map[string]func(*api.CreateKeyRequest){
		"class agent":         func(q *api.CreateKeyRequest) { q.Class = "agent" },
		"unknown class":       func(q *api.CreateKeyRequest) { q.Class = "hsm" },
		"empty scopes":        func(q *api.CreateKeyRequest) { q.Scopes = []string{} },
		"malformed key":       func(q *api.CreateKeyRequest) { q.PublicKey = "!!not base64!!" },
		"wrong size key":      func(q *api.CreateKeyRequest) { q.PublicKey = base64.StdEncoding.EncodeToString(make([]byte, 10)) },
		"no principal":        func(q *api.CreateKeyRequest) { q.Principal = "" },
		"malformed repo text": func(q *api.CreateKeyRequest) { q.Repos = []string{"no-colon"} },
	} {
		q := keyRequest(t, priv, []string{"write"}, r.Text)
		mutate(&q)
		_, err := op.CreateKey(ctx, q)
		if err == nil {
			t.Errorf("%s: registered, want 400", name)
			continue
		}
		failsWith(t, err, 400, api.CodeInvalidBody)
	}
	admin, err := op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "root@example.test", Scope: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	devPriv, _ := r.device(meta.KeyFile, "other@example.test", r.Text)
	for name, c := range map[string]*client.Client{"per-user admin token": r.Client(admin.Token), "device key grant": r.Client(keyGrant(t, devPriv, "dk_", "read", r.Text))} {
		_, err := c.CreateKey(ctx, keyRequest(t, priv, []string{"write"}, r.Text))
		failsWith(t, err, 401, api.CodeUnauthorized)
		_, err = c.Keys(ctx)
		failsWith(t, err, 401, api.CodeUnauthorized)
		_, _, err = c.Audit(ctx, api.AuditFilter{}, "", 0)
		if err == nil {
			t.Errorf("%s read the audit trail", name)
		}
		failsWith(t, err, 401, api.CodeUnauthorized)
	}
	if keys, err := op.Keys(ctx); err != nil || len(keys) != 1 {
		t.Fatalf("keys after the refused adds = %+v, %v, want only the test device", keys, err)
	}
	got, err := op.CreateKey(ctx, keyRequest(t, priv, []string{"read", "write"}, r.Text))
	if err != nil || got.Kid != signing.KeyID("dk_", priv.Public()) || got.Key.Kid != got.Kid || got.Key.Class != "file" || got.Key.Principal != "dev@example.test" || !slices.Equal(got.Key.Repos, []string{r.Text}) {
		t.Fatalf("created %+v, %v, want the kid derived from the key", got, err)
	}
	_, err = op.CreateKey(ctx, keyRequest(t, priv, []string{"read"}, r.Text))
	failsWith(t, err, 409, api.CodeGenerationConflict)
	if status := r.advertise(keyGrant(t, priv, "dk_", "write", r.Text)); status != 200 {
		t.Errorf("a push with the new key = %d, want 200 at once, with no wait for a reload", status)
	}
	for _, unknown := range []string{"dk_00000000000000000000000000000000", "ak_typo", "ak_0000000000000000000000000000000G"} {
		failsWith(t, op.RevokeKey(ctx, unknown), 404, api.CodeNotFound)
	}
	if err := op.RevokeKey(ctx, got.Kid); err != nil {
		t.Fatal(err)
	}
	if status := r.advertise(keyGrant(t, priv, "dk_", "write", r.Text)); status != 401 {
		t.Errorf("a push with the revoked key = %d, want 401 at once", status)
	}
	keys, err := op.Keys(ctx)
	if err != nil || len(keys) != 2 || keys[1].Kid != got.Kid || keys[1].RevokedAt == "" || keys[0].RevokedAt != "" {
		t.Errorf("keys = %+v, %v, want the revoked key listed with its time", keys, err)
	}
	if err := op.RevokeKey(ctx, "ak_00000000000000000000000000000000"); err != nil {
		t.Errorf("revoke of an agent key that no device registered = %v, want it recorded", err)
	}
	rows, _, err := r.store.Audit(ctx, meta.AuditFilter{Principal: r.Operator.Kid}, "", 10)
	if err != nil || len(rows) != 3 || rows[0].Route != "key-revoke" || rows[1].Route != "key-revoke" || rows[2].Route != "key-add" || rows[2].Ref != got.Kid || rows[2].Actor.Principal != r.Operator.Kid {
		t.Errorf("audit = %+v, %v, want an add and two revokes by the operator key", rows, err)
	}
}

func TestAuditRouteFiltersAndPages(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	ctx, op := t.Context(), r.Client(r.OperatorToken())
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i, e := range []meta.AuditEntry{
		{Repo: "native:a", Actor: meta.Actor{Principal: "a@b", Device: "dk_1"}},
		{Repo: "native:b", Actor: meta.Actor{Principal: "c@d", Device: "dk_2", Agent: "ak_1", Label: "bot", Class: meta.KeyFile}},
		{Repo: "native:a", Actor: meta.Actor{Principal: "a@b", Device: "dk_1"}},
	} {
		e.ID, e.At, e.Route, e.Ref, e.Result = "au_"+string(rune('a'+i)), base.Add(time.Duration(i)*time.Minute), "ref", "main", "updated"
		if err := r.store.AppendAudit(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(f api.AuditFilter, limit int) []string {
		rows, _, err := op.Audit(ctx, f, "", limit)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, row := range rows {
			out = append(out, row.ID)
		}
		return out
	}
	for _, c := range []struct {
		f    api.AuditFilter
		want []string
	}{
		{api.AuditFilter{}, []string{"au_c", "au_b", "au_a"}},
		{api.AuditFilter{Principal: "a@b"}, []string{"au_c", "au_a"}},
		{api.AuditFilter{Kid: "ak_1"}, []string{"au_b"}},
		{api.AuditFilter{Repo: "native:a"}, []string{"au_c", "au_a"}},
		{api.AuditFilter{Since: base.Add(time.Minute).Format(time.RFC3339)}, []string{"au_c", "au_b"}},
	} {
		if got := ids(c.f, 0); !slices.Equal(got, c.want) {
			t.Errorf("audit %+v = %v, want %v", c.f, got, c.want)
		}
	}
	first, next, err := op.Audit(ctx, api.AuditFilter{}, "", 2)
	second, end, err2 := op.Audit(ctx, api.AuditFilter{}, next, 2)
	if err != nil || err2 != nil || len(first) != 2 || next == "" || len(second) != 1 || second[0].ID != "au_a" || end != "" || first[1].Device != "dk_2" || first[1].Agent != "ak_1" || first[1].Label != "bot" || first[1].Class != "file" {
		t.Errorf("pages = %+v %q, %+v %q (%v, %v), want two entries then the last", first, next, second, end, err, err2)
	}
	_, _, err = op.Audit(ctx, api.AuditFilter{Since: "yesterday"}, "", 0)
	failsWith(t, err, 400, api.CodeInvalidBody)
	_, _, err = op.Audit(ctx, api.AuditFilter{}, "nope", 0)
	failsWith(t, err, 400, api.CodeInvalidBody)
	for _, limit := range []string{"-1", "0", "x"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, r.URL+"/v1/audit?limit="+limit, nil)
		req.Header.Set("Authorization", "Bearer "+r.OperatorToken())
		resp, err := r.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Errorf("limit=%s answered %d, want 400", limit, resp.StatusCode)
		}
	}
	_, _, err = r.Client(r.WriteGrant(t, r.Text)).Audit(ctx, api.AuditFilter{}, "", 0)
	failsWith(t, err, 403, api.CodeRepoForbidden)
}

func TestUserTokenLivesADayAtMostAndItsPushIsAudited(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	op, ctx := r.Client(r.OperatorToken()), t.Context()
	req := api.CreateUserTokenRequest{Principal: "dev@example.test", Scope: "read", Repos: []string{r.Text}}
	for _, ttl := range []int64{86401, -1} {
		req.TTLSeconds = ttl
		_, err := op.CreateUserToken(ctx, req)
		failsWith(t, err, 400, api.CodeInvalidBody)
	}
	for _, ttl := range []int64{0, 86400} {
		req.TTLSeconds = ttl
		out, err := op.CreateUserToken(ctx, req)
		exp, perr := time.Parse(time.RFC3339, out.UserToken.ExpiresAt)
		if err != nil || perr != nil || time.Until(exp) < 23*time.Hour || time.Until(exp) > 24*time.Hour+time.Minute {
			t.Errorf("ttl %d gave %+v, %v, want an expiry about a day away", ttl, out.UserToken, err)
		}
	}
	req.Scope = "write"
	out, err := op.CreateUserToken(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	r.header = http.Header{"X-Request-Id": {"chosen-by-the-caller"}}
	status, body := r.push(out.Token, "by-token")
	if rows := r.audit(req.Principal); status != 200 || len(rows) != 1 || rows[0].Ref != "by-token" || rows[0].Actor != (meta.Actor{Principal: req.Principal}) || rows[0].RequestID != "" {
		t.Errorf("a push with a per-user token = %d %q with the audit %+v, want one row of its principal alone", status, body, rows)
	}
}

func TestMergeGrantOnBehalfIsAuditedWithItsLand(t *testing.T) {
	eachBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		c1 := o.commit(map[string]string{"f": "1"}, "", "one", l.root)
		o.upload(t, l.env, l.repo)
		who := &grant.OnBehalf{Principal: "dev@example.test", Device: "dk_0123", Agent: "ak_4567", Label: "box 7"}
		tok := l.Mint(t, l.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: l.repo, Refs: []string{"main"}, OnBehalf: who})
		if _, err := l.land(l.Client(tok, client.WithBudget(0)), "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		plain := l.Mint(t, l.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: l.repo, Refs: []string{"other"}})
		if _, err := l.Client(plain).SwapRef(t.Context(), "other", 0, c1); err != nil {
			t.Fatal(err)
		}
		put := l.Client(l.Mint(t, l.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: l.repo, Refs: []string{"viaput"}, OnBehalf: who}))
		created, err := put.SwapRef(t.Context(), "viaput", 0, c1)
		if err != nil {
			t.Fatal(err)
		}
		if err := put.DeleteRef(t.Context(), "viaput", created.Generation); err != nil {
			t.Fatal(err)
		}
		rows, _, err := l.Meta.Audit(t.Context(), meta.AuditFilter{Principal: who.Principal}, "", 10)
		if err != nil || len(rows) != 3 {
			t.Fatalf("audit = %+v, %v, want one row for the land and one each for the creation and the deletion of a ref", rows, err)
		}
		for _, row := range rows {
			if row.Actor.Device != who.Device || row.Actor.Agent != who.Agent || row.Actor.Label != who.Label || row.Repo != l.repo {
				t.Errorf("row = %+v, want the device, agent and label of the grant", row)
			}
		}
		if rows[0].Route != "ref" || rows[0].Ref != "viaput" || rows[0].Result != "deleted" || rows[1].Result != "created" || rows[2].Route != "land" || rows[2].Ref != "main" {
			t.Errorf("rows = %+v, want the delete, the creation and the land, newest first", rows)
		}
	})
}
