package server_test

import (
	"net/http"
	"testing"

	"go.majorcontext.com/motte/api"
)

func contractHistoryMarkMovesForwardUnderTheEpoch(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	var o objSet
	one := o.commit(map[string]string{"a": "1\n"}, "", "one")
	two := o.commit(map[string]string{"a": "2\n"}, "", "two", one)
	side := o.commit(map[string]string{"b": "1\n"}, "", "side")
	o.upload(t, e, e.repoName())
	imp := e.importGrant(e.repoName())
	put := func(commit, expect string, epoch int64) reply {
		return e.call(http.MethodPut, "/v1/vcs/history-mark", imp, map[string]any{"commit": commit, "expect_commit": expect, "expect_epoch": epoch})
	}
	mark := func(commit string, epoch float64) {
		t.Helper()
		r := e.call(http.MethodGet, "/v1/vcs/history-mark", imp, nil)
		if e.want(r, 200, ""); r.body["commit"] != commit || r.body["epoch"] != epoch {
			t.Fatalf("history mark = %v, want %s at epoch %v", r.body, commit, epoch)
		}
	}
	mark("", 0)
	e.want(e.call(http.MethodGet, "/v1/vcs/history-mark", e.readGrant(e.repoName()), nil), 403, string(api.CodeRepoForbidden))
	e.want(put("ABC", "", 0), 400, string(api.CodeInvalidBody))
	e.want(put(commitA, "", 0), 404, string(api.CodeNotFound))
	e.want(put(one, "", 0), 200, "")
	e.want(put(two, "", 0), 409, string(api.CodeGenerationConflict))
	e.want(put(side, one, 0), 409, string(api.CodeNotFastForward))
	e.want(put(two, one, 1), 409, string(api.CodeGenerationConflict))
	e.want(put(two, one, 0), 200, "")
	mark(two, 0)
	if err := e.Meta.InvalidateHistoryMarks(t.Context(), e.repoName()); err != nil {
		t.Fatal(err)
	}
	r := put(two, two, 0)
	if e.want(r, 409, string(api.CodeGenerationConflict)); r.body["error"].(map[string]any)["details"].(map[string]any)["mark"].(map[string]any)["epoch"] != float64(1) {
		t.Fatalf("a stale epoch answered %v, want the stored mark at epoch 1", r.body)
	}
	e.want(put(two, "", 1), 200, "")
	mark(two, 1)
}
