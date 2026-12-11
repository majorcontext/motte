package ctl

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
)

type fakeSmall struct {
	got api.CommitSmallRequest
	err error
}

func (f *fakeSmall) CommitSmall(_ context.Context, req api.CommitSmallRequest) (api.CommitSmallReceipt, error) {
	f.got = req
	if f.err != nil {
		return api.CommitSmallReceipt{}, f.err
	}
	return api.CommitSmallReceipt{ID: req.ID, Generation: req.ExpectGeneration + 1, Heads: req.Heads}, nil
}

func smallB64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestCommitSmallBuildsOneBodyOfObjectsThenOpsAndAnswersTheNewHeads(t *testing.T) {
	t.Parallel()
	s, f := &Server{}, &fakeSmall{}
	ans := s.commitSmall(t.Context(), f, request{Op: "commitsmall", ID: "op1", Expect: 4, Heads: []string{"h"},
		Objects: []api.Object{{Type: "blob", Data: smallB64("abc")}},
		Ops:     []smallOp{{Type: "views", SHA: "v", Data: smallB64("VV")}, {Type: "operations", SHA: "h", Data: smallB64("OPOP")}}})
	if got, ok := ans.(opHeadsAnswer); !ok || got.Gen != 5 || len(got.Heads) != 1 || got.Heads[0] != "h" {
		t.Fatalf("answer = %#v, want generation 5 and head h", ans)
	}
	sum := sha256.Sum256([]byte("abcVVOPOP"))
	want := []api.CommitSmallItem{
		{Scope: "repo", Kind: "git", ID: gitpack.Hash(gitpack.Blob, []byte("abc")).String(), Type: "blob", Offset: 0, Length: 3},
		{Scope: "workspace", Kind: "views", ID: "v", Offset: 3, Length: 2},
		{Scope: "workspace", Kind: "operations", ID: "h", Offset: 5, Length: 4},
	}
	if f.got.Body != smallB64("abcVVOPOP") || f.got.Digest != hex.EncodeToString(sum[:]) || f.got.ExpectGeneration != 4 || f.got.ID != "op1" {
		t.Errorf("request = %+v", f.got)
	}
	if len(f.got.Items) != 3 || f.got.Items[0] != want[0] || f.got.Items[1] != want[1] || f.got.Items[2] != want[2] {
		t.Errorf("items = %+v, want %+v", f.got.Items, want)
	}
}

func TestCommitSmallRefusesAnOperationThatDoesNotFitWithoutCallingTheStore(t *testing.T) {
	t.Parallel()
	s, f := &Server{}, &fakeSmall{}
	big := request{Op: "commitsmall", ID: "x", Heads: []string{"h"}, Ops: []smallOp{{Type: "operations", SHA: "h", Data: smallB64(strings.Repeat("x", smallMaxBody+1))}}}
	if ans, ok := s.commitSmall(t.Context(), f, big).(failure); !ok || ans.Code != CodeObjectTooLarge {
		t.Errorf("a body over the bound = %#v, want %s", ans, CodeObjectTooLarge)
	}
	many := request{Op: "commitsmall", ID: "x", Heads: []string{"h"}}
	for range smallMaxItems + 1 {
		many.Objects = append(many.Objects, api.Object{Type: "blob", Data: smallB64("a")})
	}
	if ans, ok := s.commitSmall(t.Context(), f, many).(failure); !ok || ans.Code != CodeObjectTooLarge {
		t.Errorf("129 items = %#v, want %s", ans, CodeObjectTooLarge)
	}
	if f.got.ID != "" {
		t.Error("the store was called")
	}
}

func TestCommitSmallMapsAServerWithTheSwitchOffToUnknownOpAndStoreErrorsToTheirCodes(t *testing.T) {
	t.Parallel()
	s, f := &Server{}, &fakeSmall{err: &client.Error{Status: http.StatusNotFound}}
	rq := request{Op: "commitsmall", ID: "x", Heads: []string{"h"}, Ops: []smallOp{{Type: "operations", SHA: "h", Data: smallB64("o")}}}
	if ans, ok := s.commitSmall(t.Context(), f, rq).(failure); !ok || ans.Code != CodeUnknownOp {
		t.Errorf("a route that is not served = %#v, want unknown_op", ans)
	}
	f.err = &client.Error{Status: http.StatusNotFound, Code: api.CodeNotFound}
	if ans, ok := s.commitSmall(t.Context(), f, rq).(failure); !ok || ans.Code != CodeUnknownOp {
		t.Errorf("a route that answers vcs_not_found = %#v, want unknown_op", ans)
	}
	f.err = &client.Error{Status: http.StatusServiceUnavailable, Code: api.CodeSmallFull, Message: "full"}
	if ans, ok := s.commitSmall(t.Context(), f, rq).(failure); !ok || ans.Code != Code(api.CodeSmallFull) {
		t.Errorf("a full store = %#v, want %s", ans, api.CodeSmallFull)
	}
	f.err = errors.New("down")
	if ans, ok := s.commitSmall(t.Context(), f, rq).(failure); !ok || ans.Code != CodeStoreUnavailable {
		t.Errorf("a failed call = %#v, want store_unavailable", ans)
	}
}
