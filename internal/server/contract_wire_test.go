package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/gitpack"
)

func TestErrorStatusAndCodePerRouteFamily(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	e.want(e.claim("ws2", 2, repoText), 200, "")
	node, read, op, merge := e.nodeGrant("ws1", 1), e.readGrant(repoText), e.operator(), e.MergeGrant(t, repoText)
	missing := strings.Repeat("0", 40)
	escaped := url.PathEscape(repoText)
	cases := []struct {
		family, name, method, path, token string
		body                              any
		status                            int
		code                              api.Code
	}{
		{"refs", "unknown ref", "GET", "/v1/vcs/refs/nosuch", node, nil, 404, api.CodeNotFound},
		{"refs", "ref body without a commit", "PUT", "/v1/vcs/refs/x", node, map[string]any{}, 400, api.CodeObjectInvalid},
		{"refs", "merge grant outside its refs", "PUT", "/v1/vcs/refs/x", e.Mint(t, e.Operator, grantMergeOn("dev")), map[string]any{"expect": 0, "commit": commitA}, 403, api.CodeRepoForbidden},
		{"objects", "unknown object", "GET", "/v1/vcs/objects/" + missing, read, nil, 404, api.CodeNotFound},
		{"objects", "name that is no hash", "GET", "/v1/vcs/objects/zz", read, nil, 400, api.CodeObjectInvalid},
		{"objects", "unknown commit", "GET", "/v1/vcs/commits/" + missing, read, nil, 404, api.CodeNotFound},
		{"blobs", "unknown blob", "GET", "/v1/vcs/blobs/" + missing, read, nil, 404, api.CodeNotFound},
		{"blobs", "has with a body that is no list", "POST", "/v1/vcs/objects/has", read, "x", 400, api.CodeInvalidBody},
		{"ops", "unknown op", "GET", "/v1/vcs/ops/views/" + strings.Repeat("a", 16), node, nil, 404, api.CodeNotFound},
		{"ops", "op of no known kind", "GET", "/v1/vcs/ops/view/" + strings.Repeat("a", 16), node, nil, 400, api.CodeObjectInvalid},
		{"layers", "unknown layer", "GET", "/v1/vcs/layers/" + strings.Repeat("0", 64), read, nil, 404, api.CodeNotFound},
		{"lands", "land body that names no ref", "POST", "/v1/repos/" + escaped + "/lands", merge, map[string]any{}, 400, api.CodeInvalidBody},
		{"lands", "ack of an unknown id", "DELETE", "/v1/repos/" + escaped + "/lands/unknown-land-1", merge, nil, 404, api.CodeNotFound},
		{"lands", "land on the path of another repository", "POST", "/v1/repos/" + url.PathEscape("gh:acme/other") + "/lands", merge, map[string]any{}, 403, api.CodeRepoForbidden},
		{"files", "file of an unknown commit", "GET", "/v1/repos/" + escaped + "/files/" + missing + "/a", read, nil, 404, api.CodeNotFound},
		{"repos", "unknown repository", "GET", "/v1/repos/nosuchrepo", op, nil, 404, api.CodeNotFound},
		{"repos", "create without a name", "POST", "/v1/repos", op, map[string]any{"owner": "o"}, 400, api.CodeInvalidBody},
		{"repos", "delete of an unknown path", "DELETE", "/v1/repos/nosuchrepo", op, nil, 404, api.CodeNotFound},
		{"workspaces", "claim without an epoch", "PUT", "/v1/workspaces/ws9/claim", op, map[string]any{"owner": "o", "repo": repoText}, 400, api.CodeInvalidBody},
		{"workspaces", "stale epoch write", "PUT", "/v1/vcs/refs/x", e.nodeGrant("ws2", 1), map[string]any{"expect": 0, "commit": commitA}, 409, api.CodeClaimLost},
		{"tokens", "revoke of an unknown id", "DELETE", "/v1/tokens/nosuchid", op, nil, 404, api.CodeNotFound},
		{"events", "cursor that is no cursor", "GET", "/v1/events?cursor=%25%25", op, nil, 400, api.CodeInvalidBody},
		{"subscriptions", "subscription of no url", "POST", "/v1/subscriptions", op, map[string]any{}, 400, api.CodeInvalidBody},
		{"router", "unknown path", "GET", "/v1/vcs/no-such-route", node, nil, 404, api.CodeNotFound},
		{"router", "method that no route serves", "DELETE", "/v1/vcs/commits/" + missing, node, nil, 405, api.CodeMethodNotAllowed},
	}
	for _, c := range cases {
		t.Run(c.family+": "+c.name, func(t *testing.T) {
			got := e.call(c.method, c.path, c.token, c.body)
			if got.status != c.status || got.code != string(c.code) {
				t.Errorf("answered %d %q %v, want %d %q", got.status, got.code, got.body, c.status, c.code)
			}
			if got.code != "" && api.Code(got.code).Status() != got.status {
				t.Errorf("status %d does not match the status of code %s", got.status, got.code)
			}
		})
	}
}

func TestGitRoutesChallengeAnUnauthenticatedCaller(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	resp, err := http.Get(e.url + "/git/" + repoText + "/info/refs?service=git-upload-pack")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic") {
		t.Errorf("git info/refs without a grant answered %d with challenge %q, want 401 and a Basic challenge", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
}

func grantMergeOn(ref string) grant.Claims {
	return grant.Claims{Scope: grant.ScopeMerge, Repo: repoText, Refs: []string{ref}}
}

func TestImportAndUploadLimitsAnswerTheirCodes(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	ctx := context.Background()
	big := bytes.Repeat([]byte("x"), gitpack.MaxObjectBytes+1)
	pack, idx, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: big}})
	sum := sha256.Sum256(pack)
	imp := e.Client(e.importGrant(repoText))
	refuses(t, imp.ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack), client.ErrObjectTooLarge, 413)
	shas := make([]string, 4097)
	for i := range shas {
		shas[i] = fmt.Sprintf("%040x", i)
	}
	_, err := imp.Has(ctx, shas)
	refuses(t, err, client.ErrObjectTooLarge, 413)
	if _, err := imp.Has(ctx, shas[:4096]); err != nil {
		t.Errorf("a has call of 4096 names failed: %v", err)
	}
	_, err = e.Client(e.nodeGrant("ws1", 1)).Blobs(ctx, shas)
	refuses(t, err, client.ErrObjectTooLarge, 413)
}

func TestDivergesLandIDKeepsATombstoneForSevenDaysThenExpires(t *testing.T) {
	t.Parallel()
	t.Skip("DIVERGES: the owner decision is a full result until the ack, then a done tombstone for 7 days, then an operation expired error, and the ID is never reusable. The service keeps the full result for 30 days or until the ack and answers 410 vcs_land_acknowledged after it. The spec text is pending.")
}

func TestGapLargeBlobDownloadFailureAfterTheStatus(t *testing.T) {
	t.Parallel()
	t.Skip("GAP: the spec says a failure after the status ends the connection short of the length. testserver.Faults reaches only Get and GetRange of the bucket, and the stream of a large blob does not read through them, so no black-box test can break the stream after its first byte.")
}
