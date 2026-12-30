package importer

import (
	"context"
	"strings"
	"testing"
)

func TestImportAndUpstreamRequireHTTPSAndARefName(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct{ remote, ref, want string }{
		{"file:///tmp/data", "main", "HTTPS"}, {"http://example.org/r", "main", "HTTPS"}, {"https:///path", "main", "HTTPS"}, {"-remote", "main", "HTTPS"}, {"https://example.org/r", "-name", "ref"}, {"https://example.org/r", "a:b", "ref"},
	} {
		st := &upstreamSink{}
		_, a := Import(ctx, st, tc.remote, tc.ref, 1)
		_, _, b := ImportHistory(ctx, st, tc.remote, tc.ref, t.Logf)
		_, c := RecordUpstream(ctx, st, tc.remote, tc.ref, noSHA)
		for i, err := range []error{a, b, c} {
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("call %d with %q %q = %v; want %s", i, tc.remote, tc.ref, err, tc.want)
			}
		}
	}
}
