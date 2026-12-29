package gitproto

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/pktline"
)

func listRefs(t *testing.T, ctx context.Context, u *Upload, prefixes ...string) ([]string, error) {
	t.Helper()
	var body, out bytes.Buffer
	pw := pktline.NewWriter(&body)
	pw.Linef("command=ls-refs\n")
	pw.Delim()
	for _, p := range prefixes {
		pw.Linef("ref-prefix %s\n", p)
	}
	pw.Flush()
	if err := pw.Err(); err != nil {
		t.Fatal(err)
	}
	if err := u.Serve(ctx, &out, &body); err != nil {
		return nil, err
	}
	var names []string
	for pr := pktline.NewReader(&out); ; {
		line, kind, err := pr.Next()
		if err != nil {
			t.Fatal(err)
		}
		if kind == pktline.Flush {
			return names, nil
		}
		names = append(names, strings.Fields(string(line))[1])
	}
}

func TestLsRefsGivesTheRefsOfItsPrefixes(t *testing.T) {
	t.Parallel()
	u := &Upload{Head: "refs/heads/main"}
	for _, n := range []string{"refs/heads/a", "refs/heads/a/b", "refs/heads/ab", "refs/heads/main", "refs/notes/x", "refs/tags/v1"} {
		u.Refs = append(u.Refs, Ref{Name: n, SHA: gitpack.Hash(gitpack.Blob, []byte(n))})
	}
	all := []string{"HEAD", "refs/heads/a", "refs/heads/a/b", "refs/heads/ab", "refs/heads/main", "refs/notes/x", "refs/tags/v1"}
	var many []string
	for i := range maxPrefixes + 1 {
		many = append(many, fmt.Sprint("refs/heads/a/", i))
	}
	for name, c := range map[string]struct{ ask, want []string }{
		"no prefix":              {nil, all},
		"an empty prefix":        {[]string{"refs/zzz", ""}, all},
		"a prefix twice":         {[]string{"refs/tags/", "refs/tags/"}, []string{"refs/tags/v1"}},
		"a prefix below another": {[]string{"refs/heads/a/", "refs/heads/a", "refs/heads/ac", "refs/heads/ab"}, []string{"refs/heads/a", "refs/heads/a/b", "refs/heads/ab"}},
		"a prefix before others": {[]string{"refs/heads/a/b", "refs/heads/a/a", "refs/heads/a/bb"}, []string{"refs/heads/a/b"}},
		"names of git":           {[]string{"main", "refs/main", "refs/tags/main", "refs/heads/main", "HEAD"}, []string{"HEAD", "refs/heads/main"}},
		"none":                   {[]string{"refs/heads/b", "refs/z"}, nil},
		"many":                   {many[1:], nil},
		"too many":               {many, all},
	} {
		if got, err := listRefs(t, t.Context(), u, c.ask...); err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, %v, want %v", name, got, err, c.want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := listRefs(t, ctx, u); !errors.Is(err, context.Canceled) {
		t.Errorf("a list of a request that ended: %v", err)
	}
}

func TestARequestEndsAtTheFirstLineThatItRefuses(t *testing.T) {
	t.Parallel()
	sha := gitpack.Hash(gitpack.Blob, nil).String()
	for name, c := range map[string]struct {
		command, line string
		most          int
	}{
		"wants":                     {"fetch", "want " + sha, maxWants},
		"haves":                     {"fetch", "have " + sha, maxHaves},
		"a line without text":       {"fetch", "", 0},
		"a malformed name":          {"fetch", "want x", 0},
		"a filter that is unknown":  {"fetch", "filter tree:0", 0},
		"a line that ls-refs lacks": {"ls-refs", "x", 0},
		"a command that is unknown": {"object-info", "", -1},
	} {
		var body bytes.Buffer
		pw := pktline.NewWriter(&body)
		pw.Linef("command=%s\n", c.command)
		pw.Delim()
		for range c.most + 1 {
			pw.Linef("%s\n", c.line)
		}
		pw.Data([]byte("the next line"))
		pw.Flush()
		err := (&Upload{}).Serve(t.Context(), io.Discard, &body)
		var refused RequestError
		if !errors.As(err, &refused) || body.String() != "0011the next line0000" {
			t.Errorf("%s: %v with %d bytes left", name, err, body.Len())
		}
	}
}
