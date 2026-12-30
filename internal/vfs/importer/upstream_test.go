package importer

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/tools/testcount"
)

var noSHA gitpack.SHA

type upstreamSink struct {
	packSink
	tip      gitpack.SHA
	received []string
}

func (s *upstreamSink) ImportPack(ctx context.Context, idx, pack []byte) error {
	n := int(binary.BigEndian.Uint32(idx[8+255*4:]))
	for i := range n {
		off := 8 + 256*4 + i*20
		s.received = append(s.received, gitpack.SHA(idx[off:off+20]).String())
	}
	return s.packSink.ImportPack(ctx, idx, pack)
}

func (s *upstreamSink) Upstream(context.Context, string) (gitpack.SHA, error) {
	if s.tip == noSHA {
		return s.tip, client.ErrNotFound
	}
	return s.tip, nil
}

func (s *upstreamSink) SetUpstream(_ context.Context, _ string, commit, replace gitpack.SHA) error {
	switch {
	case replace != noSHA && replace != s.tip:
		return client.ErrGenerationConflict
	case replace == noSHA && s.tip != noSHA && !slices.Contains(s.received, commit.String()):
		return client.ErrNotFastForward
	}
	s.tip = commit
	return nil
}

// TestRecordUpstreamUploadsOnlyTheRangeAndMovesTheTipOnlyForward: a first record of the default branch of the remote
// uploads nothing, a later commit uploads exactly the objects that it adds over the tip, a commit off the branch leaves
// the tip, also when a ref whose name ends in the branch names it, and the same commit replaces the tip after a
// force-push makes it the head of the branch, also when the remote no longer serves the old tip.
func TestRecordUpstreamUploadsOnlyTheRangeAndMovesTheTipOnlyForward(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	script := `set -e
mkdir o; cd o
git init -q -b main
git config uploadpack.allowFilter true
git config uploadpack.allowAnySHA1InWant true
c() { mkdir -p "$(dirname "$1")"; echo "$2" >"$1"; git add -A; git -c user.name=t -c user.email=t@t commit -q -m "$1"; git rev-parse HEAD; }
c a one; git branch side
c b two; c d/e three
git checkout -q side; c f four; git checkout -q main
git rev-list --objects --no-object-names main ^main~2 | sort | tr '\n' ' '
git update-ref refs/heads/a/refs/heads/main side
cd ..; cp -r o f; git -C f update-ref refs/heads/main side`
	cmd := testcount.Command(t, "sh", "-c", script)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("origin: %v: %s", err, out)
	}
	f := strings.Fields(string(out))
	sha := func(h string) gitpack.SHA {
		s, err := gitpack.ParseSHA(h)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	one, three, side, rangeObjects := sha(f[0]), sha(f[2]), sha(f[3]), f[4:]
	remote := "https://fixture.test" + dir + "/o"
	st := &upstreamSink{}
	branch := ""
	record := func(commit gitpack.SHA, want string) UpstreamResult {
		t.Helper()
		if want == UpstreamReplaced {
			remote = "https://fixture.test" + dir + "/f"
		}
		r, err := RecordUpstream(ctx, st, remote, branch, commit)
		if err != nil || r.Outcome != want || r.Branch != "main" || st.tip == noSHA {
			t.Fatalf("record %s: %+v, %v; want %s", commit, r, err, want)
		}
		return r
	}
	if r := record(one, UpstreamFirst); r.Bytes != 0 || st.received != nil {
		t.Fatalf("first record uploaded %d bytes, %v", r.Bytes, st.received)
	}
	branch = "main"
	if r := record(three, UpstreamRange); r.Bytes == 0 || !slices.Equal(slices.Sorted(slices.Values(st.received)), rangeObjects) {
		t.Fatalf("range uploaded %d bytes %v; want %v", r.Bytes, st.received, rangeObjects)
	}
	record(three, UpstreamSame)
	if record(side, UpstreamStale); st.tip != three {
		t.Fatalf("a commit off the branch moved the tip to %s", st.tip)
	}
	if record(side, UpstreamReplaced); st.tip != side {
		t.Fatalf("tip %s after a force-push; want %s", st.tip, side)
	}
	st.tip, st.received = sha(strings.Repeat("1", 40)), nil
	if record(side, UpstreamReplaced); st.tip != side || st.received != nil {
		t.Fatalf("tip %s, uploaded %v, after a force-push that the remote no longer serves the old tip of", st.tip, st.received)
	}
}
