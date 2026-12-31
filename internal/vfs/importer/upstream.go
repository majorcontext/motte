package importer

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
)

// UpstreamStore is the store of RecordUpstream. Upstream answers client.ErrNotFound when no tip is recorded;
// SetUpstream answers client.ErrNotFastForward when the store does not prove that commit descends from the tip.
type UpstreamStore interface {
	HistoryStore
	Upstream(ctx context.Context, branch string) (gitpack.SHA, error)
	SetUpstream(ctx context.Context, branch string, commit, replace gitpack.SHA) error
}

// Upstream outcomes.
const (
	UpstreamFirst    = "first"
	UpstreamSame     = "same"
	UpstreamMoved    = "moved"
	UpstreamRange    = "range"
	UpstreamReplaced = "replaced"
	UpstreamStale    = "stale"
)

// UpstreamResult says what RecordUpstream did and how many pack bytes it uploaded.
type UpstreamResult struct {
	Branch  string
	Outcome string
	Bytes   int64
}

// RecordUpstream records commit, which the store holds, as the upstream tip of branch, or of the branch that HEAD of
// the remote names when branch is empty. A first record needs no
// history. When the store cannot prove that commit descends from the tip, it fetches from the remote the trees of
// the tip with no blobs, then the commits and trees between the tip and commit, then only the blobs that the range
// adds, uploads that range and records the tip again. When the tip is not an ancestor of commit, it replaces the tip
// only while the branch of the remote names commit, so an import of an older commit never moves the tip back.
func RecordUpstream(ctx context.Context, st UpstreamStore, remote, branch string, commit gitpack.SHA) (UpstreamResult, error) {
	if err := checkRemote(remote); err != nil {
		return UpstreamResult{}, err
	}
	if branch == "" {
		head, err := remoteHead(ctx, remote)
		if err != nil {
			return UpstreamResult{}, err
		}
		branch = head
	}
	if err := checkRef(branch); err != nil {
		return UpstreamResult{}, err
	}
	r, err := recordUpstream(ctx, st, remote, branch, commit)
	r.Branch = branch
	return r, err
}

func remoteHead(ctx context.Context, remote string) (string, error) {
	out, err := gitRepo{}.run(ctx, nil, "ls-remote", "--symref", "--", remote, "HEAD")
	if err != nil {
		return "", err
	}
	for _, l := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(l, "ref: refs/heads/"); ok {
			if name, _, ok := strings.Cut(rest, "\t"); ok {
				return name, nil
			}
		}
	}
	return "", errors.New("vfs: the remote names no default branch")
}

func recordUpstream(ctx context.Context, st UpstreamStore, remote, branch string, commit gitpack.SHA) (UpstreamResult, error) {
	var none gitpack.SHA
	old, err := st.Upstream(ctx, branch)
	switch {
	case errors.Is(err, client.ErrNotFound):
		return UpstreamResult{Outcome: UpstreamFirst}, st.SetUpstream(ctx, branch, commit, none)
	case err != nil:
		return UpstreamResult{}, err
	case old == commit:
		return UpstreamResult{Outcome: UpstreamSame}, nil
	}
	if err := st.SetUpstream(ctx, branch, commit, none); !errors.Is(err, client.ErrNotFastForward) {
		return UpstreamResult{Outcome: UpstreamMoved}, err
	}
	dir, err := os.MkdirTemp("", "motte-upstream-")
	if err != nil {
		return UpstreamResult{}, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	g := gitRepo{dir: dir}
	const oldRef, newRef = "refs/motte/old", "refs/motte/new"
	replace := func() (UpstreamResult, error) {
		tip, err := g.run(ctx, nil, "ls-remote", "--", remote, "refs/heads/"+branch)
		if err != nil {
			return UpstreamResult{}, err
		}
		if !slices.Contains(strings.Split(tip, "\n"), commit.String()+"\trefs/heads/"+branch) {
			return UpstreamResult{Outcome: UpstreamStale}, nil
		}
		return UpstreamResult{Outcome: UpstreamReplaced}, st.SetUpstream(ctx, branch, commit, old)
	}
	if _, err := g.run(ctx, nil, "init", "--bare", "--quiet"); err != nil {
		return UpstreamResult{}, err
	}
	// A remote that no longer serves the stored tip lost it to a rewrite of the branch, so only the remote branch
	// decides, and the history of commit is never fetched.
	if _, err := g.run(ctx, nil, "fetch", "--no-tags", "--quiet", "--depth=1", "--filter=blob:none", "--", remote, "+"+old.String()+":"+oldRef); err != nil {
		return replace()
	}
	if _, err := g.run(ctx, nil, "fetch", "--no-tags", "--quiet", "--", remote, "+"+commit.String()+":"+newRef); err != nil {
		return UpstreamResult{}, err
	}
	if err := g.cmd(ctx, nil, "merge-base", "--is-ancestor", oldRef, newRef).Run(); err != nil {
		return replace()
	}
	missing, err := g.lines(ctx, "rev-list", "--objects", "--no-object-names", "--missing=print", newRef, "^"+oldRef)
	if err != nil {
		return UpstreamResult{}, err
	}
	var want []string
	for _, l := range missing {
		if sha, ok := strings.CutPrefix(l, "?"); ok {
			want = append(want, sha)
		}
	}
	if len(want) > 0 {
		fetch := []string{"-c", "fetch.negotiationAlgorithm=noop", "fetch", "--no-tags", "--quiet", "--no-write-fetch-head", "--filter=blob:none", "--stdin", "--", remote}
		if _, err := g.run(ctx, strings.NewReader(strings.Join(want, "\n")+"\n"), fetch...); err != nil {
			return UpstreamResult{}, err
		}
	}
	n, err := g.uploadRevs(ctx, st, commit.String()[:12], false, newRef, "^"+oldRef)
	if err != nil {
		return UpstreamResult{Outcome: UpstreamRange, Bytes: n}, err
	}
	return UpstreamResult{Outcome: UpstreamRange, Bytes: n}, st.SetUpstream(ctx, branch, commit, none)
}
