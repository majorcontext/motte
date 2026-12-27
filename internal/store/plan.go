package store

import (
	"context"

	"go.majorcontext.com/motte/internal/gitpack"
)

// ObjectKey is the bucket key of a file of repo that a manifest names by name.
func ObjectKey(repo Repo, name string) (string, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return "", err
	}
	return prefix + "/" + name, nil
}

// The size of one page of FirstParents.
const (
	parentPage      = 512
	parentPageBytes = 4 << 20
)

// FirstParents calls fn with sha and then with each of its first parents, until fn returns false.
func (s *Service) FirstParents(ctx context.Context, repo Repo, sha gitpack.SHA, fn func(CommitInfo) bool) error {
	page := map[gitpack.SHA][]byte{}
	for {
		data, ok := page[sha]
		if !ok {
			raw, err := s.CommitWalk(ctx, repo, sha, parentPage, parentPageBytes, nil)
			if err != nil {
				return err
			}
			clear(page)
			for _, c := range raw {
				page[c.SHA] = c.Data
			}
			data = page[sha]
		}
		c, err := parseCommitInfo(gitpack.Commit, data)
		if err != nil {
			return err
		}
		if !fn(c) || len(c.Parents) == 0 {
			return nil
		}
		sha = c.Parents[0]
	}
}
