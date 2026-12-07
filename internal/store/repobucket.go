package store

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/meta"
)

// RepoBucket is the bucket of the service under the prefix of repo, so that a key of the view is a key that the
// retired files of the repository name.
func (s *Service) RepoBucket(repo Repo) (bucket.Store, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return nil, err
	}
	return prefixed{st: s.st, prefix: prefix + "/"}, nil
}

// CollectRetired deletes at most files of the retired files of repo whose grace has passed, by the rule of the
// collector of maintenance, and returns how many it examined.
func (s *Service) CollectRetired(ctx context.Context, repo Repo, files int) (int, error) {
	n, _, err := s.collectSlice(ctx, repo, files)
	return n, err
}

type prefixed struct {
	st     bucket.Store
	prefix string
}

func (p prefixed) Create(ctx context.Context, key string, data []byte) (bool, error) {
	return p.st.Create(ctx, p.prefix+key, data)
}

func (p prefixed) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	return p.st.CreateFrom(ctx, p.prefix+key, r)
}

func (p prefixed) Get(ctx context.Context, key string) ([]byte, error) {
	return p.st.Get(ctx, p.prefix+key)
}

func (p prefixed) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return p.st.GetRange(ctx, p.prefix+key, off, n)
}

func (p prefixed) Version(ctx context.Context, key string) (string, error) {
	return p.st.Version(ctx, p.prefix+key)
}

func (p prefixed) Delete(ctx context.Context, key, version string) error {
	return p.st.Delete(ctx, p.prefix+key, version)
}

func (p prefixed) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if after != "" {
		after = p.prefix + after
	}
	keys, err := p.st.List(ctx, p.prefix+prefix, after, limit)
	for i, k := range keys {
		keys[i] = strings.TrimPrefix(k, p.prefix)
	}
	return keys, err
}

// searchFence is a key that is never a retired file: BeginDelete of it changes no row and fails only when the
// repository is deleted. A search file cannot be the fence, because it is retired before it is created, and a fence on
// it would claim it for deletion.
const searchFence = SearchPrefix + ".fence"

// FenceSearch checks after an upload of key, a key of RepoBucket, that the repository still exists. When it does not,
// or the check fails, it removes key, so a search file that lands after a repository delete is not left behind.
func (s *Service) FenceSearch(ctx context.Context, repo Repo, key string) error {
	now := s.clk.Now()
	_, err := s.index.BeginDelete(ctx, repo.String(), []string{searchFence}, now, now, now)
	if err == nil {
		return nil
	}
	if prefix, perr := repoPrefix(repo); perr == nil {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), blockTimeout)
		defer cancel()
		if derr := s.deleteKey(clean, prefix+"/"+key); derr != nil {
			s.logger.Warn("a search file of an unchecked repository was not removed", "error", derr.Error())
		}
	}
	if errors.Is(err, meta.ErrRepoDeleted) {
		s.Forget(repo, nil)
	}
	return err
}
