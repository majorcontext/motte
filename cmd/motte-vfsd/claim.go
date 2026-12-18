package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/repos"
	istore "go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/vfs/nodegrant"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// claimOwner owns a workspace that a daemon claims on a repository with no owner row.
const claimOwner = "motte-vfsd"

// openClaimed claims -workspace at -epoch with the operator scope of the key of -grant-key-file, and returns a store
// that reads and writes the workspace with node grants of that key. A claim at the stored epoch changes nothing, so a
// restart claims again.
func (s *storeFlags) openClaimed(ctx context.Context, mode string) (*store.HTTPStore, gitpack.SHA, error) {
	if s.repo == "" {
		return nil, gitpack.SHA{}, errors.New("-repo is required with a grant key file")
	}
	repo, err := istore.ParseRepo(s.repo)
	if err != nil {
		return nil, gitpack.SHA{}, fmt.Errorf("-repo: %w", err)
	}
	m, err := nodegrant.Load(s.keyFile)
	if err != nil {
		return nil, gitpack.SHA{}, err
	}
	if s.epoch == 0 {
		s.epoch = 1
	}
	st, sha, err := s.openWith(mode, m.Node(s.repo, s.workspace, s.epoch))
	if err != nil {
		return nil, sha, err
	}
	op := client.New(s.api, m.Operator(), client.WithHTTPClient(&http.Client{Timeout: time.Minute, Transport: store.HeaderTransport(http.DefaultTransport, st.Headers)}))
	owner := claimOwner
	if repo.Prefix == repos.Prefix {
		row, err := op.Repo(ctx, repo.Path)
		if err != nil {
			return nil, sha, fmt.Errorf("read the owner of %s: %w", s.repo, err)
		}
		owner = row.Owner
	}
	if _, err := op.Claim(ctx, s.workspace, api.ClaimRequest{Epoch: s.epoch, Owner: owner, Repo: s.repo}); err != nil {
		return nil, sha, fmt.Errorf("claim workspace %s at epoch %d: %w", s.workspace, s.epoch, err)
	}
	return st, sha, nil
}
