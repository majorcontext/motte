package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/store"
)

var errSmallEpoch = errors.New("server: the epoch of the small commit is not the epoch of the grant")

const (
	smallBodyBytes      = smallstore.MaxBody
	smallRequestMax     = smallBodyBytes*4/3 + 64<<10
	smallEdgeMax        = 4096
	smallRetention      = 24 * time.Hour
	smallWorkspaceCount = 256
	smallWorkspaceBytes = 8 << 20
	smallRepoCount      = 2048
	smallRepoBytes      = 64 << 20
)

func smallCost(n int64) int64 { return 4 * n }

func (s *Server) commitSmall(w http.ResponseWriter, r *http.Request, c call) error {
	body, release, err := s.receive(w, r, smallRequestMax, smallCost)
	if err != nil {
		return err
	}
	defer release()
	var req api.CommitSmallRequest
	if err := decodeJSON(body, &req); err != nil {
		return err
	}
	data, err := unb64(req.Body)
	if err != nil {
		return err
	}
	if len(data) > smallBodyBytes || len(req.Items) > smallstore.MaxItems {
		return smallstore.ErrTooLarge
	}
	if req.Epoch != c.claims.Epoch {
		return errSmallEpoch
	}
	sum := sha256.Sum256(data)
	if req.ID == "" || req.Digest != hex.EncodeToString(sum[:]) || req.ExpectGeneration < 0 || len(req.Heads) == 0 {
		return store.ErrInvalid
	}
	stored, items, err := s.checkSmall(r, c, req, data)
	if err != nil {
		return err
	}
	if !s.admission.open(c.claims.Repo) {
		if _, err := s.small.SmallOutcome(r.Context(), c.claims.WS, req.ID); err != nil {
			return smallstore.ErrFull
		}
	}
	digest := req.Digest
	if !slices.ContainsFunc(req.Items, func(it api.CommitSmallItem) bool { return it.Length > 0 }) {
		if digest, err = commandDigest(req); err != nil {
			return err
		}
	}
	now := s.now()
	rec, err := s.small.CommitSmall(r.Context(), smallstore.Commit{
		Workspace: c.claims.WS, Epoch: c.claims.Epoch, Placement: c.claims.Placement, Repo: c.claims.Repo, ID: req.ID, Digest: digest,
		Expect: req.ExpectGeneration, Heads: req.Heads, Body: stored, Items: items,
		Limits: smallstore.Limits{WorkspaceBodies: smallWorkspaceCount, WorkspaceBytes: smallWorkspaceBytes, RepoBodies: smallRepoCount, RepoBytes: smallRepoBytes},
		Now:    now, Expires: now.Add(smallRetention),
	})
	if err != nil {
		return err
	}
	if !rec.Repeat {
		s.admission.added(c.claims.Repo, int64(len(stored)))
	}
	s.writeJSON(w, http.StatusOK, api.CommitSmallReceipt{ID: rec.ID, Digest: req.Digest, Epoch: rec.Epoch, Generation: rec.Generation, Heads: rec.Heads, Repeat: rec.Repeat})
	return nil
}

// commandDigest names a request in its decision when no item has bytes. The body digest does not tell such requests apart,
// and the receipt of another one would hide that the heads did not move. The prefix keeps it apart from the digest of any body.
func commandDigest(req api.CommitSmallRequest) (string, error) {
	items := req.Items
	if len(items) == 0 {
		items = nil
	}
	raw, err := json.Marshal(struct {
		Expect int64
		Heads  []string
		Items  []api.CommitSmallItem
	}{req.ExpectGeneration, req.Heads, items})
	sum := sha256.Sum256(raw)
	return "cmd:" + hex.EncodeToString(sum[:]), err
}

func (s *Server) checkSmall(r *http.Request, c call, req api.CommitSmallRequest, data []byte) ([]byte, []smallstore.Item, error) {
	var stored []byte
	items := make([]smallstore.Item, 0, len(req.Items))
	inBody := map[gitpack.SHA]bool{}
	ops := map[string]bool{}
	var refs []gitpack.SHA
	end := 0
	for _, it := range req.Items {
		if it.Offset < end || it.Length < 0 || it.Offset > len(data) || it.Length > len(data)-it.Offset {
			return nil, nil, store.ErrInvalid
		}
		end = it.Offset + it.Length
		raw := data[it.Offset : it.Offset+it.Length]
		start := len(stored)
		switch {
		case it.Scope == "repo" && it.Kind == store.SmallGit:
			t := gitpack.ParseType(it.Type)
			sha, err := gitpack.ParseSHA(it.ID)
			if t == 0 || err != nil || sha.String() != it.ID {
				return nil, nil, store.ErrInvalid
			}
			name, err := s.objects.Name(r.Context(), c.repo, gitpack.Object{Type: t, Data: raw})
			if err != nil {
				return nil, nil, err
			}
			if name != sha {
				return nil, nil, store.ErrInvalid
			}
			if err := store.CheckObject(gitpack.Object{Type: t, Data: raw}); err != nil {
				return nil, nil, err
			}
			found, err := store.References(t, raw)
			if err != nil {
				return nil, nil, err
			}
			refs = append(refs, found...)
			inBody[sha] = true
			stored = append(stored, byte(t))
			stored = append(stored, raw...)
			items = append(items, smallstore.Item{Key: smallstore.Key{Kind: store.SmallGit, ID: it.ID}, Offset: start, Length: len(stored) - start})
		case it.Scope == "workspace" && (it.Kind == string(store.OpOperation) || it.Kind == string(store.OpView)):
			if !store.ValidOpID(it.ID) || len(raw) == 0 {
				return nil, nil, store.ErrInvalid
			}
			if it.Kind == string(store.OpOperation) {
				ops[it.ID] = true
			}
			stored = append(stored, raw...)
			items = append(items, smallstore.Item{Key: smallstore.Key{Workspace: true, Kind: it.Kind, ID: it.ID}, Offset: start, Length: len(raw)})
		default:
			return nil, nil, store.ErrInvalid
		}
	}
	if len(stored) > smallstore.MaxBody {
		return nil, nil, smallstore.ErrTooLarge
	}
	for _, h := range req.Heads {
		if ops[h] {
			continue
		}
		if _, err := s.objects.GetOpIn(r.Context(), c.repo, c.claims.WS, store.OpOperation, h); err != nil {
			return nil, nil, store.ErrInvalid
		}
	}
	var missing []gitpack.SHA
	seen := map[gitpack.SHA]bool{}
	for _, ref := range refs {
		if !inBody[ref] && !seen[ref] {
			seen[ref] = true
			missing = append(missing, ref)
		}
	}
	if len(missing) > smallEdgeMax {
		return nil, nil, smallstore.ErrTooLarge
	}
	if len(missing) > 0 {
		have, err := s.objects.Has(r.Context(), c.repo, missing)
		if err != nil {
			return nil, nil, err
		}
		for _, ok := range have {
			if !ok {
				return nil, nil, store.ErrInvalid
			}
		}
	}
	return stored, items, nil
}

func (s *Server) smallOutcome(w http.ResponseWriter, r *http.Request, c call) error {
	rec, err := s.small.SmallOutcome(r.Context(), c.claims.WS, r.PathValue("id"))
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.CommitSmallReceipt{ID: rec.ID, Digest: rec.Digest, Epoch: rec.Epoch, Generation: rec.Generation, Heads: rec.Heads, Repeat: true})
	return nil
}
