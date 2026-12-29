package server

import (
	"encoding/base64"
	"errors"
	"net/http"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/access"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/nodekey"
)

const (
	// bindRoute is the one route that takes the grant of a node key for a placement without a node.
	bindRoute = "PUT /v1/workspaces/{id}/binding"
	// bindWait bounds the store calls of a bind: a pod waits for it, and its node sends it again.
	bindWait = 5 * time.Second
	// nodeKeyLife is how long a key of a node lives after its last registration, and nodeKeyKept how long after its end
	// the registry keeps it, so that a revoked key stays refused.
	nodeKeyLife = 7 * 24 * time.Hour
	nodeKeyKept = 24 * time.Hour
	// nodeKeyWindow is the most that the time in a registration may differ from the clock of the server.
	nodeKeyWindow = 5 * time.Minute
)

var (
	errNodeKeysOff = errors.New("server: a claim names a placement and the server takes none")
	errTicket      = errors.New("server: ticket not valid")
)

func validPlace(placement uint64, node string) bool {
	return placement <= grant.MaxPlacement && (node == "" || placement != 0 && nodekey.ValidNode(node))
}

// fenced is the meta store behind the fence of a node grant.
func (s *Server) fenced(c call) meta.Store {
	if c.claims.Placement == 0 {
		return s.index
	}
	return s.index.At(meta.Place{Placement: c.claims.Placement, Node: c.node})
}

// nodeClaims accepts a grant that the registered key of a node signed.
func (s *Server) nodeClaims(r *http.Request) (grant.Claims, error) {
	c, p, err := s.deviceKeys.NodeClaims(r)
	if err != nil {
		return grant.Claims{}, err
	}
	noteActor(r, p)
	return c, nil
}

// orNode accepts a grant of the key of a node that next does not accept.
func (s *Server) orNode(next authenticate) authenticate {
	return func(r *http.Request) (grant.Claims, error) {
		c, err := next(r)
		if err == nil {
			return c, nil
		}
		if n, nodeErr := s.nodeClaims(r); nodeErr == nil {
			return n, nil
		}
		return c, err
	}
}

type nodeNamer authenticate

func (n nodeNamer) Names(r *http.Request) (grant.Claims, access.Visible, error) {
	c, err := n(r)
	if err != nil {
		return grant.Claims{}, access.Visible{}, err
	}
	return c, access.Visible{Repos: []string{c.Repo}}, nil
}

func (s *Server) countNode(c call, f meta.Fence) {
	key, bound := "shared", "no"
	if c.node != "" {
		key = "node"
	}
	if f.Node != "" {
		bound = "yes"
	}
	s.nodeCalls.WithLabelValues(key, bound).Inc()
}

// bindWorkspace gives the placement of the grant to the node whose key signed it. A placement that this node has already
// needs no ticket, so a node can send the call again long after the ticket ended.
func (s *Server) bindWorkspace(w http.ResponseWriter, r *http.Request, c call) error {
	if c.node == "" || c.claims.WS != r.PathValue("id") {
		return errUnauthorized
	}
	var req api.BindRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	ctx, cancel := clock.WithTimeout(r.Context(), s.clock, bindWait, "bind")
	defer cancel()
	st := s.fenced(c)
	_, err := st.Live(ctx, c.claims.WS, c.claims.Epoch, c.claims.Repo)
	if errors.Is(err, meta.ErrNotBound) {
		if !s.ticketFor(req.Ticket, c.claims) {
			return errTicket
		}
		err = st.Bind(ctx, c.claims.WS, c.claims.Epoch, c.claims.Repo)
	}
	if err != nil {
		return authError(err)
	}
	s.writeJSON(w, http.StatusOK, api.Binding{Epoch: c.claims.Epoch, Placement: c.claims.Placement, Node: c.node})
	return nil
}

// ticketFor reports whether ticket lets a node take the placement of c.
func (s *Server) ticketFor(ticket string, c grant.Claims) bool {
	t, err := s.verifier.Verify(ticket, s.now())
	return err == nil && t.Scope == grant.ScopeBind && t.WS == c.WS && t.Epoch == c.Epoch && t.Placement == c.Placement && t.Repo == c.Repo
}

func (s *Server) putNodeKey(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.NodeKeyRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	body, err := base64.StdEncoding.DecodeString(req.Request)
	if err != nil {
		return errBody
	}
	now := s.now()
	key, err := nodekey.VerifyRequest(body, req.Signature, now, nodeKeyWindow)
	if err != nil {
		return errBody
	}
	end := now.Add(nodeKeyLife)
	created, err := s.index.PutNodeKey(r.Context(), meta.Key{Kid: key.Kid, Principal: key.Node, Public: key.Public.Raw(), Class: meta.KeyNode, ExpiresAt: end}, now, operatorActor(c))
	if err != nil {
		return err
	}
	s.reloadKeys(r)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.writeJSON(w, status, api.NodeKey{Kid: key.Kid, Node: key.Node, ExpiresAt: end.UTC().Format(time.RFC3339)})
	return nil
}
