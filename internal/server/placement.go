package server

import (
	"errors"
	"strings"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/meta"
)

var errNodeKeysOff = errors.New("server: a claim names a placement and the server takes none")

// maxNode is the longest node name, that of a DNS subdomain.
const maxNode = 253

func validPlace(placement uint64, node string) bool {
	return placement <= grant.MaxPlacement && (node == "" || placement != 0 && len(node) <= maxNode && !strings.ContainsFunc(node, notInNode))
}

func notInNode(r rune) bool {
	return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
}

// fenced is the meta store behind the fence of a node grant.
func (s *Server) fenced(c grant.Claims) meta.Store {
	if c.Placement == 0 {
		return s.index
	}
	return s.index.At(meta.Place{Placement: c.Placement})
}
