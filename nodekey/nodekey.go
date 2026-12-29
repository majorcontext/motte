// Package nodekey signs and verifies the request that registers the key of a node. The holder of the key signs it, so a
// service that forwards the request cannot name another key or another node.
package nodekey

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

const (
	// Context is the signing context of a request.
	Context = "motte-node-key-v1"
	// Header carries the signature on the way from a node to its control plane.
	Header = "Motte-Node-Signature"
	// MaxBody is the most bytes of a request.
	MaxBody = 4096
)

// ErrRequest is the one error of a request that is not valid.
var ErrRequest = errors.New("nodekey: request not valid")

// Key is the key of a node.
type Key struct {
	Kid    string
	Node   string
	Public signing.Public
}

type request struct {
	PublicKey string `json:"public_key"`
	Node      string `json:"node"`
	TS        int64  `json:"ts"`
}

// ValidNode reports whether name has 1 to 253 of the characters A-Z, a-z, 0-9, '.', '_' and '-'.
func ValidNode(name string) bool {
	return name != "" && len(name) <= 253 && !strings.ContainsFunc(name, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
	})
}

// Sign returns the body that registers the key of s for node at now, and its signature. The body travels as it is,
// because the signature covers its bytes.
func Sign(s signing.Signer, node string, now time.Time) (body []byte, signature string, err error) {
	if !ValidNode(node) {
		return nil, "", ErrRequest
	}
	body, err = json.Marshal(request{PublicKey: base64.StdEncoding.EncodeToString(s.Public().Raw()), Node: node, TS: now.Unix()})
	if err != nil {
		return nil, "", err
	}
	sig, err := s.Sign(Context, body)
	if err != nil {
		return nil, "", err
	}
	return body, base64.RawURLEncoding.EncodeToString(sig), nil
}

// VerifyRequest returns the key that body names when that key signed body, and its time is at most window from now. It
// takes only the bytes that Sign makes, so every JSON reader finds the same key and node in the body. A service that
// knows the caller compares it with Key.Node.
func VerifyRequest(body []byte, signature string, now time.Time, window time.Duration) (Key, error) {
	var req request
	if len(body) > MaxBody || json.Unmarshal(body, &req) != nil || !ValidNode(req.Node) {
		return Key{}, ErrRequest
	}
	raw, err := base64.StdEncoding.DecodeString(req.PublicKey)
	if err != nil {
		return Key{}, ErrRequest
	}
	pub, err := signing.ParsePublicRaw(raw)
	if err != nil {
		return Key{}, ErrRequest
	}
	req.PublicKey = base64.StdEncoding.EncodeToString(pub.Raw())
	if made, err := json.Marshal(req); err != nil || !bytes.Equal(made, body) {
		return Key{}, ErrRequest
	}
	sig, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !pub.Verify(Context, body, sig) {
		return Key{}, ErrRequest
	}
	w := int64(window / time.Second)
	if req.TS < now.Unix()-w || req.TS > now.Unix()+w {
		return Key{}, ErrRequest
	}
	return Key{Kid: signing.KeyID(meta.NodeKidPrefix, pub), Node: req.Node, Public: pub}, nil
}
