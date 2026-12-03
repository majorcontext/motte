// Package grant signs and verifies the bearer grants of the store.
package grant

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/majorcontext/motte/internal/refname"
	"github.com/majorcontext/motte/signing"
)

// ErrGrant is the one error of a rejected grant. It never says why.
var ErrGrant = errors.New("grant: not accepted")

type Scope string

const (
	ScopeNode     Scope = "node"
	ScopeRead     Scope = "read"
	ScopeWrite    Scope = "write"
	ScopeImport   Scope = "import"
	ScopeOperator Scope = "operator"
	ScopeMerge    Scope = "merge"
)

// Valid reports whether s is one of the six scopes.
func (s Scope) Valid() bool {
	switch s {
	case ScopeNode, ScopeRead, ScopeWrite, ScopeImport, ScopeOperator, ScopeMerge:
		return true
	}
	return false
}

const (
	prefix = "mg1."
	// Context separates a grant signature from every other signature of the same key.
	Context = "motte-grant-v1"
	// MaxTokenBytes is the longest grant that Mint makes and Verify reads.
	MaxTokenBytes = 32 << 10
)

// Claims name what a bearer may do. Epoch is the claim epoch of the workspace
// when the grant was minted. Subject is for traces and grants nothing.
type Claims struct {
	Kid     string `json:"kid"`
	Scope   Scope  `json:"scope"`
	WS      string `json:"ws,omitempty"`
	Epoch   uint64 `json:"epoch,omitempty"`
	Repo    string `json:"repo,omitempty"`
	Owner   string `json:"owner,omitempty"`
	Subject string `json:"subject,omitempty"`
	// Refs are the ref patterns that a merge grant may move: a ref name, or a prefix that ends in "*". A merge grant
	// moves only the refs that a pattern matches, and a merge grant without Refs is not valid. No other scope carries
	// Refs.
	Refs []string `json:"refs,omitempty"`
	Exp  int64    `json:"exp"`
}

// MaxRefs is the most patterns that a grant holds.
const MaxRefs = 64

// MovesRef reports whether a pattern of the grant matches the ref name.
func (c Claims) MovesRef(name string) bool {
	return slices.ContainsFunc(c.Refs, func(p string) bool { return refname.Match(p, name) })
}

func (c Claims) valid() bool {
	if len(c.Refs) > 0 && (c.Scope != ScopeMerge || len(c.Refs) > MaxRefs || slices.ContainsFunc(c.Refs, func(p string) bool { return !refname.ValidPattern(p) })) {
		return false
	}
	if c.Scope == ScopeMerge && len(c.Refs) == 0 {
		return false
	}
	switch c.Scope {
	case ScopeNode:
		return c.WS != "" && c.Epoch != 0 && c.Repo != ""
	case ScopeRead, ScopeWrite, ScopeImport, ScopeMerge:
		return c.Repo != ""
	case ScopeOperator:
		return true
	}
	return false
}

// Signer mints grants with a private key.
type Signer struct {
	Kid string
	Key *signing.Private
}

// Mint signs c under the kid of the signer.
func (s Signer) Mint(c Claims) (string, error) {
	c.Kid = s.Kid
	if !c.valid() {
		return "", errors.New("grant: claims are incomplete for the scope")
	}
	body, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(body)
	sig, err := s.Key.Sign(Context, []byte(payload))
	if err != nil {
		return "", err
	}
	tok := prefix + payload + "." + base64.RawURLEncoding.EncodeToString(sig)
	if len(tok) > MaxTokenBytes {
		return "", errors.New("grant: the grant is too long")
	}
	return tok, nil
}

// Key is a public key and the scopes that it may sign.
type Key struct {
	Kid    string
	Public signing.Public
	Scopes []Scope
}

// Verifier accepts grants signed by one of its keys.
type Verifier struct {
	keys map[string]Key
}

func NewVerifier(keys ...Key) *Verifier {
	v := &Verifier{keys: make(map[string]Key, len(keys))}
	for _, k := range keys {
		v.keys[k.Kid] = k
	}
	return v
}

// Verify returns the claims of token when a known key signed it, the scope is
// allowed for that key, the claims are complete and now is before Exp.
func (v *Verifier) Verify(token string, now time.Time) (Claims, error) {
	if len(token) > MaxTokenBytes {
		return Claims{}, ErrGrant
	}
	rest, ok := strings.CutPrefix(token, prefix)
	payload, sigText, found := strings.Cut(rest, ".")
	if !ok || !found {
		return Claims{}, ErrGrant
	}
	body, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return Claims{}, ErrGrant
	}
	var c Claims
	if json.Unmarshal(body, &c) != nil {
		return Claims{}, ErrGrant
	}
	key, ok := v.keys[c.Kid]
	sig, err := base64.RawURLEncoding.DecodeString(sigText)
	if !ok || err != nil || !key.Public.Verify(Context, []byte(payload), sig) {
		return Claims{}, ErrGrant
	}
	if !slices.Contains(key.Scopes, c.Scope) || now.Unix() >= c.Exp || !c.valid() {
		return Claims{}, ErrGrant
	}
	return c, nil
}
