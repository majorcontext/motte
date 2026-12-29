// Package grant signs and verifies the bearer grants of the store.
package grant

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/signing"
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
	ScopeAttach   Scope = "attach"
	ScopeRebind   Scope = "rebind"
	// ScopeBind is a ticket: it lets the node that holds it first bind the workspace at one epoch and placement.
	ScopeBind Scope = "bind"
	// ScopeNodeKey registers and renews the keys of nodes.
	ScopeNodeKey Scope = "node-key"
)

// Valid reports whether s is one of the ten scopes.
func (s Scope) Valid() bool {
	switch s {
	case ScopeNode, ScopeRead, ScopeWrite, ScopeImport, ScopeOperator, ScopeMerge, ScopeAttach, ScopeRebind, ScopeBind, ScopeNodeKey:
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

const (
	ShortLife  = time.Minute
	NodeLife   = time.Hour
	AttachLife = 5 * time.Minute
	BindLife   = 30 * time.Minute
)

const Skew = 30 * time.Second

func MaxLife(s Scope) time.Duration {
	switch s {
	case ScopeNode:
		return NodeLife
	case ScopeAttach, ScopeRebind:
		return AttachLife
	case ScopeBind:
		return BindLife
	}
	return ShortLife
}

// MaxPlacement is the highest placement. A JSON number holds it exactly in every client.
const MaxPlacement = 1<<53 - 1

// Claims name what a bearer may do. Epoch is the claim epoch of the workspace
// when the grant was minted. Subject is for traces and grants nothing.
type Claims struct {
	Kid   string `json:"kid"`
	Scope Scope  `json:"scope"`
	WS    string `json:"ws,omitempty"`
	Epoch uint64 `json:"epoch,omitempty"`
	// Placement orders the pods that a caller makes for the workspace within Epoch. Zero names none. A node, a bind, a
	// rebind and an attach grant may carry it, and a bind grant always does.
	Placement uint64 `json:"placement,omitempty"`
	Repo      string `json:"repo,omitempty"`
	Owner     string `json:"owner,omitempty"`
	Subject   string `json:"subject,omitempty"`
	// Commit, PodUID, VolumeID and Name belong to an attach grant: it lets one volume of one pod show the tree of
	// Commit under Name. A rebind grant carries PodUID: it lets the mount of WS in that pod sign for Epoch. No other
	// scope carries them.
	Commit   string `json:"commit,omitempty"`
	PodUID   string `json:"pod_uid,omitempty"`
	VolumeID string `json:"volume_id,omitempty"`
	Name     string `json:"name,omitempty"`
	// Refs are the ref patterns that a merge grant may move: a ref name, or a prefix that ends in "*". A merge grant
	// moves only the refs that a pattern matches, and a merge grant without Refs is not valid. No other scope carries
	// Refs.
	Refs []string `json:"refs,omitempty"`
	// OnBehalf names the person that a merge grant, or the write grant of another server, acts for. No other grant carries it.
	OnBehalf *OnBehalf `json:"on_behalf,omitempty"`
	// Aud is the public URL of the server that the grant is for. No other server accepts the grant. A grant that another
	// server signs always has it, with the scope read or write, and with write it names the person in OnBehalf. An attach
	// or a rebind grant has none, because a node checks it and no server.
	Aud string `json:"aud,omitempty"`
	Exp int64  `json:"exp"`
}

// MaxRefs is the most patterns that a grant holds.
const MaxRefs = 64

// MovesRef reports whether a pattern of the grant matches the ref name.
func (c Claims) MovesRef(name string) bool {
	return slices.ContainsFunc(c.Refs, func(p string) bool { return refname.Match(p, name) })
}

// mintable reports whether c is complete as the grant of another server or, without its audience, as any other grant.
func (c Claims) mintable() bool {
	if c.valid() {
		return true
	}
	c.Aud = ""
	return c.Scope != ScopeAttach && c.Scope != ScopeRebind && c.valid()
}

func (c Claims) valid() bool {
	if !c.onBehalfValid() || c.Aud != "" && c.Scope != ScopeRead && c.Scope != ScopeWrite {
		return false
	}
	if len(c.Refs) > 0 && (c.Scope != ScopeMerge || len(c.Refs) > MaxRefs || slices.ContainsFunc(c.Refs, func(p string) bool { return !refname.ValidPattern(p) })) {
		return false
	}
	if c.Scope == ScopeMerge && len(c.Refs) == 0 {
		return false
	}
	if c.Scope != ScopeAttach && (c.Commit != "" || c.VolumeID != "" || c.Name != "" || c.PodUID != "" && c.Scope != ScopeRebind) {
		return false
	}
	if c.Placement > MaxPlacement || c.Placement != 0 && c.Scope != ScopeNode && c.Scope != ScopeBind && c.Scope != ScopeRebind && c.Scope != ScopeAttach {
		return false
	}
	switch c.Scope {
	case ScopeBind:
		return c.WS != "" && c.Epoch != 0 && c.Placement != 0 && c.Repo != ""
	case ScopeNode:
		return c.WS != "" && c.Epoch != 0 && c.Repo != ""
	case ScopeRead, ScopeWrite, ScopeImport, ScopeMerge:
		return c.Repo != ""
	case ScopeOperator, ScopeNodeKey:
		return true
	case ScopeRebind:
		return c.WS != "" && c.Epoch != 0 && c.Repo != "" && c.PodUID != ""
	case ScopeAttach:
		return c.WS != "" && c.Epoch != 0 && c.Repo != "" && c.Commit != "" && c.PodUID != "" && c.VolumeID != "" && c.Name != ""
	}
	return false
}

// Signer mints grants with a private key.
type Signer struct {
	Kid string
	Key signing.Signer
}

// Mint signs c under the kid of the signer.
func (s Signer) Mint(c Claims) (string, error) {
	c.Kid = s.Kid
	if !c.mintable() {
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
	keys        map[string]Key
	importBound bool
	audience    string
}

// At returns a verifier that also accepts a grant whose Aud is audience, the public URL of the server that verifies.
func (v *Verifier) At(audience string) *Verifier {
	at := *v
	at.audience = audience
	return &at
}

func (v *Verifier) BoundImportLife() *Verifier {
	v.importBound = true
	return v
}

func (v *Verifier) tooLong(c Claims, now time.Time) bool {
	return tooLong(c, now, v.importBound)
}

func tooLong(c Claims, now time.Time, importBound bool) bool {
	if c.Scope == ScopeImport && !importBound {
		return false
	}
	skew := Skew
	if c.Scope == ScopeAttach || c.Scope == ScopeRebind {
		skew = 0
	}
	return c.Exp-now.Unix() > int64((MaxLife(c.Scope)+skew)/time.Second)
}

func NewVerifier(keys ...Key) *Verifier {
	v := &Verifier{keys: make(map[string]Key, len(keys))}
	for _, k := range keys {
		v.keys[k.Kid] = k
	}
	return v
}

// Verify returns the claims of token when a known key signed it, the scope is
// allowed for that key, the claims are complete, now is before Exp and Exp is within MaxLife and Skew of now. The claims
// carry no Aud.
func (v *Verifier) Verify(token string, now time.Time) (Claims, error) {
	return verify(token, now, v.importBound, own(v.audience), func(kid string) (signing.Public, []Scope, bool) {
		k, ok := v.keys[kid]
		return k.Public, k.Scopes, ok
	})
}

// VerifyWith is Verify for a key that the caller finds by the kid of the grant: lookup returns the public key and the
// scopes that it may sign, and false for a kid that it does not accept. It refuses a grant with an Aud.
func VerifyWith(token string, now time.Time, lookup func(kid string) (signing.Public, []Scope, bool)) (Claims, error) {
	return VerifyAt(token, "", now, lookup)
}

// VerifyAt is VerifyWith that also accepts a grant whose Aud is audience, the public URL of the server that verifies. The
// claims carry no Aud.
func VerifyAt(token, audience string, now time.Time, lookup func(kid string) (signing.Public, []Scope, bool)) (Claims, error) {
	return verify(token, now, true, own(audience), lookup)
}

// own accepts a grant without an audience or for this server, and takes the audience out: the claims then follow the
// rules of any grant, and only the grant of another server keeps its audience.
func own(audience string) func(*Claims) bool {
	return func(c *Claims) bool {
		if c.Aud != "" && c.Aud != audience {
			return false
		}
		c.Aud = ""
		return true
	}
}

// VerifyServer is VerifyWith for the grant that another server signed for the server at audience. The Aud of the grant
// must be exactly audience, and an empty audience accepts no grant.
func VerifyServer(token, audience string, now time.Time, lookup func(kid string) (signing.Public, []Scope, bool)) (Claims, error) {
	if audience == "" {
		return Claims{}, ErrGrant
	}
	return verify(token, now, true, func(c *Claims) bool { return c.Aud == audience }, lookup)
}

func verify(token string, now time.Time, importBound bool, forUs func(*Claims) bool, lookup func(kid string) (signing.Public, []Scope, bool)) (Claims, error) {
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
	if !forUs(&c) {
		return Claims{}, ErrGrant
	}
	pub, scopes, ok := lookup(c.Kid)
	sig, err := base64.RawURLEncoding.DecodeString(sigText)
	if !ok || err != nil || !pub.Verify(Context, []byte(payload), sig) {
		return Claims{}, ErrGrant
	}
	if !slices.Contains(scopes, c.Scope) || now.Unix() >= c.Exp || tooLong(c, now, importBound) || !c.valid() {
		return Claims{}, ErrGrant
	}
	return c, nil
}
