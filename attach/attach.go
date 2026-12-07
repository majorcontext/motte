// Package attach is the contract between the node plugin of a repos volume and the control plane that decides which
// repositories a pod may see: the signed attach request, the answer and the check of the attach grant.
package attach

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/signing"
)

const (
	// RequestContext separates the signature of an attach request from every other signature of the node key.
	RequestContext = "motte-attach-request-v1"
	// KidHeader and SignatureHeader carry the key id of the node and the signature (base64url, no padding) over the
	// body of the request.
	KidHeader       = "Motte-Node-Kid"
	SignatureHeader = "Motte-Node-Signature"
	// Window is how far the time of a request may lie from the time of the receiver, in both directions.
	Window = time.Minute
	// GrantLife is the longest life of an attach grant.
	GrantLife = grant.AttachLife
	// MaxBody is the longest request or answer body.
	MaxBody = 64 << 10
)

// ErrRefused is the one error of a request or a grant that is not accepted. It never says why.
var ErrRefused = errors.New("attach: not accepted")

// Request is what the node asks. PodUID and VolumeID come from the kubelet at publish; the sandbox cannot choose them.
// TS is Unix seconds. The receiver checks TS against Window and remembers each accepted Nonce until after TS plus Window, or for two Windows from its first acceptance, and checks and records it in one atomic step across its replicas.
type Request struct {
	PodUID    string `json:"pod_uid"`
	VolumeID  string `json:"volume_id"`
	Workspace string `json:"workspace"`
	Name      string `json:"name"`
	TS        int64  `json:"ts"`
	Nonce     string `json:"nonce"`
}

var namePart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`)

// ValidName reports whether name is "owner/name": two parts of 1 to 100 characters of A-Z, a-z, 0-9, dot, dash and
// underscore, each starting with a letter or a digit.
func ValidName(name string) bool {
	owner, repo, ok := cut(name)
	return ok && namePart.MatchString(owner) && namePart.MatchString(repo)
}

func cut(name string) (string, string, bool) {
	for i := 0; i < len(name); i++ {
		if name[i] == '/' {
			return name[:i], name[i+1:], true
		}
	}
	return "", "", false
}

func (r Request) valid() bool {
	return r.PodUID != "" && r.VolumeID != "" && r.Workspace != "" && r.Nonce != "" && ValidName(r.Name)
}

// Sign returns the body of the request and its signature under RequestContext.
func Sign(key *signing.Private, r Request) (body, sig []byte, err error) {
	if !r.valid() {
		return nil, nil, errors.New("attach: the request is incomplete")
	}
	if body, err = json.Marshal(r); err != nil {
		return nil, nil, err
	}
	if sig, err = key.Sign(RequestContext, body); err != nil {
		return nil, nil, err
	}
	return body, sig, nil
}

// VerifyRequest returns the request in body when sig is a signature of pub over body, the request is complete and its
// time is within Window of now. It does not check the nonce.
func VerifyRequest(pub signing.Public, body, sig []byte, now time.Time) (Request, error) {
	if len(body) > MaxBody || !pub.Verify(RequestContext, body, sig) {
		return Request{}, ErrRefused
	}
	var r Request
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if dec.Decode(&r) != nil || !r.valid() || dec.Decode(&struct{}{}) != io.EOF {
		return Request{}, ErrRefused
	}
	if d := now.Sub(time.Unix(r.TS, 0)); d > Window || d < -Window {
		return Request{}, ErrRefused
	}
	return r, nil
}

// Status is the answer of the control plane.
type Status string

const (
	// Ready carries the attach grant.
	Ready Status = "ready"
	// Denied means that the principal of the pod may not see the repository, or that the control plane refuses.
	Denied Status = "denied"
	// NotFound means that the repository does not exist.
	NotFound Status = "not_found"
	// Pending means that the control plane prepares the repository and the caller asks again after RetryAfterMS.
	Pending Status = "pending"
)

// Response is the body of the answer to a request with the HTTP status 200. Any other HTTP status is a failure of
// the control plane.
type Response struct {
	Status       Status `json:"status"`
	Grant        string `json:"grant,omitempty"`
	RetryAfterMS int    `json:"retry_after_ms,omitempty"`
}

// Binding is what an attach grant must name to be used.
type Binding struct {
	PodUID, VolumeID, Name string
}

// VerifyGrant returns the claims of an attach grant when v accepts it as an attach grant, it names b, and it expires
// within GrantLife of now.
func VerifyGrant(v *grant.Verifier, token string, b Binding, now time.Time) (grant.Claims, error) {
	c, err := v.Verify(token, now)
	if err != nil || c.Scope != grant.ScopeAttach {
		return grant.Claims{}, ErrRefused
	}
	if c.PodUID != b.PodUID || c.VolumeID != b.VolumeID || c.Name != b.Name || c.Exp > now.Add(GrantLife).Unix() {
		return grant.Claims{}, ErrRefused
	}
	return c, nil
}
