package grant

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"

	"go.majorcontext.com/motte/signing"
)

const (
	DelegationPrefix = "md1."
	// DelegationContext separates a delegation signature from every other signature of the same key.
	DelegationContext = "motte-delegation-v1"
	MaxDelegationLife = 12 * time.Hour
	// MaxDelegationBytes is the longest delegation that MintDelegation makes and ParseDelegation reads.
	MaxDelegationBytes = 10240
	MaxLabelBytes      = 128
	deviceKidPrefix    = "dk_"
	agentKidPrefix     = "ak_"
)

// ErrDelegation is the one error of a rejected delegation. It never says why.
var ErrDelegation = errors.New("grant: delegation not accepted")

// Delegation lets the key AgentKey act for Principal until Exp. The device key that Kid names signs it.
type Delegation struct {
	Kid       string   `json:"kid"`
	AgentKey  string   `json:"agent_key"`
	AgentKid  string   `json:"agent_kid"`
	Principal string   `json:"principal"`
	Scopes    []string `json:"scopes"`
	Repos     []string `json:"repos"`
	Label     string   `json:"label,omitempty"`
	Iat       int64    `json:"iat"`
	Exp       int64    `json:"exp"`
}

// OnBehalf names who a merge grant, or a write grant of another server, acts for. No other grant carries it. Device is
// empty for a person that no device key vouched for, and Agent is empty when the person acts with no agent. A write grant
// of another server has neither.
type OnBehalf struct {
	Principal string `json:"principal"`
	Device    string `json:"device,omitempty"`
	Agent     string `json:"agent,omitempty"`
	Label     string `json:"label,omitempty"`
}

// Agent returns the public key of the agent after it checks AgentKid against it.
func (d Delegation) Agent() (signing.Public, error) {
	raw, err := base64.StdEncoding.DecodeString(d.AgentKey)
	if err != nil {
		return signing.Public{}, ErrDelegation
	}
	p, err := signing.ParsePublicRaw(raw)
	if err != nil || signing.KeyID(agentKidPrefix, p) != d.AgentKid {
		return signing.Public{}, ErrDelegation
	}
	return p, nil
}

func validLabel(s string) bool {
	return len(s) <= MaxLabelBytes && !strings.ContainsFunc(s, unicode.IsControl)
}

func (d Delegation) wellFormed() bool {
	if _, err := d.Agent(); err != nil {
		return false
	}
	if !strings.HasPrefix(d.Kid, deviceKidPrefix) || d.Principal == "" || !validLabel(d.Label) {
		return false
	}
	if len(d.Scopes) == 0 {
		return false
	}
	for i, s := range d.Scopes {
		if (s != "read" && s != "write" && s != "land") || slices.Contains(d.Scopes[:i], s) {
			return false
		}
	}
	// Iat is bounded so that Exp-Iat cannot overflow.
	return d.Iat > 0 && d.Iat < 1<<40 && d.Exp > d.Iat && d.Exp-d.Iat <= int64(MaxDelegationLife/time.Second)
}

func signDelegation(s signing.Signer, d Delegation) (string, error) {
	body, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(body)
	sig, err := s.Sign(DelegationContext, []byte(payload))
	if err != nil {
		return "", err
	}
	return DelegationPrefix + payload + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// MintDelegation signs d with the device key s. It refuses a delegation that Verify would refuse for its fields.
func MintDelegation(s signing.Signer, d Delegation) (string, error) {
	if signing.KeyID(deviceKidPrefix, s.Public()) != d.Kid || !d.wellFormed() {
		return "", errors.New("grant: delegation is incomplete or too long-lived")
	}
	tok, err := signDelegation(s, d)
	if err != nil {
		return "", err
	}
	if len(tok) > MaxDelegationBytes {
		return "", errors.New("grant: the delegation is too long")
	}
	return tok, nil
}

// ParseDelegation splits text into its fields, the payload text and the raw signature. It checks no signature.
func ParseDelegation(text string) (d Delegation, payload, sig []byte, err error) {
	rest, ok := strings.CutPrefix(text, DelegationPrefix)
	p, sigText, found := strings.Cut(rest, ".")
	if len(text) > MaxDelegationBytes || !ok || !found || strings.ContainsAny(text, "\r\n") {
		return Delegation{}, nil, nil, ErrDelegation
	}
	body, err := base64.RawURLEncoding.Strict().DecodeString(p)
	if err != nil {
		return Delegation{}, nil, nil, ErrDelegation
	}
	sig, err = base64.RawURLEncoding.Strict().DecodeString(sigText)
	if err != nil {
		return Delegation{}, nil, nil, ErrDelegation
	}
	// A field that this release does not know may restrict the delegation, so it is refused and not ignored.
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if dec.Decode(&d) != nil || len(bytes.TrimSpace(body[dec.InputOffset():])) > 0 {
		return Delegation{}, nil, nil, ErrDelegation
	}
	return d, []byte(p), sig, nil
}

// Verify accepts d when device signed payload, Kid names device, the fields are complete, the life is within
// MaxDelegationLife, Iat is at most Skew ahead of now and now is before Exp.
func (d Delegation) Verify(device signing.Public, payload, sig []byte, now time.Time) error {
	if signing.KeyID(deviceKidPrefix, device) != d.Kid || !device.Verify(DelegationContext, payload, sig) {
		return ErrDelegation
	}
	if !d.wellFormed() || now.Unix() >= d.Exp || d.Iat-now.Unix() > int64(Skew/time.Second) {
		return ErrDelegation
	}
	return nil
}

func (c Claims) onBehalfValid() bool {
	o, server := c.OnBehalf, c.Aud != "" && c.Scope == ScopeWrite
	if o == nil {
		return !server
	}
	if server && (o.Device != "" || o.Agent != "") {
		return false
	}
	return (server || c.Scope == ScopeMerge) && o.Principal != "" && (o.Device != "" || o.Agent == "") && validLabel(o.Label)
}
