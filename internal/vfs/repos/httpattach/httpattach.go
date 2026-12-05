// Package httpattach is the Attacher that asks a control plane over HTTP with a signed request.
package httpattach

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/repos"
	"github.com/majorcontext/motte/signing"
)

// Client asks URL for an attach and signs the request with Key under Kid. Verifier accepts the attach grant of the
// answer.
type Client struct {
	URL       string
	Kid       string
	Key       *signing.Private
	Verifier  *grant.Verifier
	PodUID    string
	VolumeID  string
	Workspace string
	HTTP      *http.Client
	Clock     clock.Clock
}

var _ repos.Attacher = (*Client)(nil)

func (c *Client) Attach(ctx context.Context, name string) (repos.Answer, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return repos.Answer{}, err
	}
	now := clock.Or(c.Clock).Now()
	body, sig, err := attach.Sign(c.Key, attach.Request{
		PodUID: c.PodUID, VolumeID: c.VolumeID, Workspace: c.Workspace, Name: name, TS: now.Unix(),
		Nonce: base64.RawURLEncoding.EncodeToString(nonce[:]),
	})
	if err != nil {
		return repos.Answer{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		return repos.Answer{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(attach.KidHeader, c.Kid)
	req.Header.Set(attach.SignatureHeader, base64.RawURLEncoding.EncodeToString(sig))
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return repos.Answer{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, attach.MaxBody+1))
	if err != nil {
		return repos.Answer{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return repos.Answer{}, fmt.Errorf("attach: the control plane answered %d", resp.StatusCode)
	}
	if len(raw) > attach.MaxBody {
		return repos.Answer{}, errors.New("attach: the answer is too long")
	}
	var r attach.Response
	if err := json.Unmarshal(raw, &r); err != nil {
		return repos.Answer{}, fmt.Errorf("attach: the answer is no JSON: %w", err)
	}
	return repos.Interpret(c.Verifier, attach.Binding{PodUID: c.PodUID, VolumeID: c.VolumeID, Name: name}, r, clock.Or(c.Clock).Now())
}
