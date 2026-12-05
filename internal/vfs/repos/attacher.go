// Package repos serves the read-only repos volume: one file system that shows each repository that a control plane
// lets the pod see, attached on its first lookup.
package repos

import (
	"context"
	"fmt"
	"time"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
)

// Attacher asks the control plane to attach one repository by name ("owner/name"). The package owns the interface.
//
// An Answer with the status Ready carries the claims of an attach grant that the implementation has verified for the
// pod and the volume of the attacher, the name that was asked for, and the clock. Any other status carries no claims.
// An error means that the control plane could not be asked or its answer was unusable; the caller may ask again.
type Attacher interface {
	Attach(ctx context.Context, name string) (Answer, error)
}

// Answer is the result of one Attach.
type Answer struct {
	Status attach.Status
	// Claims are set when Status is Ready.
	Claims grant.Claims
	// RetryAfter is set when Status is Pending; it is zero when the control plane gave no hint.
	RetryAfter time.Duration
}

// maxRetryAfterMS bounds the hint of a control plane: one hour.
const maxRetryAfterMS = 3_600_000

// Interpret turns the answer of a control plane into an Answer. It verifies the grant of a Ready answer.
func Interpret(v *grant.Verifier, b attach.Binding, r attach.Response, now time.Time) (Answer, error) {
	switch r.Status {
	case attach.Ready:
		claims, err := attach.VerifyGrant(v, r.Grant, b, now)
		if err != nil {
			return Answer{}, err
		}
		return Answer{Status: attach.Ready, Claims: claims}, nil
	case attach.Denied, attach.NotFound:
		return Answer{Status: r.Status}, nil
	case attach.Pending:
		return Answer{Status: attach.Pending, RetryAfter: time.Duration(min(max(r.RetryAfterMS, 0), maxRetryAfterMS)) * time.Millisecond}, nil
	}
	return Answer{}, fmt.Errorf("attach: unknown status %q", r.Status)
}
