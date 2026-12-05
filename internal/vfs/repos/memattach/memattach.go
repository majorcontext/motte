// Package memattach is the Attacher over a table of answers in memory. It stands for the control plane in tests of
// the consumers and is the second implementation of the seam.
package memattach

import (
	"context"
	"sync"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/repos"
)

// Attacher answers from Responses and Errors. A name in neither is not found. Delay, when set, is called before each
// answer and can block, so a test holds an attach open.
type Attacher struct {
	Verifier *grant.Verifier
	Binding  attach.Binding
	Clock    clock.Clock

	mu        sync.Mutex
	responses map[string]attach.Response
	errs      map[string]error
	calls     map[string]int
	Delay     func(ctx context.Context, name string) error
}

var _ repos.Attacher = (*Attacher)(nil)

// Set makes the answer for name.
func (a *Attacher) Set(name string, r attach.Response) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.responses == nil {
		a.responses = map[string]attach.Response{}
	}
	a.responses[name] = r
	delete(a.errs, name)
}

// Fail makes name fail with err.
func (a *Attacher) Fail(name string, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.errs == nil {
		a.errs = map[string]error{}
	}
	a.errs[name] = err
}

// Calls returns how many times name was asked.
func (a *Attacher) Calls(name string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls[name]
}

func (a *Attacher) Attach(ctx context.Context, name string) (repos.Answer, error) {
	a.mu.Lock()
	if a.calls == nil {
		a.calls = map[string]int{}
	}
	a.calls[name]++
	r, ok := a.responses[name]
	err := a.errs[name]
	delay := a.Delay
	a.mu.Unlock()
	if delay != nil {
		if derr := delay(ctx, name); derr != nil {
			return repos.Answer{}, derr
		}
	}
	if err := ctx.Err(); err != nil {
		return repos.Answer{}, err
	}
	if err != nil {
		return repos.Answer{}, err
	}
	if !ok {
		return repos.Answer{Status: attach.NotFound}, nil
	}
	return repos.Interpret(a.Verifier, attach.Binding{PodUID: a.Binding.PodUID, VolumeID: a.Binding.VolumeID, Name: name}, r, clock.Or(a.Clock).Now())
}
