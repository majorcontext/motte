package memattach_test

import (
	"errors"
	"testing"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/internal/vfs/repos"
	"github.com/majorcontext/motte/internal/vfs/repos/attachtest"
	"github.com/majorcontext/motte/internal/vfs/repos/memattach"
)

type control struct{ a *memattach.Attacher }

func (c control) Respond(name string, r attach.Response) { c.a.Set(name, r) }
func (c control) Fail(name string)                       { c.a.Fail(name, errDown) }

func TestAttacherConformance(t *testing.T) {
	t.Parallel()
	attachtest.Run(t, func(t *testing.T, env attachtest.Env) (repos.Attacher, attachtest.Control) {
		clk := quartz.NewMock(t)
		clk.Set(env.Now)
		a := &memattach.Attacher{Verifier: env.Verifier, Binding: attach.Binding{PodUID: env.PodUID, VolumeID: env.VolumeID}, Clock: clk}
		return a, control{a}
	})
}

var errDown = errors.New("the control plane is down")
