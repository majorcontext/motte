//go:build linux && (amd64 || arm64)

package fuseoverlay

import (
	"context"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

type intreeMount interface {
	fuseServer
	Export(context.Context) (*lower.Exported, error)
}

func (l *fuseLower) mountIntree(ctx context.Context, dir string) error {
	log := dir + ".nodes"
	l.v.SetNodeLog(log)
	in, err := l.v.MountIntree(ctx, dir, lower.MountOpts{DefaultPermission: true, DirectMount: true})
	if err != nil {
		return err
	}
	in.Watch(l.tel, &l.dead)
	l.srv, l.log = in, log
	return nil
}
