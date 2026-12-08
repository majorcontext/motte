//go:build !linux

package lower

import "go.majorcontext.com/motte/internal/vfs/upperdir"

func defaultUpperFS(string) upperdir.FS { return nil }
