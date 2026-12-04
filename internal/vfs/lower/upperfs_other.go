//go:build !linux

package lower

import "github.com/majorcontext/motte/internal/vfs/upperdir"

func defaultUpperFS(string) upperdir.FS { return nil }
