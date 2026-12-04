package lower

import "github.com/majorcontext/motte/internal/vfs/upperdir"

func defaultUpperFS(dir string) upperdir.FS { return &upperdir.OSFS{Dir: dir} }
