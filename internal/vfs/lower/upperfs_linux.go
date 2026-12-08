package lower

import "go.majorcontext.com/motte/internal/vfs/upperdir"

func defaultUpperFS(dir string) upperdir.FS { return &upperdir.OSFS{Dir: dir} }
