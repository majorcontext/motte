// Package lower is a lazy read-only file system over one commit of the version control store: the lower layer of a
// kernel overlay, with the dirty set read from the upper directory. The FUSE server builds on Linux only.
package lower

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/upperdir"
	volattr "github.com/majorcontext/motte/volume"
)

// Config is what the daemon needs to serve one commit.
type Config struct {
	Store    store.Store
	CacheDir string
	// UpperDir is the upper directory of the kernel overlay over the mount. The daemon reads the dirty set there.
	UpperDir string
	Base     gitpack.SHA // commit
	Tree     gitpack.SHA
	TreeTime time.Time
	UID, GID uint32
	Cache    *store.Cache
	NoOpen   bool
	// InodeSalt makes the inode numbers of this tree differ from those of every other tree in the same mount.
	InodeSalt string
	// Clock paces the stats record and the settle test of the upper directory walk. Nil is the real clock.
	Clock               clock.Clock
	Telemetry           tel.Telemetry
	Prefetch            bool
	PrefetchTreeEntries int
	PrefetchWait        time.Duration
	PrefetchBlobBytes   int64
	// UpperFS reads the upper directory. Nil reads UpperDir from the file system.
	UpperFS upperdir.FS
}

// Publication and ParsePublication are the volume attributes of a workspace, shared with the sandbox driver.
type Publication = volattr.Publication

var ParsePublication = volattr.ParsePublication

// ErrNoUpper is the answer of a dirty set or change token of a mount of a tree, which has no upper directory.
var ErrNoUpper = errors.New("vfs: a mount of a tree has no upper directory")

// validate refuses a config that lacks what the mount needs.
func (c Config) validate() error {
	switch {
	case c.Tree != gitpack.SHA{} && c.Base != gitpack.SHA{}:
		return errors.New("vfs: a mount serves a commit or a tree, not both")
	case c.Tree != gitpack.SHA{}:
	case c.UpperFS != nil:
	case c.UpperDir == "":
		return errors.New("vfs: the mount needs the upper directory of its overlay")
	default:
		if st, err := os.Stat(c.UpperDir); err != nil || !st.IsDir() {
			return fmt.Errorf("vfs: upper directory %s is not a directory", c.UpperDir)
		}
	}
	return nil
}
