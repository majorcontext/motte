// Package lower is a lazy read-only file system over one commit of the version control store: the lower layer of a
// kernel overlay, with the dirty set read from the upper directory. The FUSE server builds on Linux only.
package lower

import (
	"errors"
	"fmt"
	"os"
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
	volattr "go.majorcontext.com/motte/volume"
)

// Config is what the daemon needs to serve one commit.
type Config struct {
	Store    store.Store
	CacheDir string
	// Trees is the tree cache of the mount when Cache is nil. Nil gives the mount one of its own.
	Trees *store.TreeCache
	// CacheScratch, when set, makes the daemon follow a node cache that another process owns: it reads the sealed
	// segments of CacheDir, keeps what it fetches in this private directory and writes nothing in CacheDir until
	// PromoteCache returns nil. It lies beside CacheDir, and the cache removes it when the last cache that follows closes.
	CacheScratch string
	// UpperDir is the upper directory of the kernel overlay over the mount. The daemon reads the dirty set there.
	UpperDir string
	Base     gitpack.SHA // commit
	Tree     gitpack.SHA
	TreeTime time.Time
	// Layer serves every entry of Tree, for a workspace layer: a tool cache can hold a repository of its own. Any other
	// mount leaves out the entries of gitpack.ControlName.
	Layer    bool
	UID, GID uint32
	Cache    *store.Cache
	NoOpen   bool
	// InodeSalt makes the inode numbers of this tree differ from those of every other tree in the same mount.
	InodeSalt string
	// Clock paces the stats record and the settle test of the upper directory walk. Nil is the real clock.
	Clock     clock.Clock
	Telemetry tel.Telemetry
	Prefetch  bool
	// LayerKey is the key of the layer that Tree is, or empty when it is not known. The prefetch reads the chunks of the
	// layer, and builds them when it has none.
	LayerKey            string
	PrefetchTreeEntries int
	PrefetchWait        time.Duration
	PrefetchBlobBytes   int64
	// Bridge selects the FUSE server of the mount: BridgeFS (empty is the same), the go-fuse node bridge, or BridgeRaw.
	Bridge string
	// NodeLog is the path of the file that records the node ids that the raw bridge issues. Empty keeps them in memory.
	NodeLog string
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
