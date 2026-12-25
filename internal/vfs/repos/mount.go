//go:build linux

package repos

import (
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

const mountName = "motte-repos"

// MountType is the file system type of a repos mount in mountinfo.
const MountType = "fuse." + mountName

// Mount mounts the file system read-only at target through the host kernel FUSE. directMount mounts with mount(2),
// which needs CAP_SYS_ADMIN; otherwise it runs fusermount. A server that comes with an error needs its unmount.
func (f *FS) Mount(target string, directMount bool) (*lower.Server, error) {
	entry := ttl
	opts := &fs.Options{
		MountOptions: fuse.MountOptions{
			AllowOther: true, FsName: mountName, Name: mountName,
			MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, DirectMount: directMount,
			Options: []string{"default_permissions"},
		},
		EntryTimeout: &entry, AttrTimeout: &entry, NegativeTimeout: &entry,
	}
	if directMount {
		opts.DirectMountStrict = true
		opts.DirectMountFlags = syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_RDONLY
	} else {
		opts.Options = append(opts.Options, "ro")
	}
	return lower.Serve(fs.NewNodeFS(f.Root(), opts), target, &opts.MountOptions)
}
