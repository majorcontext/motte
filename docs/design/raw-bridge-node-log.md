# Node log ownership of the raw bridge

`Config.NodeLog` names the file that records the node ids of a raw mount. No production caller sets it yet.

## Contract

- `createLog` opens the parent directory once, by the path as written, so `..` after a symbolic link names what the kernel resolves. It requires that the directory is owned by the process and closed to group and others. It creates the file with `O_EXCL|O_NOFOLLOW` through that descriptor and never touches a file that exists.
- One reservation keyed by the device and inode of the directory and the file name covers every name of the directory.
- `mountRaw` owns the log and the reservation until `Serve` has returned, then closes the log and releases the reservation, in that order. A failure before serving removes the file it created through the directory descriptor and reports an unlink error with the cause. `MountFUSE` returns the server with the error when the mount fails after serving began; a failed unmount never makes a caller wait.
- `VFS.Close` while a raw mount is live records the request and returns; the mount runs the teardown when its server has ended. `Closed` is closed when the teardown is done. A caller waits on it only after its server has ended. Later mounts on a closing VFS fail.
- A VFS with a node log serves one connection. A mount that failed before serving does not use it up.

## Future work

Takeover of a log by a later process and retirement of a log of a dead connection are decisions of the caller at startup and are not part of this change; when `motte-vfsd` starts using `NodeLog`, it must decide at startup whether an old log belongs to a dead connection (retire it) or to one that it takes over (adopt it), and never fail the mount silently. The directory of the log must be private to the daemon: the descriptor pins the directory, not the entries in it.
