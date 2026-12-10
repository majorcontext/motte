# Node log ownership of the raw bridge

No production caller passes `Config.NodeLog`. Until one does, the raw bridge keeps its node table in memory, and the code that opens, replaces and closes the log stays as it is. This note is the entry point for the change that starts using the log, at the takeover work of the resumable server.

## What reviews found

Three rounds of review of a first design (a mount that stages a replacement log beside the old one and renames it over the old one after the mount worked) found defects that share one cause: the VFS owns a log that outlives the mount call, so the mount cannot say who disposes of the log, the reservation and the server.

- `Close` of a VFS can close the log while a successful mount still serves requests, because disposal follows the end of the mount attempt and not the exit of the request loops. The same follows a successful mount whose later unmount fails.
- A path cleaned before its symbolic links are resolved can name another file than the one that `open` opens (`/a/link/../nodes.log`).
- A rollback that removes the log by pathname can remove another file after a parent directory moved.
- A reservation keyed by the spelling of a path does not cover a bind mount of the directory.
- A mount that fails after the server started needs a stop step that tests can reach; the stock server offers none to inject.

## Design

The mount returns a handle that owns the server, the log and the reservation together, and is the only thing that releases them.

- The handle ends when the request loops have exited: `Server.Unmount` returned nil, which waits for them, or the server ended by an external unmount or an abort, which `Serve` reports. `Server.Unmount` can return before `OnUnmount` finished, so the handle also waits for `Serve` to return. Then it closes the log and releases the reservation, in that order. A mount that fails after serving began returns the handle with the error, not nil, so the caller can retry the stop; when the stop fails the handle keeps the server, the log and the reservation, and a later `Stop` or the end of `Serve` completes the cleanup. `VFS.Close` refuses while a handle is live and reports it; it never closes a log under a server.
- The handle opens the parent directory once, resolves the path component by component with `openat` and `O_NOFOLLOW` for the last one, and creates the log with `O_EXCL` through that directory descriptor. Rollback and retirement use `unlinkat` on the same descriptor, so a move of the directory cannot redirect them. The descriptor does not stop another process from replacing the entry inside the directory, so the log directory must be private to the daemon (mode 0700, owned by it), and retirement of a log that the handle did not create stays with the caller. The reservation key is the device and inode of that directory and the file name.
- The mount never touches a file that exists. A caller that starts with an old log decides at startup whether it belongs to a dead connection, which it retires, or to a connection that it takes over, which it adopts. A refusal is an error that the caller must handle; it is never silent.
- A VFS that has a handle for a log serves one connection with it; a later mount needs a new VFS.
- Server start and stop go through a small interface that the tests replace, so a test drives a failure after the server started and a failed unmount.
- A startup failure followed by a failed stop returns the handle; a later stop, or the end of `Serve`, closes the log and releases the reservation.

## Tests the design needs

- Close during a successful mount does not close the log, and a lookup that allocates a directory id after `Close` returns still works.
- A failed unmount keeps the log open and the reservation held, and an append still succeeds afterwards.
- A path with `..` after a symbolic link, and a directory that is replaced after the file was created, open and remove the right file.
- Two directory names for one directory share one reservation.

Parked: node-log ownership (a node that adopts or retires the log of a dead connection at startup) is not built. The bookmark `node-log-ownership` keeps the design and the code; the in-process handoff keeps the same bridge and needs no log.
