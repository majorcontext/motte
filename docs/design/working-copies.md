# Several working copies of one workspace

Status: design, not built. Scope: the node daemon (`internal/vfs/...`, `cmd/motte-vfsd`), the public `volume` attributes, the jj backend (`jj/`), and one column of the `workspaces` row. The store routes, the grants and the claim do not change.

## Problem

`git worktree` gives one repository several checkouts. jj has the same concept: `jj workspace add` makes a second working copy that shares the repo (the op log, the commits, the bookmarks) with the first. A motte workspace today serves exactly one working copy: one claim, one mount, one jj workspace named `default`. An agent that wants a second checkout, for example to run a long test on one change while it edits another, must clone again into ordinary disk, which copies the whole tree and does not survive the end of the pod.

The goal: a second working copy of the same claimed workspace, at another path, over the same read-only lower data and node cache, so that it costs almost no disk and appears without a clone or a checkout copy. Its edits are stored in motte with the same rules as the first working copy, so it survives the end of the pod. jj and motte agree on which working copies exist.

## What exists today

### One daemon serves many claims, one claim per volume

- The CSI plugin keeps a map of volumes and serves each publish on its own: each workspace volume gets its own store client, node cache handle, control server and socket (`internal/vfs/csi/csiworkspace.go:66-111`). The decoded trees go to one shared cache (`csiworkspace.go:94`, `cache.Trees = store.SharedTrees`; see Mount mode in `docs/architecture.md`, line 1112), and the blob cache is one directory for the whole node.
- The control socket directory is a hash of the pod UID and the workspace (`internal/vfs/csi/csi.go:122-124`), so one pod can hold two workspace volumes of two different claims and gets two sockets. A second volume of the same workspace in the same pod fails with `FailedPrecondition` (`csi.go:296-303`; `docs/architecture.md` line 1147).
- A control server serves exactly one `ctl.Workspace`: one dirty set, one token, one change list (`internal/vfs/ctl/server.go:28-34`, `:42-53`). The ops are fixed in `knownOps` (`server.go:195-200`).
- A claim is a control-plane route with the scope `operator` (`internal/server/control.go:20-22`). The node daemon holds only `node` grants, so nothing inside a pod can claim a new workspace.
- The op heads are stored per motte workspace: `op_heads(workspace_id pk ...)` (`docs/architecture.md` line 623) and `meta.Store.OpHeads(ws)` / `SwapOpHeads(ws, epoch, ...)` (`meta/meta.go:227-231`). The row `workspaces` holds one `op` and one `snapshot` (`meta/meta.go:80-84`).

So one pod and one daemon can hold more than one claim: two workspace volumes of two claims in one pod work today. Each is a separate jj repo with its own op log, which is a second clone and not a second working copy.

### jj on the motte backend

- The repo directory has one socket record: `store/ctl_sock` and `store/workspace` (`jj/src/ctl.rs:44-90`). The working copy finds its daemon through the store of the repo, not through its own state (`jj/src/wc.rs:200-208`). Every jj workspace of one repo directory would therefore read the dirty set of the same mount.
- `VfsWorkingCopyFactory::init_working_copy` refuses unless `jj motte init` set the mount (`jj/src/wc.rs:293-320`), and `main.rs` registers the factory with `init: None` (`jj/src/main.rs:173-176`).
- The binary already installs a dispatch hook for every command (`jj/src/main.rs:182`, `command_lock::hook`).

Probes in a running workspace of this repository (jj 0.47.1 with the motte shims, a real daemon over the CSI mount):

| Command | Result |
|---|---|
| `jj workspace list` | `default` only. |
| `jj workspace add /scratch/probe1 --name probe1` | Fails: `motte-vfs working copy must be created with jj motte init / missing --mount`. But jj commits the operation `add workspace 'probe1'` before it calls the factory, and the op-heads update publishes it: the daemon answers `opheads` with generation 3 and the new head. The view now names `probe1` with a working-copy commit, and the directory holds a `.jj` with a `repo` link and an empty `working_copy`. This is a defect: a failed command changes the shared op log. |
| `jj st` in the half-made directory | Fails: `Cannot access .jj/working_copy/type`. |
| `jj workspace update-stale` in that directory | Fails the same way. |
| `jj workspace forget probe1` | Works. It is a pure view operation; the op-heads update publishes generation 4. The directory stays, as in stock jj. |
| `jj workspace update-stale` in `default` | Works: `Attempted recovery, but the working copy is not stale.` The checkout path that it uses is the same as `jj checkout` in a mount. |

No probe corrupted data. The probe workspace was forgotten and its directory deleted.

## Decision

A working copy is a jj workspace of a claimed motte workspace. One claim is one jj repo: one op log, one set of op heads, one epoch fence. A claim has one or more working copies. The working copy `default` is the mount of the workspace volume, as today. Each other working copy is a merged view (the tree of its base commit under its own upper) that the same daemon serves at `<root>/<name>`, where `<root>` is a directory that the daemon serves for the claim.

### Rejected: one claim for each working copy

This is the model of "another claim on the same repo". It is rejected for three reasons that come from the code:

1. A claim needs an `operator` grant (`control.go:20`). An `add` from inside the pod would need a call to the control plane, which couples the feature to a caller. motte would not own the command.
2. The op heads are per claim (`meta.go:227-231`). Two claims are two op logs, so they are two jj repos. `jj workspace list` would not show the other, a commit made in one would not be in the view of the other until a ref moves, and `jj workspace update-stale` would have nothing to recover. This is a second clone with a shared blob cache. It exists today: two workspace volumes of two claims in one pod.
3. The fence would be per working copy. Two claims are two independent clones, which is correct for two agents, but one agent that loses one claim to another host keeps writing through the other, so the two checkouts of one task no longer move together.

### Rejected: one more workspace volume for each working copy

A pod gets its volumes when it starts. A working copy that a command adds at run time cannot be a new volume of a running pod. A caller could add one volume for each working copy at the next start of the pod, but then `add` takes effect only after a restart.

## Design

### Model

| Concept | Owner | Lifetime |
|---|---|---|
| Claim (workspace ID, epoch) | Control plane, as today | Until delete |
| Op log and op heads | Claim, as today | Claim |
| Working copy `default` | The workspace volume | Volume |
| Working copy `<name>` | The daemon of the claim, at `<root>/<name>` | From `add` until `forget`; the pod end suspends it, the next restore resumes it |
| Name of a working copy | The jj view (`wc_commit_ids`) | The op log |

The jj view is the source of truth for which working copies exist. The daemon serves a working copy only while the view names it. Rule: after any command of the jj binary ends, the set of names that the daemon serves equals the names of the head view, except for one transient name during an `add` or a `forget` (see Order of steps).

A name is the jj workspace name and also a path element, so it uses the rule of a workspace ID: 1 to 64 characters of `A-Za-z0-9_-`, not `default`.

### The root

The root is a directory that the daemon serves for one claim. Each working copy is a child of it. Two transports implement the root behind the existing seam `transport.Transport` (`internal/vfs/transport/transport.go:18-30`):

1. Overlay root. The daemon mounts the lower FUSE layer and a kernel overlay for each working copy at `<root>/<name>`, exactly as it mounts the volume today. This needs a mount namespace in which a mount that the daemon makes after the start of the processes is visible to them. `motte-vfsd mount` on a host has one: it takes a new flag `-wc-root`.
2. Merged root. The daemon mounts one FUSE file system at the root when the root is published, and serves each child as a `merged.FS` (`internal/vfs/merged`, the user-space merged view of the macOS workspace) over its own `upperstore`. A new working copy is a new child directory of a mount that exists already, so it needs no new mount. This is the transport for a pod whose runtime does not show later host mounts to the container, such as a user-space kernel sandbox. The repos volume uses the same pattern: one FUSE mount whose children appear on demand (see Repos volume).

The CSI plugin publishes a root volume with the attributes `volume=wc-root` and `workspace` (the claim), in either order with the workspace volume, as the control socket volume does. It always uses the merged root, because the plugin cannot know whether the runtime of the pod propagates mounts. A pod has at most one root volume for each workspace. Without a root volume, `wcadd` answers `unknown_op`, so a caller that does not want the feature changes nothing.

A merged child serves the same dirty set as an overlay: `merged.FS` implements `ctl.Workspace` with the dirty-set rules of the overlay scan (see Merged file system). The jj working-copy shim therefore needs no second code path.

### Control protocol

The control socket of the claim serves every working copy of the claim. No new socket is made: one socket keeps one trust boundary and one place where the shim looks, and the claim-level ops must stay on one server anyway.

- New optional field `wc` (a name) on the ops that belong to one working copy: `token`, `dirty`, `changes`, `stats`, `layerpack`, `layerstate`, `layermounts`. A missing `wc` and `wc: "default"` mean the volume mount. An unknown name answers `invalid_request`.
- The ops of the store (`get`, `put`, `putbatch`, `getbatch`, `readblob`, `blob*`, `has`, `walk`, `opheads`, `refs`, `swapref`, `putop`, `getop`, `workspace`, `rebind`, `whoami`) belong to the claim and ignore `wc`.
- `wcadd {wc, commit}` serves a working copy at `<root>/<wc>` on the tree of `commit`. A repeat with the same `commit` answers success and changes nothing, so a restore can retry. A repeat with another commit answers `invalid_request`. It answers `{path}`.
- `wcforget {wc}` stops serving the working copy and deletes its upper state. It answers `busy` while a handle of the kernel is open in the child, unless `force` is true. A repeat answers success.
- `wclist` answers `{wcs: [{wc, commit, path}]}`, with `default` first.

Compatibility. A daemon released before this design ignores the unknown field `wc` and would answer the dirty set of `default` to a request for another working copy. The shim therefore calls `wclist` before it sends a `wc`, and refuses to load a working copy other than `default` when the daemon answers `unknown_op`. The state file of `default` has no `wc` field, so a shim of this design loads every existing state.

### Claim and epoch fence

All working copies of a claim share the epoch cell of the claim (`ctl.NewEpoch`, `csiworkspace.go:87`): the node grants of every working copy name the same workspace and epoch. `rebind` raises the cell for all of them. A claim at a higher epoch by another host fences every working copy of the claim at once, which is right because they share one op log. No store write names a working copy, so the fence needs no change.

### Op heads

Shared, as in jj: one op log for the claim, stored in the existing `op_heads` row of the claim. Two working copies that run commands at the same time are two writers of one op-heads row. The update already handles that: on `vcs_generation_conflict` it reads the winning heads and applies itself again, and it never overwrites a head of another writer (see Op heads in `docs/architecture.md`). jj merges the concurrent operations as it does for two stock workspaces. One swap costs a store round trip (about 40 ms in the measured pod: 43 `opheads` calls in 1.71 s), so the contention window is short.

### jj commands

`jj motte workspace add <name> [--revision REV] [--link PATH]`, `jj motte workspace list`, `jj motte workspace forget <name> [--wait[=TIMEOUT]] [--force]`.

`add` makes the working copy at `<root>/<name>`. `--revision` picks the parent, as for `jj workspace add` (default: the parents of `@` of the current working copy). `--link PATH` also writes a symlink at `PATH` to `<root>/<name>`, so a tool that wants a sibling directory gets one. jj records the real path in its workspace store.

The dispatch hook maps the stock commands:

- `jj workspace add DEST [--name N] [-r REV]` runs `add` when `DEST` is `<root>/<N>`, or when `DEST` is free and outside the root (then `DEST` becomes the link). It refuses everything else before any operation, with a message that names `jj motte workspace add`. This removes the defect of the probe: no failed `add` publishes an operation.
- `jj workspace forget N...` runs the stock forget and then `wcforget` for each name.
- `jj workspace rename` refuses for every working copy, `default` included: `default` names the volume mount and the protocol fallback, and any other name is also the path. A later design can add an identity migration.
- `jj workspace update-stale` and `jj workspace root` need no change.

Lifecycle lock. `add`, `forget`, `restore` and the reconcile step of `flush` hold one claim-wide lifecycle lock, `motte_lifecycle.lock` in the repo directory, exclusive, from the check to the end. So two adds of one name, an add and a flush, or a forget and a restore never interleave. `wcadd` also carries a random `owner` token that the daemon stores with the child, and `wcforget` of a rollback names that token, so a rollback never removes a child that another command made.

Order of steps of `add`, so that no failure leaves a view name without a working copy:

1. Check: the daemon answers `wclist`, the name is free in the head view and in `wclist`, the count is under the limit.
2. Start a transaction and create the working-copy commit of the name on the parents. The commit and its tree reach the store through the backend (the objects go before any pointer).
3. `wcadd {wc, commit}` with that commit. The new view has exactly the tree of the commit, so a snapshot finds no change.
4. Write the jj state of the working copy: a `.jj` directory next to the `.jj` of `default` (outside the mount, as today), holding `repo` (the path of the shared repo directory) and `working_copy/motte_wc.json` with the operation, the tree, the mount path and `wc`. Write the link `<root>/<name>/.jj` to it. The dirty set skips `.jj` at the root of a view.
5. Commit the transaction. The op-heads update publishes it.

A failure in steps 2 to 4 drops the transaction and calls `wcforget` with the owner token. Step 5 can end in three ways. A swap that the daemon refused with a coded answer did not take effect: the command removes the child. A swap that succeeded: done. A swap whose answer was lost may have taken effect (see Op heads, the intent file): the command keeps the child and fails, and the reconcile resolves the intent first, by the same rule as the op-heads update, and only then compares names.

Reconcile. Under the lifecycle lock, `restore` and `flush` compare `wclist` with the head view, after every pending intent is resolved. A child that the view does not name and that no pending intent can name is removed. A command that dies between steps therefore leaves at most one child that the next reconcile removes, and never a view name without a child that the next restore cannot add.

### Locks

Today every command holds a shared flock on `motte_command.lock` of the repo directory through its dispatch (`jj/src/command_lock.rs:110-132`), and `jj motte snapshot` holds it exclusive. With several working copies, a snapshot of one working copy would block the commands of every other one. Two levels fix this, always taken in this order: the repo lock, then the working-copy lock (`working_copy/motte_command.lock`), then the lifecycle lock. An ordinary command takes the repo lock shared and the lock of its own working copy shared. `jj motte snapshot` takes the repo lock shared and the lock of its working copy exclusive, so it waits only for commands of its own working copy. `jj motte follow` and `jj motte flush` take the repo lock exclusive, so they still exclude every command of every working copy, as `docs/architecture.md` requires today. A test runs a command in one working copy and a flush in another and checks that the flush waits. `jj motte push` and `jj motte fetch` to a git origin take the repo lock exclusive too, because the transport repository `motte_git` is one directory in the repo (`jj/src/push_git.rs:55`).

### Snapshot and flush

The daemon has no snapshot timer; the caller runs `jj motte snapshot` on its own schedule. `jj motte snapshot --all` snapshots each working copy whose token changed since its last snapshot. The token is cheap (the measured `dirty` of an unchanged merged view takes about 10 µs), so a timer over 16 working copies adds no load.

`jj motte flush` snapshots every working copy, stores every object, publishes the op heads once and then reports. The report (the `workspace` op, `PutWorkspace`) gains one field, `working_copies: [{name, commit}]`, the mount commit of each working copy other than `default`, with the mount-commit rule that `publish` uses for a conflicted working copy. The store keeps it in a new column `workspaces.working_copies` (JSON, at most 16 entries), written by the same `Report` and `Flush`, in the same statement and under the same ordering rule as `op` and `snapshot`, so the three values move as one tuple. Absent and empty differ on the wire: an absent field (a client of an older release) leaves the stored list as it is, and an empty list clears it. Every write is fenced as `Report` is today (epoch, `deleted_at`, the repo tombstone). The repository purge scrubs the column with the other fields of a workspace row (`meta/sqlite/delete.go:131`, `meta/d1/delete.go:145`, and the PostgreSQL scrub). The GET route answers 410 `vcs_workspace_deleted` for a deleted workspace, 404 for an unknown one, and 404 for a workspace of a deleted repository. The claim answer returns it. A new route `GET /v1/workspaces/{id}` (scope `operator`) answers `{epoch, op, snapshot, working_copies}`, so a control plane can show the working copies without a claim.

### End of the pod and restore

The working copies of a claim end with the pod, as `default` does. The upper of an overlay root and the upper store of a merged root live in the state directory of the volume and are deleted at unpublish. Edits since the last flush are lost, with the same loss budget as `default` (see Subcommands).

On the next start, the caller publishes the workspace volume at `snapshot`, as today, and the root volume when the claim answer lists working copies. `jj motte restore` (or the rebuild of a flush) already reads the head view. Two cases differ:

- Cold restore: the daemon serves no child of the name. Restore calls `wcadd` at the mount commit that the report recorded for the name (the column below), or at the working-copy commit when the report has none, and writes its jj state as `restore` does for `default`, including the adoption of the conflict markers of a conflicted working copy (`jj/src/restore_cmd.rs:602-632`).
- Live adoption: the daemon still serves the child, for example after the `.jj` was lost. The base of a live child is fixed at its `wcadd` and differs from the head working-copy commit after a snapshot, and its upper holds the edits since. Restore never calls `wcadd` again for it: it reads the base from `wclist`, sets the jj state of the child to that base, and lets the next snapshot record the upper against it, as the rebuild of `default` does today. An unfinished checkout in a child is recovered as `update-stale` recovers `default`. Restore is eager: each `wcadd` costs about 10 ms of daemon time (measured below), and the lower layers share the tree cache. A lazy attach on first lookup, as the repos volume does, is possible later, but it would need the daemon to read the op log, which it does not today.

A view name whose working copy cannot be restored, because the pod has no root volume, stays in the view. `jj motte workspace list` shows it as `not served`. A command in it fails with a message that names the root volume. `forget` removes it.

### Forget and cleanup

`forget` quiesces the child before it changes the view. Under the lifecycle lock it calls `wcforget {wc, prepare: true}`: the daemon refuses new opens in the child and answers `busy` while a kernel handle is open, and then changes nothing, so a refused forget leaves the view and the child as they were. With `force`, open handles answer `EIO` from then on. After a prepared answer, the command snapshots the child, commits the view change, and calls `wcforget {wc}`: the daemon detaches the child (unmounts the overlay and the lower, or removes the child of the merged root), closes its lower and deletes its upper state. A crash after the prepare and before the view change leaves a prepared child that the view still names; the next reconcile reopens it. The jj state directory of the working copy and the link of `--link` are deleted last. The objects of its commits stay in the store, as every object does. `default` cannot be forgotten through these commands.

### Limits

- At most 16 working copies for each claim, `default` included. `wcadd` of a 17th answers `invalid_request`. The figure matches the other per-workspace caps (16 layer rows, 16 layer pack states).
- Memory: a merged child keeps one node object for each path that the kernel holds, about 320 bytes each (measured: 4.8 MiB for 15,904 nodes), released when the kernel forgets them. Trees are shared through the tree cache of the node, and blobs through the blob cache, so a second working copy on a nearby commit reads almost nothing from the store.
- Disk: an unchanged merged child holds 20,574 bytes in 8 files (the upper store). An unchanged overlay child holds the `base` record (41 bytes) and two empty directories. The jj state of a working copy is about 400 bytes.
- Workspace layers: in the first version, only `default` mounts layers. A merged child mounts none, because `merged.FS` has no layer stack yet. A child therefore runs its install in full.

## Cost

Measured with the `direct` transport (the in-process `merged.FS` of the merged root, no kernel) over one node cache and an in-memory store, on the tree of this repository, Linux amd64 in a sandboxed pod. Two attachments of one tree, one after the other. The store was in memory, so the numbers are daemon time and memory, without network.

| Tree | Step | First working copy | Second working copy |
|---|---|---|---|
| 838 files, 156 dirs, 5.4 MB | attach | 12.2 ms | 12.2 ms |
| | `dirty` (no change) | 10 µs | 11 µs |
| | walk of every name | 1.1 ms | 1.1 ms |
| | read of every file | 187 ms | 41 ms (blobs from the node cache) |
| | heap after the read | 458 KiB | +384 KiB |
| 13,408 files, 2,496 dirs, 86 MB (16 copies of the tree under prefixes) | attach | 10.1 ms | 9.7 ms |
| | `dirty` (no change) | 10 µs | 10 µs |
| | walk of every name | 20.1 ms | 21.2 ms |
| | read of every file | 800 ms | 625 ms |
| | heap after the walk | 4.8 MiB | +4.8 MiB |
| | upper state, no change | 20,574 B in 8 files | 20,574 B in 8 files |

In the same pod, on the real kernel overlay mount of `default`, `jj st` with no change took 68 to 70 ms, and `jj --ignore-working-copy st` 61 ms, so the snapshot part of a command is about 8 ms and the rest is jj start and repo load. A second working copy shares the repo directory and the index, so its first `jj st` costs the same.

Not measured here: a merged child through a real FUSE mount, and an overlay child through a real kernel mount, because the pod has no `CAP_SYS_ADMIN`. Step 2 of the plan measures the merged root with `internal/vfs/fsbench` against the overlay of `default`. FUSE writes go through the daemon, so a build-heavy working copy will write more slowly on a merged root than on an overlay; the step reports by how much.

## Native and git-imported repositories

The design is for native repositories and does not depend on the prefix of the repository. A working copy belongs to a claim, and a claim names its repository. Nothing in the daemon or in the store reads the kind of repository.

A repository that came from a git origin (`motte-vfsd import`, `jj motte fetch` from a git URL) needs one thing: the transport repository `motte_git` and the origin configuration are in the shared repo directory, as in jj, so every working copy pushes and fetches through the same one. The exclusive repo lock of push and fetch (see Locks) keeps two of them from writing it at once. Nothing else differs.

## Plan

Each step lands alone, with its contract test written first, and updates `docs/architecture.md` in the same change.

1. Refuse `jj workspace add` before any operation. The dispatch hook refuses the command with a message, until step 4 maps it. Test (`jj/tests`): `jj workspace add` in a mount fails and the op heads and the op log are unchanged. This fixes the defect of the probe on its own.
2. Merged root transport (`internal/vfs/transport/fusemerged`): one FUSE mount, children of `merged.FS`, `Attach` and `Detach` of a child. The root is not enumerable: a `readdir` of the root answers `ENOTSUP`, as the repos volume does (`internal/vfs/repos/fs.go:161-178`), because a sandbox that caches a listing answers `ENOENT` for every later name without asking (see Repos volume); `wclist` is the discovery. A lookup of a name that is not served answers `ENOENT` with no negative cache time. A removed and added name gets a new inode generation, so a stale handle answers `ESTALE`. Test: `transporttest.Run` for a child (skipped without FUSE privileges, as the overlay conformance is), and a test that two children of one root have separate dirty sets and tokens. Benchmark: `fsbench` against the overlay.
3. Daemon registry and ops: `wc` field, `wcadd`, `wcforget`, `wclist`, the limit, the root volume (`volume=wc-root`) in the CSI plugin. Tests: the ctl conformance answers the dirty set of the named child; an unknown `wc` answers `invalid_request`; `wcadd` repeat is idempotent; `wcforget` deletes the upper state; a pod with a root volume but no workspace volume refuses `wcadd`; unpublish of the root detaches every child.
4. Flush, restore and the jj commands, in one change, because a working copy must not exist before its edits survive the end of the pod. First the meta part, which can land alone: the `working_copies` column (a migration for PostgreSQL, SQLite and D1), with `meta` conformance cases for the ordering rule, absent versus empty, a lost epoch, a deleted workspace, a deleted repository and the purge scrub. Then the jj part: `jj motte workspace add`, `list`, `forget`, the mapping of the stock commands, `wc` in the state file and in the working-copy ops, the `wclist` check, the lock levels, the lifecycle lock, `snapshot --all`, the flush of every working copy, the report field, the claim answer, `GET /v1/workspaces/{id}`, cold restore and live adoption. Tests (`jj/tests` with a real daemon): `add`, edit a file in the child, `jj st` in each working copy shows only its own change; a commit in one is in the view of the other; two adds of one name at once make one child; a flush during an add; a lost swap answer at step 5; a forget with an open handle changes nothing; a rename of `default` is refused; add a child, edit, flush, unpublish both volumes, publish them again, restore: the child serves its edit, and `jj workspace list` and `wclist` agree; a lost `.jj` with a live child keeps its edits; a served name that the view lacks is removed at reconcile.
5. Overlay root for `motte-vfsd mount -wc-root`, with the overlay conformance (skipped without privileges). This is the only step that the first version may defer.

## Decisions on the open questions

1. Later node mounts in the sandbox: the first version assumes that the runtime does not show them, because a user-space kernel sandbox sets up its binds when the sandbox starts. The CSI plugin uses the merged root. If the `fsbench` measurement of step 2 shows the merged root too slow for a build-heavy working copy, a measurement on a candidate node decides again.
2. Layers for a merged child: not in the first version.
3. A forget of a child with open handles: refuse by default, with an error that names the open paths and the count of handles. `--wait[=TIMEOUT]` waits for the handles to close, up to the timeout (default 60 seconds), and then refuses with the same error. A forget never waits without the flag. `--force` stays as defined in Forget and cleanup.

## Review

An architecture review of the first draft returned APPROVE_WITH_CHANGES with eight findings. This version resolves them: the lock levels keep the exclusion of flush and follow over every working copy; a claim-wide lifecycle lock, owner tokens and a reconcile after the resolution of pending intents make add and forget safe under concurrency and lost answers; forget quiesces the child before it changes the view; restore separates cold restore from live adoption and keeps the base of a live child; the merged root is not enumerable; the `working_copies` column defines absent versus empty, the fences, the purge scrub and the deleted cases of the GET route; `default` cannot be renamed; and the jj commands land together with flush and restore, with the overlay root as a separate step.
