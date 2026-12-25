# Shared read-only tool layers per node

Status: design note, revision 4 (after three rounds of architecture review). Phase 1 is approved for build; phases 2 to 4 wait for the numbers of phase 1. It extends "Workspace layers" of `docs/architecture.md`.

## Problem

A sandbox on a node installs the same read-only content again and again: the Go module cache, the toolchains, `node_modules`, a package store. Each sandbox pays three times: the disk of its writable layer, the memory of its page cache, and the time of the first install or download. One development sandbox with a Go repository and `GOCACHEPROG` on holds:

| Directory | Size | Files |
| --- | --- | --- |
| module cache | 1.9 GiB | 39,800 |
| local build cache | 3.7 GiB | 27,800 |
| Go toolchain | 0.24 GiB | 15,700 |
| `node_modules` of a pnpm project (earlier measurement) | 0.32 GiB | 21,600 |

## What exists

- A workspace layer is a git tree in the object store of the repository with one immutable row in `layers`, keyed by `layerkey` (platform, mount path, roots, tool versions, the SHA of each input file). The first writer of a key wins. `PUT /v1/vcs/layers/{key}` checks that every object of the tree exists. A commit declares layers in `.motte/layers.json`, and the daemon computes the key from the files of the commit.
- The plugin mounts each layer as a read-only FUSE lower (`lower.Config.Tree`) at `<vol>/layer<i>` under the overlay of the workspace. `<vol>/layers` records the keys that a volume mounted.
- The workspaces of a node share one blob cache directory. The cache crosses repositories, so a node serves one trust domain.
- Measured: 21.6k files, 320 MB: pack 6.1 s, hit lookup 2 to 5 ms, open of the tree 0.1 s, full cold read 3.2 s with one reader and 0.95 s with eight.
- The store has no object garbage collection. A purged repository frees its objects with its bucket prefix.
- Read-only lazy attach of another repository exists (`/repos`).

## What is missing

1. A layer lives inside the workspace tree. A tool cache lives outside it.
2. Every volume mounts its own FUSE instance of a layer: N sandboxes, N mounts, N decoded trees, N FUSE page caches of the same files. Only the blob files are shared.
3. A layer exists only after a workspace of the repository ran the install. A trusted build cannot publish a layer that other repositories use, and rows belong to one repository.

## Decisions

### D1. One mount per node and tree, many binds

The daemon keeps a table `(source repository, tree id) -> shared mount` at `<state>/shared/<repository hash>/<tree id>`. A volume acquires the entry, binds it into its own state directory, and uses the bind as an overlay lower. This promises **one shared lower data mapping for each unchanged file** on the node: overlayfs reads an unchanged lower file through the data mapping of the lower inode, and a bind mount keeps the superblock and its inodes. It does not promise one copy of all the bytes in the system. These keep other copies and are measured, not assumed:

- the blob cache file pages below the FUSE mount (a second cache level);
- two equal blobs at two paths are two FUSE inodes;
- a runtime that reads through a gofer or another proxy may cache privately in each sandbox;
- a write that copies up a file makes a private data copy, and `metacopy` only keeps sharing for a metadata change.

The FUSE lower must keep `FOPEN_KEEP_CACHE` on open (it does today) and must not use direct I/O or invalidate the attributes of a file that it serves, because either drops the shared pages.

The memory saving of D1 is therefore a **gate** on the measurement of the node runtime (step 5 of the plan). The disk saving (one blob cache, one upper for each place, no per-sandbox copy), and the saving of N tree decodes and N FUSE servers hold either way. A runtime with private caches can still need N first reads.

### D2. Identity: key to row to tree

A published layer is a layer row (immutable, first writer wins while the row exists) whose tree and blobs live in a **layer repository**: a native repository that the operator names and flags as a layer repository (D3). It has its own key, because `layerkey` refuses what a cache layer is: it needs a clean absolute mount path and at least one root.

`layerkey.CacheInputs` (new, domain string `motte-cache-layer-v1`, so no existing key changes) is the SHA-256 of a canonical record, encoded like `layerkey` (tag and length prefix for each field), of:

- the platform, the place name, and the sorted tool versions, all from the `layer-env` of the volume;
- the mount path, only when the declaration says `portable: false`, which is the default. `portable: true` is a claim of the publisher that the content embeds no path. A wrong claim makes a tool misbehave and never lets a sandbox read what it may not read;
- the sorted input files with the SHA of each, read from the commit of the consumer. A toolchain layer has no input file and names its archive in `inputs` as a file of the repository that holds the archive digest.

`CacheInputs.BaseKey` is the same record without the input files, under its own domain string. `layerpack` gets a mode with no roots: it packs the whole directory as the tree. The row stores the key, the tree and the totals as for other layers; `PutLayer` and the closure check do not look at the key's inputs.

A name is not an identity. There is no mutable ref for a layer. The recipe is the key, and a layer of that key cannot change after its first writer. "Family" keeps today's meaning of the base key (the key without the input files): it names a family, and `fallback: family` mounts the newest published row of the family as a starting point. The tool's normal step still runs over it, as for a base mount of a derived layer.

Equal trees give equal ids because the packer sorts entries and reduces modes. That is canonicalization of a built filesystem, **not a reproducible build**. Two builds of the same inputs can give different trees (timestamps in generated files, paths, lifecycle scripts). They have one key, so the first writer wins and the loser takes the tree of the winner. A publisher that needs reproducible content builds in a clean directory from the inputs and a pinned tool version, and the spec of each candidate states what it excludes.

What the git projection changes, which each candidate must tolerate: ordinary read-only files become 0644 or 0755, empty directories disappear, and ownership, extended attributes, timestamps and hard links are not kept. Go does not need the read-only mode of the module cache. A prebuilt `node_modules` needs the platform, the ABI of native modules and the install path to match, which is why its key holds them.

### D3. Publish by a trusted build; the layer repository

A layer repository is a repository that the operator creates with the flag `layer_repository`. Three rules follow from the flag:

- The service serves its layer rows and objects read-only to the node grant of another repository, through routes that name the source (D4). Every other repository is served to its own workspaces only, as today.
- Its rows have no row, byte or age cap, and the admission check of one layer against the byte cap (`vcs_layer_quota`, 507) does not apply to it. The caps of `MOTTE_LAYER_ROWS`, `MOTTE_LAYER_GIB` and `MOTTE_LAYER_AGE` are settings of the service that it applies to each repository on its own, and a flagged repository is outside them, so a row of a period is never evicted and the first writer of a key keeps it for the life of the repository.
- It is never a workspace of a sandbox.

`motte layer publish --place P --from DIR --inputs FILE...` runs as a workspace of the layer repository: the publisher claims a workspace in it (the normal operator claim), gets the node grant of that claim, uploads the objects through the normal object routes, and writes the row with `PUT /v1/vcs/layers/{key}` (the closure check stays). Reading the consumer's inputs (the lockfile SHAs) needs the consumer commit, so the publisher takes the input files from DIR's source checkout and computes the same key that a consumer computes. Only a trusted runner runs it, in a clean environment (`go mod download` into an empty directory, a toolchain from a pinned archive). Its cache namespace is its own: it never reads what a sandbox wrote.

Retention: the store has no object GC, so a layer repository grows until it is purged. The rule is rotation: the operator creates a layer repository for each period (for example one each month), publishes into the current one, and purges the oldest. A purge is safe only when no source list of any repository names it and no volume record on any node names it; the daemon exports the records as a gauge, and purge while consumers remain breaks their reads, because the node cache can evict a blob and the next read needs the store. A GC design is a separate item and not a prerequisite.

### D4. How a sandbox picks layers: a new file, set by the operator

A new file `.motte/cache-layers.json` (version 1, strict, at most 64 KiB and 8 entries) sits next to `.motte/layers.json`, which does not change. A daemon that does not know the file ignores it, so a mixed fleet keeps its derived layers and loses nothing. Each entry:

```
{"version": 1, "layers": [
  {"place": "go-mod", "inputs": ["go.mod", "go.sum"], "tools": ["go"], "portable": true, "fallback": "none"}
]}
```

- The repository names a place and the inputs. It does not name a path, a repository or a set.
- The file is strict as `.motte/layers.json` is: one JSON value, no data after it, no repeated member at any depth, no unknown field. Any breach makes the whole file void, and the commit has no cache layer. Limits: at most 8 entries; at most 16 inputs and 16 tools for each entry; a place name of 1 to 32 characters from `a-z`, `0-9` and `-`, unique in the file; clean relative input paths without repeats; `portable` a boolean; `fallback` one of `none` and `family`; version 1 only.
- The operator decides what fills the places, in three parts. (a) For each place, one volume of the pod with the attributes `place`, `workspace` and `layer-env` (the platform and tool versions, as for workspace layers). Its destination in the sandbox is the `volumeMounts` path in the pod spec, which Kubernetes validates, so no commit can pick a path, shadow `/etc` or nest a place in another. (b) The attribute `layer-sources`: the ordered list of layer repositories to look in, newest first. (c) The service checks them. The plugin signs `sources` into the `node` grant of each store call of the place. This extends the repository authority of the scope `node` and nothing else: the service first checks the consumer identity of the grant, `workspace`, `repository` and `epoch`, against the live workspace, exactly as it does for every `node` route. Only then it authorizes the source: the repository exists, is not deleted, has the flag `layer_repository`, and the grant names it. A grant for a fenced or deleted consumer is refused on every source route, including the family lookup. A node that signs a source list is trusted as it is trusted to sign the workspace and the epoch. A repository file cannot widen the list, and a signed check gets a volume whose list holds only the trusted layer repository.
- New service routes, read-only, scoped by the claim `sources`: `GET /v1/vcs/layer-sources/{repo}/layers/{key}` (the row), `GET /v1/vcs/layer-sources/{repo}/layers?base=KEY` (the family of a base key), `GET /v1/vcs/layer-sources/{repo}/trees/{sha}` and `POST /v1/vcs/layer-sources/{repo}/blobs/batch` (the same answers as the routes of the workspace repository). A flagged repository does not record use, so the family lookup lists its rows by creation time, newest first, where the route of a workspace repository lists them by last use. They take no body that names another repository. The node daemon builds one store client for each source. Nothing is cached between calls except trees and blobs, so a restart or a refresh of a grant needs no state.
- The attach mechanism is not reused: it pins a commit and an attach name, and a layer has neither.
- Order of publication: a `place` volume needs the commit of its workspace and the files that decide the key. It asks the daemon of its workspace (the control socket of the same node, by the `workspace` attribute). Until that workspace is mounted, its publish fails `Unavailable` and the kubelet retries, so the order of the volumes in the pod does not matter.
- The daemon computes the key, looks up the row in each source in order, and mounts the first hit. A miss mounts an empty place (a plain upper directory): the tool downloads as today, and the result can be published by the next trusted build.
- `fallback: family` takes the first row of the base-key family in the order of the source (newest published first). Any selection of a published layer is a hint: the normal tool step always runs. No step may skip an install because a layer is mounted.

### D5. The mount path and the overlay

A `place` volume is a CSI volume of its own. Its publish does:

1. Resolve the layer to a tree (D4) and acquire its shared mount (D6).
2. Mount overlayfs at the target with `lowerdir=<bind of the shared mount>`, `upperdir=<vol>/upper`, `workdir=<vol>/work` and these options: `redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off`. The workspace overlay uses `redirect_dir=off,metacopy=off` whenever a layer is mounted, because its dirty set resolves a redirect only against the base tree. A place has no dirty set and no base tree, so `on` and `on` is a new choice for it, and not behavior that it inherits.
3. Write the record `<vol>/place` with the place name, the resolved key, the **tree id** and the layer repository. (Today's `<vol>/layers` records keys only. The place record is new and holds the tree id, because the mapping from key to row must not decide what an upper directory sits on.) A volume with edits mounts exactly its record, as workspace layers do. A record that no longer mounts fails the publish with `Unavailable`.

A place with no hit is a plain overlay with an empty lower. A write goes to the upper directory. The upper directory has the lifetime of the volume. A sandbox that needs the same cache at two paths takes two volumes.

Known traps:

- Hard links do not cross a mount boundary. A package store that links into the project (`pnpm`) needs the store and the project on one file system, or it copies. The right layer for pnpm is `node_modules` (the derived layer that exists), not the store. This note offers no store layer for it.
- Go clean-up of the module cache changes modes: with `metacopy` that is a copy-up of metadata, not of data.

### D6. Shared mount lifecycle, accounting and eviction

State machine of one tree entry: `absent -> mounting -> ready -> draining -> absent`. All transitions go through one lock for each tree.

- Credentials: a shared mount belongs to no workspace. It holds the list of its references, and each reference carries the store client of its volume (its node grant: consumer workspace, repository, epoch, and the `sources` claim for a place). A read that must go to the store tries the references in order and skips a reference whose grant the service refuses as fenced or deleted (`vcs_claim_lost`, or a repository that is gone). A blob and a tree are content addressed, so any live reference that is allowed to read the source serves the same bytes. The first consumer may exit or be fenced and the mount goes on with the next reference. With no live reference the entry is `draining`. A lost epoch is never repaired by a refresh: the reference is dropped.
- Acquire: `absent` mounts (a failure removes the mountpoint and the entry); `ready` adds a reference; `draining` waits for `absent` and mounts again. A failed publish releases what it took, once: release is idempotent by volume id.
- Release: the reference count is the set of volume records that name the tree, and not an in-memory counter alone. The plugin drops a reference only after it proves that no overlay in any mount namespace that it scans references the bind (the proof that unpublish already uses for `<vol>/upper`). The daemon does not close the file system of a mount before its server ended. When a lazy detach or another namespace still holds the mount at the limit of the unmount, the plugin tries to end the in-tree server. A server that it cannot end, and the go-fuse server, run on until the last user is gone, and no volume waits for them.
- Evict: only an entry with no references moves to `draining`. The caps are a count of entries and a number of resident bytes. Both are soft while pins exceed them, and the overshoot is a gauge.
- Crash of the daemon: its FUSE connections die for every volume that binds a shared mount, and the overlays of those volumes keep referencing the dead superblock, so a new mount at the same path repairs nothing. This is the failure that a workspace layer mount has today. The expected outcome, which the fault test checks: reads of the place fail with `ENOTCONN` until the pod is recreated; the upper directory and its record stay on the node, so a remount of the same volume before its unpublish keeps the recorded tree over the same upper, and no edit is discarded. A volume is ephemeral: `NodeUnpublishVolume` deletes `<vol>` with its upper, so a pod that is recreated gets a new volume with an empty upper, as today. At start the daemon reconciles `mountinfo` with the volume records, lazily unmounts the shared mounts that no record names, and exports a gauge and a log line for each record whose mount is gone (`place_broken`). A publish for a record whose mount cannot be made fails `Unavailable`. The recovery actor is the operator's controller, which recreates a pod whose place is broken; motte does not restart pods. A separate process that holds the shared mounts (restarted on its own) would shrink the window and is an option, not a decision of this note.
- Memory: the page cache has several populations: the decoded trees, the blob cache file pages, the FUSE file pages, and any private cache of the runtime. The kernel charges a page to the cgroup that first touches it, and reclaim and refault can move the charge. **The current layer prefetch warms only the store-cache level** (trees and blobs into the node cache), not the FUSE pages that the overlay reads, so it does not decide who pays. A new warm-up, if wanted, reads the files through the mounted lower from the daemon's cgroup. Whether it helps is a measurement. No memory reservation is set before steps 5 and 6 of the plan report charging, reclaim and refault.
- Disk: three numbers, kept apart: the entries and metadata of mounts; the logical bytes of the pinned trees (a blob that two trees share counts twice); and the physical bytes of the blob cache, which the blob cache rules evict. A pin guarantees a live mount, not that the bytes are on the node: after the blob cache evicts a blob, a read fetches it again. The upper and work directories of a place grow with the volume, and the existing `ENOSPC` rules for `upper` apply.

### D7. Invalidation

- A key names an exact input set, so a changed `go.sum` is a new key and a new row. A running sandbox keeps its mount (its record holds the tree id). A new publish of a volume gets the new row. There is no live remount.
- Removing a source from `layer-sources` is not the same as purging it. A volume with no record (a new volume) that finds its source gone mounts an empty place. A volume with a record keeps its authorization for the recorded repository: the plugin adds the recorded source to the `sources` claim of every grant of that volume, from the durable record, so a cold remount after a restart and a read of an evicted blob both work while the repository exists and keeps its flag. It fails `Unavailable` when that repository is gone, and it never falls back to another tree under an existing upper. Purging a repository while a record names it breaks the reads of blobs that the node cache has evicted.
- A bad layer: a key is immutable, so retraction means that the operator removes the repository from the lists or purges it, with the conditions of D3.

### D8. The kernel image (second step, after measurement)

Project the tree to an uncompressed EROFS image, mount it once through a loop device and bind it as in D1. It reads faster for many small files, since it has no user-space hop, and it is the only form that DAX can map. DAX needs a persistent-memory or virtio-fs backing that a gVisor node does not have, so it is a later platform option and not a promise of this note. It does not remove a runtime's private cache either.

A deterministic image needs a versioned profile: sorted paths, explicit uid and gid, fixed timestamps, inode numbers by order, no compression, a zero UUID, fixed feature flags, a fixed block size, and defined inline-data and hard-link rules. The tests are the kernel mount and `fsck.erofs` interoperability, a comparison of the tree read back from the image with the source tree, and, only against a pinned `mkfs.erofs` version and options, byte equality. The writer creates the file atomically (temporary name, digest check, rename), and the daemon cleans loop devices at start. We take this step only if the read-cost gate (plan step 4) fails.

## Interaction with the Go build cache

`GOCACHEPROG` is the protocol of an external cache program. The Go command still needs a local file for each hit and put, so what it saves depends on the helper: it may hold a private local copy (3.7 GiB here), a shared one, or fetch on demand. Decision: no build-cache layer in this phase. That is a scope decision and not a claim that the duplication is solved. The plan measures the helper's local footprint and page-cache behavior. A shared read-only materialization of the helper's local files is a possible later step that needs no periodically rebuilt layer. The module cache is not covered by the helper, so it stays a candidate, and so do the toolchains.

## What does not change

- The service stays unaware of nodes and sandboxes. It stores trees and rows.
- `.motte/layers.json`, `layerkey`, its base key and the derived layers are as they are. A daemon without this feature ignores the new file.
- The deployment is single tenant and every caller is trusted. The one boundary is which layer repository a check may read, and the operator sets it in the volume.

## Decisions of the owner

1. One layer repository for each period.
2. Only trusted runners publish. A sandbox never publishes, because sandboxes are untrusted and a signed check keeps its own namespace.
3. FUSE per node is enough until the measurement says otherwise.

## Measurement plan

One experiment runs at a time, on one node that we can measure from the host, with concurrent consumers (sharing needs at least two). Repositories: a pnpm monorepo of 21.9k tracked files and a Go service repository. Candidates: `node_modules`, the module cache, the Go toolchain, the Node toolchain, and the package store as a control.

Controls: a host process that reads the same files (no sandbox); the exact production runtime configuration; sequential buffered reads, `mmap` and `exec`; three cache states (cold blob cache, warm blob cache with cold FUSE pages, warm FUSE); repeated `open` and `close` to detect invalidation.

1. Baseline per sandbox: bytes in the writable layer after the install, anon and file memory (`memory.stat`) of every cgroup on the path (the sandbox, the runtime's sentry and gofer, the daemon) without double counting parents, and the time from start to the first successful `go build ./...` or `pnpm install --frozen-lockfile && pnpm build`.
2. With D1: the same, with the layer mounted from a shared mount that another sandbox of the node already holds. Compare with N independent mounts of the same tree.
3. Scaling at N = 1, 4, 16: node memory and disk for the layer, and the time of the last sandbox to be ready. The **shared lower component** should be flat in N. Total memory and disk are not expected to be flat. Repeat each point and fix the build-cache state.
4. Read cost: mount and read latency, metadata operations, cold build and warm build, separately, on FUSE against a copy on the node disk. A warm build that `GOCACHEPROG` mostly answers does not decide this. A FUSE penalty above 10 percent in repeated end-to-end builds and in the file-system benchmark moves D8 up.
5. Runtime gate: 1 GiB read by 4 sandboxes (buffered, `mmap`, `exec`), with the node's `Cached` and every cgroup's `memory.stat` before and after, against the host control. This decides whether D1 saves memory under the node runtime.
6. Charging: the first reader in a sandbox against the explicit warm-up by the daemon; then memory pressure, exit of the first reader, and refault.
7. Writes: metadata-only copy-up against data writes; `pnpm` import mode (hard link, copy, clone) over a layer; Go cache clean-up.
8. Faults: concurrent publish, unpublish and evict; kill and restart of the daemon with N consumers; remount of a recorded upper; a layer repository removed from `layer-sources`.
9. Cold: the first mount of a published layer on a node with an empty cache (fetch from the store), and the second mount (hit).

Output: one table for each candidate with the per-sandbox saving in disk (MiB), memory (MiB) and start (s), the cost of the first sandbox on a node, and the pass or fail of the two gates (step 5 for memory, step 4 for FUSE).

## Phase 1 in detail

Phase 1 builds D1 and D6 for the derived layers that exist, with no change to the service, the file formats or the keys.

- Key of a shared mount: the tree id and the time of the tree (`TreeTime`, which is the commit time of the consumer today). The caller-visible times of a layer do not change. The cost is that two commits with different times share no mount. Whether a fixed layer time (a contract change) is worth it is decided from the measured hit rate of phase 1, not before. The repository is not part of the key: the node already serves one trust domain and a tree id names its bytes.
- Credentials: the shared lower reads through a store that tries the stores of the references in order and drops a reference whose grant the service refuses as fenced or deleted (D6).
- Record: `<vol>/layers` keeps its lines (`KEY` and `base BASE KEY`) and each line may end with ` tree TREE`, the tree that the volume mounted. The plugin writes the record durably after all layers are mounted and before the overlay is mounted, as it does today. A volume with edits and a line with a tree mounts that tree and reads no row, so an evicted or replaced row cannot change what an upper sits on. A line with no tree (written by an older release) resolves its row as before. A release that does not know the suffix refuses the record as damaged, so a downgrade with live volumes needs them unpublished first.
- Mounts of a volume: the plugin binds the shared mount read-only at `<vol>/layer<i>`, and the overlay lists the bind as today.
- Orphans: the reclaim at start unmounts the binds that a dead process left, and then the shared mounts under `<state>/shared` that no volume record names. It does not walk a dead mount.
- Gauges: the shared entries, their references, the first-use time and the hits.

## Phases

1. Shared mounts per node and tree for the derived layers that exist (D1, D6). Measure steps 2, 3, 5, 6 and 8 on them. This phase alone shows whether the memory claim holds and fixes the lifecycle. It needs no service change.
2. The service part: the `layer_repository` flag, the `sources` claim and the three read routes (spec change, contract test first), then `layerkey.CacheInputs` and `layerpack` with no roots. After that `.motte/cache-layers.json`, `place` volumes and `layer-sources` (D4, D5), with a hand-published module cache and toolchain.
3. `motte layer publish`, layer repositories by period, and the trusted source (D3).
4. The EROFS projection (D8), only if the read-cost gate fails.
