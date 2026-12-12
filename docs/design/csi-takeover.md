# Takeover of the CSI plugin

This design lets a new plugin process take over every mounted volume of the old one, so that a plugin upgrade does not unmount a running pod. It builds on the takeover of one mount (`docs/architecture.md`, `motte-vfsd mount -fuse-intree`), which exists and is not enabled anywhere.

## Today

The plugin is one process. It serves the CSI gRPC endpoint, and for each volume it serves the FUSE lower of the base commit, the FUSE lowers of the shared layers, a control socket in the directory of the pod, and a kernel overlay over the lowers. It also owns the node cache (`HoldNodeCache`, the maintenance, the startup sweep). When the process ends, every lower stops, and the pods that use the volumes see `ENOTCONN`.

The DaemonSet has the update strategy `OnDelete`: a new plugin starts only when an operator deletes a pod. That is the cold path, and it stays the default until P5. `terminationGracePeriodSeconds` is the default 30 s. `runtimeClassName` is empty, so a node whose default runtime is sandboxed needs a plain RuntimeClass for the plugin.

## Design

One plugin-level handoff socket, `state/handoff.sock`, carries the takeover protocol of one mount for N volumes.

1. The new process connects and sends HELLO. It lists the volume ids that it can adopt. A different HELLO is refused before any drain.
2. The old process freezes `NodePublishVolume` and `NodeUnpublishVolume`: new calls answer `Aborted`, and the process waits up to 30 s for the calls in flight (`volume.ready`). A wait that ends with calls in flight rolls back and serves again.
3. For each volume the old process exports its lowers (the base lower and the extra layers) with the in-tree export. A shared layer is sent once, with a reference count that the new process rebuilds. Descriptors go in batches that stay under the SCM_RIGHTS limit of about 253 descriptors in one message.
4. The new process adopts all lowers or none. It rebuilds each volume from its state blob and from the records of the volume directory and the control directory, then answers READY. If any volume fails to adopt, it answers nothing, the old process rolls back, and every lower resumes.
5. The old process answers GO. The new process answers SERVING and starts to read. The old process then stops serving and unfreezes nothing: new calls reach the new process.
6. The control listener of each pod directory and the `csi.sock` listener pass with the descriptors. `csi.sock` passes with a park fence, so no call is answered by both processes.
7. The node cache follows the follower path: the new process opens the cache as a follower of the old owner, and when the old process ends it promotes itself. Owner-only work (`HoldNodeCache`, maintenance, eviction, the sweep) starts only after the promotion, through `HoldNodeCacheFollowing(dir, scratch)`.

What kubelet sees: at most one `Unavailable` or `Aborted` for a CSI call and one gRPC reconnect. The registration does not repeat.

## Repos volumes

A repos volume (`reposMount`) has no exportable lower. The takeover refuses as a whole when any repos volume is mounted, and logs why. The cost is that a node with a repos volume stays on the cold path.

## Phases

- P1: the parts of the takeover that need no deployment change.
  - P1a: `fuseoverlay` serves its lowers with the in-tree server, behind `-fuse-intree`, default off. It passes the transport conformance suite.
  - P1b: `(*Transport).ExportLowers` and `AdoptLowers` of `fuseoverlay`: every lower of every volume, a shared layer once, all-or-nothing, with rollback. The wire (batches of descriptors) belongs to P1c.
  - P1c: the takeover server and client of the plugin, and the freeze of publish and unpublish.
- P2: listener passing for `csi.sock` and the control socket of each volume.
- P3: the follower cache and the promotion-gated maintenance and sweep. At start the plugin checks that `/proc/locks` and `pidfd_open` work. If either is missing it uses the cold path and logs a clear line.
- P4: manifests. The DaemonSet moves to `RollingUpdate` with `maxSurge: 1` and `maxUnavailable: 0`, which is approved in principle and needs approval at P4. `terminationGracePeriodSeconds` is set explicitly to cover the 30 s freeze and the drain. A readiness probe and a rollout test come with it.
- P5: the takeover is enabled behind a flag. Gate before P5: the cost of the in-tree server must close. The first measurement of the mounted rows (medians of 3 samples, ms) puts the in-tree server above the node bridge by 38% for stat-first, 6% for readdir and 22% for read. The likely cause is one reader (`maxReaders` 1) with a read through the netpoller and a goroutine for each request in `resume_linux.go`, and the node log, which only the in-tree row pays. The gate is a bench run that shows the in-tree rows at or below the node bridge, or a recorded decision to accept the delta.

Until P5 the strategy stays `OnDelete` and every upgrade takes the cold path.
