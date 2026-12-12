# Takeover of the CSI plugin

This design lets a new plugin process take over every mounted volume of the old one, so that a plugin upgrade does not unmount a running pod. It builds on the takeover of one mount (`docs/architecture.md`, `motte-vfsd mount -fuse-intree`), which exists and is not enabled anywhere.

## Today

The plugin is one process. It serves the CSI gRPC endpoint, and for each volume it serves the FUSE lower of the base commit, the FUSE lowers of the shared layers, a control socket in the directory of the pod, and a kernel overlay over the lowers. It also owns the node cache (`HoldNodeCache`, the maintenance, the startup sweep). When the process ends, every lower stops, and the pods that use the volumes see `ENOTCONN`.

The DaemonSet has the update strategy `OnDelete`: a new plugin starts only when an operator deletes a pod. That is the cold path, and it stays the default until P5. `terminationGracePeriodSeconds` is the default 30 s. `runtimeClassName` is empty, so a node whose default runtime is sandboxed needs a plain RuntimeClass for the plugin.

## Design

One plugin-level handoff socket, `state/handoff.sock`, carries the takeover protocol of one mount for N volumes.

1. The new process connects and sends HELLO. It carries only the parameters of the build (versions, log scheme, write size, page size), no volume ids. A different HELLO is refused before any drain.
2. The old process freezes `NodePublishVolume` and `NodeUnpublishVolume`: new calls answer `Aborted`, and the process waits for the calls in flight (`volume.ready`) for at most `lower.GroupFreezeWait`, 10 s. A wait that ends with calls in flight rolls back and serves again.
3. For each volume the old process exports its lowers (the base lower and the extra layers) with the in-tree export. A shared layer is sent once, and the new process rebuilds its reference count from the volumes that name it. Each lower goes as one descriptor frame (at most 8 descriptors, with the length and checksum of its state) followed by the state in chunks, so no frame passes the SCM_RIGHTS limit of about 253 descriptors.
4. The new process adopts all lowers or none, under the deadline of the takeover, from the plan that the old process sent (the records of the volumes and the wiring of the lowers). It closes the received descriptors as soon as the adoption returns, then answers READY. If any lower fails to adopt, or the deadline ends first, it abandons what it adopted and answers nothing, the old process rolls back, and every lower resumes. A cancelled context before GO has the same effect; after GO the takeover commits. The new process enters the volumes into the plugin (`vols`, the control owners, the hosts) only after SERVING, when the adopted lowers start (P1c-2, landed); P2b gives each rebuilt host the control listener that the old process passed and serves it, while `Prepare`, `Open` and the history directory stay deferred until P3 opens them after the old process ended or the cache was promoted.
5. The old process answers GO. The new process answers SERVING and starts to read. The old process then stops serving and unfreezes nothing: new calls reach the new process.
6. The `csi.sock` listener (P2a) and then the control listener of each workspace volume (P2b) pass with the descriptors, as items after the items of the lowers. The listeners pass with a park fence: the old process stops accept after READY and before GO, and the new process starts accept after SERVING, so a connect waits in the backlog and one process answers it. The old process unparks only on a failure before GO; after GO it stays parked and frozen whatever happens, and the cost is the cold path when the new process dies. A new process that asks for the listener and gets none refuses the takeover before READY, and the old process serves on; the caller takes the cold path, where `Serve` finds the live plugin at the socket and fails until that plugin ends (the container restarts, which is expected under `OnDelete` and no crash loop). P2 needs both sides at P2 or later, and P5 enables the takeover only then.
7. The node cache follows the follower path: the new process opens the cache as a follower of the old owner, and when the old process ends it promotes itself. Owner-only work (`HoldNodeCache`, maintenance, eviction, the sweep) starts only after the promotion, through `store.FollowNodeCache(dir, scratch)`, which returns the promote and release functions.

What kubelet sees: at most one `Unavailable` or `Aborted` for a CSI call and one gRPC reconnect. The registration does not repeat.

## Time and epoch

`lower.GroupDeadline` (25 s) bounds one takeover from the HELLO to READY. The freeze wait, `lower.GroupFreezeWait` (10 s), counts inside it, as do the export steps, the send and the adoption of the new process. After GO the old process waits for SERVING without a limit, and the new process that read GO always serves. The new process commits at GO: after READY it waits for GO, ABORT or the end of the connection whatever its context does, and the end without GO abandons. `lower.TerminationGrace` is `2 * GroupDeadline + GroupFreezeWait`: one full attempt, one retry of the new process after an ABORT, and one more freeze wait for the end of the old process. It is 60 s.

The plugin freeze freezes the epoch of every workspace volume (`ctl.Epoch.Freeze`): while it is frozen a rebind answers `busy` and the epoch cannot move. The plan carries the epoch read after that, so it equals the epoch at SERVING, and the new process owns it from SERVING on. Rollback unfreezes it. The epoch only rises. The interval at which a pod refreshes its epoch must be longer than `GroupDeadline`, so a pod that gets `busy` retries after the takeover ended.

## Signal timeline for P4

The takeover starts when the new process connects, and the old process ends only after SERVING. A SIGTERM that reaches the old process during a takeover must not end it before SERVING or an ABORT: the old process finishes the conversation, and only then stops. `lower.TerminationGrace` is the grace period that covers one full attempt, one retry and the end of the old process. P4 sets it and tests the order.

## Window after SERVING

After SERVING the old process stops its gRPC server: the connections that it accepted close, and the kubelet sees one `Unavailable` and reconnects into the new process through the passed listener. Before that, a call on an accepted connection answers `Aborted` during the freeze; it is not held, and only a new connect waits in the backlog. A new process binds `csi.sock` only on the cold path, when no handoff peer answers or the takeover refused before GO; with a live process at the socket `Serve` fails and unlinks nothing.

## Repos volumes

A repos volume (`reposMount`) has no exportable lower. The takeover refuses as a whole when any repos volume is mounted, and logs why. The cost is that a node with a repos volume stays on the cold path.

## Phases

- P1: the parts of the takeover that need no deployment change.
  - P1a: `fuseoverlay` serves its lowers with the in-tree server, behind `-fuse-intree`, default off. It passes the transport conformance suite.
  - P1b: `(*Transport).ExportLowers` and `AdoptLowers` of `fuseoverlay`: every lower of every volume, a shared layer once, all-or-nothing, with rollback. The wire (batches of descriptors) belongs to P1c.
  - P1c: the takeover of the plugin, in two changes. P1c-1: the freeze of publish and unpublish, the refusal rules, and the wire (the group takeover of `lower`, the server and the client of the plugin), tested over a fake transport. P1c-2: the shared workspace builder, the rebuild of the volumes in the new process, and the parity tests of the publish path.
- P2: listener passing. P2a: `csi.sock`, the fence, the `lower.GroupParker` hook and the startup order. P2b: the control socket of each workspace volume, with the same fence, refusals before READY that compare the file that the sender recorded, the instance of the old host, and no unlink on handover; `Prepare` and `Open` of the host stay with P3.
- P3a: the follower cache and the promotion-gated maintenance and sweep (`NodePlugin.Follow`; the proof and the promote loop move to `store`; after `Done` the old plugin closes its hosts and releases the cache). Without `Follow` nothing changes. P3b (landed after P3a): after the promotion, once and in this order, `Cache.Promoted` for the caches of the hosts that served while following, `Prepare` of each rebuilt host, and the history open and hydrate (`Host.SetHistory`) of every such host that did not close; then the sweep and the eviction start, only after a successful promotion and the completed steps. Each host has its own lifecycle gate against its unpublish. No step runs once `Serve` began to end. The wiring of `runCSI` is P4.
- The start of the process (P4) checks `store.CanFollow` and the proof of the owner before it sets `Follow`; without them it uses the cold path and logs a clear line.
- P4: manifests. The DaemonSet moves to `RollingUpdate` with `maxSurge: 1` and `maxUnavailable: 0`, which is approved in principle and needs approval at P4. `terminationGracePeriodSeconds` is set to `lower.TerminationGrace`, 60 s. A readiness probe and a rollout test come with it. The new process has no timeout after READY, because a timeout there could discard a GO in flight; a sender that stops entirely (SIGSTOP, a hung kernel) holds it in startup, and the recovery is a liveness check of the new pod, which P4 adds.
- P5: the takeover is enabled behind a flag. Gate before P5: the cost of the in-tree server must close. The first measurement of the mounted rows (medians of 3 samples, ms) puts the in-tree server above the node bridge by 38% for stat-first, 6% for readdir and 22% for read. The likely cause is one reader (`maxReaders` 1) with a read through the netpoller and a goroutine for each request in `resume_linux.go`, and the node log, which only the in-tree row pays. The gate is a bench run that shows the in-tree rows at or below the node bridge, or a recorded decision to accept the delta.

Until P5 the strategy stays `OnDelete` and every upgrade takes the cold path.
