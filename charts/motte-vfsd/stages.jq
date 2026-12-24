# Says for each node of the plugin whether it is ready for a stage of `takeover`, one line for a node and one for the
# whole set; the exit status is 0 only when the set is ready (docs/design/csi-takeover.md, Stages).
#
# stages.sh runs it, because a pipe would hide a kubectl that failed. STAGE is rolling (before rollingUpdate goes on, and
# before each release while it is on; $wire is the label motte.dev/takeover-wire of the release to roll out), settled
# (before rollingUpdate goes off), retire (before the change that turns registrarSidecar on and standaloneRegistrar off)
# or back (that change is complete; $since is a time at which no standalone pod was left).
def ready: any(.status.conditions[]?; .type == "Ready" and .status == "True");
def app($name): select(.kind == "Pod" and .metadata.labels["app.kubernetes.io/name"] == $name);
def is($s): if $stage == $s then . else empty end;
$ARGS.named.wire as $wire
| if ($stage | IN("rolling", "settled", "retire", "back") | not) then error("stage is rolling, settled, retire or back")
  elif $stage == "rolling" and ($wire // "") == "" then error("rolling needs the wire version")
  elif $stage == "back" and ($ARGS.named.since // "") == "" then error("back needs the time at which no standalone pod was left") else . end
| (if $stage == "back" then $ARGS.named.since | fromdateiso8601 else null end) as $since
| [inputs] | if length == 1 and (.[0].items | type) == "array" then .[0].items else error("no list of objects") end
| . as $all
| [$all[] | select(.kind == "DaemonSet" and .metadata.name == "motte-vfsd")] as $ds
| [$all[] | app("motte-vfsd")] as $plugins
| [$all[] | app("motte-vfsd-registrar")] as $registrars
| ([$plugins[], $registrars[] | .spec.nodeName // empty] | unique) as $names
| [ $names[] as $n
    | [$plugins[] | select(.spec.nodeName == $n)] as $p
    | [$registrars[] | select(.spec.nodeName == $n)] as $r
    | { node: $n, blocked: [
        (if any($all[]; .kind == "Node" and .metadata.name == $n and ready) then empty else "the node is not ready" end),
        (if ($p | length) == 1 then empty else "\($p | length) plugin pods" end),
        ($p[]
          | (if .metadata.deletionTimestamp then "the plugin pod is ending" else empty end),
            (if ready then empty else "the plugin pod is not ready" end),
            (any(.spec.containers[]; .name == "registrar") as $sidecar
              | (is("rolling") | if $sidecar then "the plugin pod has a registrar" else empty end),
                (is("back") | if $sidecar | not then "the plugin pod has no registrar: replace it"
                  elif (.metadata.creationTimestamp | fromdateiso8601) > $since then empty
                  else "the plugin pod is not newer than the end of the last standalone registrar: replace it" end)),
            (is("rolling") | (.metadata.labels["motte.dev/takeover-wire"] // "none") as $w
              | if $w == $wire then empty else "takeover wire \($w), not \($wire)" end)),
        (is("retire") | if all($r[]; .spec.containers[0].args[0] == "csi-registrar") then empty
          else "the standalone registrar is a node-driver-registrar, whose end unregisters the driver" end),
        (is("back") | if $r == [] then empty else "a standalone registrar" end),
        (if ($stage | IN("settled", "back")) or any($r[]; ready and (.metadata.deletionTimestamp | not)) then empty else "no ready registrar" end)
      ] } ] as $nodes
| [ (if ($ds | length) == 1 then empty else "\($ds | length) DaemonSets motte-vfsd" end),
    ($ds[] | if .status.observedGeneration == .metadata.generation then empty else "the controller has not seen the last change" end),
    ($ds[] | .status.desiredNumberScheduled as $want
      | if $want == ($nodes | length) and $want > 0 then empty else "\($nodes | length) nodes seen, \($want) wanted" end),
    ($ds[] | is("settled") | (.status.updatedNumberScheduled // 0) as $new | .status.desiredNumberScheduled as $want
      | if $new == $want then empty else "\($new) of \($want) pods have the current template" end),
    (is("back") | if any($all[]; .kind == "DaemonSet" and .metadata.name == "motte-vfsd-registrar") then "the DaemonSet motte-vfsd-registrar is still there" else empty end),
    ([$plugins[], $registrars[] | select((.spec.nodeName // "") == "")] | length
      | if . == 0 then empty else "\(.) pods wait for the scheduler, so their nodes are not known" end),
    ([$nodes[] | select(.blocked != [])] | length | if . == 0 then empty else "\(.) nodes not ready" end)
  ] as $set
| ( $nodes[] | "\(.node)\t\(if .blocked == [] then "ready" else "NOT READY: " + (.blocked | join("; ")) end)" ),
  ( if $set == [] then "all\tready for \($stage)" else "all\tNOT READY for \($stage): \($set | join("; "))\n" | halt_error(1) end )
