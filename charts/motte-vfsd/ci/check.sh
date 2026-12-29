#!/bin/sh
# Renders the chart for each case of ci/cases and compares it with ci/golden, ignoring blank lines because helm versions differ in them; --update rewrites the golden files. Then
# it checks that each forbidden combination of values fails to render with its message, and stages.sh on ci/stages.
set -eu
cd "$(dirname "$0")/.."
status=0
for f in ci/cases/*.yaml; do
  name=$(basename "$f" .yaml)
  out=$(helm template motte-vfsd . -f ci/common.yaml -f "$f" | sed '/^[[:space:]]*$/d')
  if [ "${1:-}" = --update ]; then
    printf '%s\n' "$out" > "ci/golden/$name.yaml"
  elif ! printf '%s\n' "$out" | diff -u "ci/golden/$name.yaml" - ; then
    echo "the render of $name differs from ci/golden/$name.yaml" >&2
    status=1
  fi
done
fails() {
  msg=$1
  shift
  if ! helm template motte-vfsd . -f ci/common.yaml "$@" 2>&1 | grep -q -- "$msg"; then
    echo "helm template $* must fail with: $msg" >&2
    status=1
  fi
}
fails 'registrarSidecar=false needs takeover.standaloneRegistrar' --set takeover.registrarSidecar=false
fails 'takeover.colours needs' --set takeover.colours=true
fails 'takeover.colours needs' --set takeover.serve=true --set takeover.standaloneRegistrar=true --set takeover.colours=true
fails 'takeover.colours needs' --set takeover.standaloneRegistrar=true --set takeover.registrarSidecar=false --set takeover.colours=true
fails 'takeover.rollingUpdate was removed' --set takeover.rollingUpdate=true
fails 'takeover.rollingUpdate was removed' -f ci/cases/colours.yaml --set takeover.rollingUpdate=false
fails 'requireRebindGrant needs' --set requireRebindGrant=true
fails 'extraEnv may not set MOTTE_POD_UID' --set 'extraEnv[0].name=MOTTE_POD_UID' --set 'extraEnv[0].value=x'
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/run
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/var/run
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/var/run/motte
# stages.sh on a set with one ready node for each stage and one node for each reason, and on the ready node alone, with a
# kubectl that prints $LIST and exits with $CODE.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf '#!/bin/sh\ncat "$LIST"\nexit "$CODE"\n' > "$tmp/kubectl"
chmod +x "$tmp/kubectl"
stages() { PATH=$tmp:$PATH ./stages.sh motte "$@" 2>&1; }
export LIST CODE
for stage in settled retire 'back 2020-01-02T00:00:00Z'; do
  name=${stage%% *}
  golden=ci/stages/$name.txt
  LIST=ci/stages/nodes.json CODE=0
  # shellcheck disable=SC2086
  out=$(stages $stage) && { echo "stages.sh passed a set that is not ready for $name" >&2; status=1; }
  if [ "${1:-}" = --update ]; then
    printf '%s\n' "$out" > "$golden"
  elif ! printf '%s\n' "$out" | diff -u "$golden" -; then
    status=1
  fi
  jq --arg n "ready-for-$name" --arg stage "$name" '.items |= map(if .kind == "DaemonSet" then select(.metadata.name == "motte-vfsd" or $stage != "back") | .status |= (.desiredNumberScheduled = 1 | .updatedNumberScheduled = 1) else select(.metadata.name == $n or .spec.nodeName == $n) end)' "$LIST" > "$tmp/ready.json"
  LIST=$tmp/ready.json
  # shellcheck disable=SC2086
  stages $stage >/dev/null || { echo "stages.sh refuses a set that is ready for $name" >&2; status=1; }
  for app in motte-vfsd motte-vfsd-registrar; do
    jq --arg app $app '.items += [{kind: "Pod", metadata: {name: $app, labels: {"app.kubernetes.io/name": $app}}, spec: {containers: [{name: "plugin"}]}}]' "$tmp/ready.json" > "$tmp/pending.json"
    LIST=$tmp/pending.json
    # shellcheck disable=SC2086
    if stages $stage >/dev/null; then echo "stages.sh passed for $name with a pod of $app that has no node yet" >&2; status=1; fi
  done
  LIST=$tmp/ready.json CODE=1
  # shellcheck disable=SC2086
  if stages $stage >/dev/null; then echo "stages.sh passed for $name although kubectl failed" >&2; status=1; fi
  LIST=/dev/null CODE=0
  # shellcheck disable=SC2086
  if stages $stage >/dev/null; then echo "stages.sh passed for $name with no answer of kubectl" >&2; status=1; fi
done
LIST=$tmp/ready.json
for since in '' yesterday; do
  if stages back "$since" >/dev/null; then echo "stages.sh passed for back with the time '$since'" >&2; status=1; fi
done
if ! stages rolling 101 | grep -q 'the stage rolling was removed' || stages rolling 101 >/dev/null; then
  echo "stages.sh must refuse the stage rolling by name" >&2
  status=1
fi
exit $status
