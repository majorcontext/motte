#!/bin/sh
# Renders the chart for each case of ci/cases and compares it with ci/golden, ignoring blank lines because helm versions differ in them; --update rewrites the golden files. Then
# it checks that each forbidden combination of values fails to render with its message.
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
fails 'takeover.rollingUpdate needs' --set takeover.rollingUpdate=true
fails 'takeover.rollingUpdate needs' --set takeover.serve=true --set takeover.standaloneRegistrar=true --set takeover.registrarSidecar=false --set takeover.rollingUpdate=true
fails 'takeover.rollingUpdate needs' --set takeover.serve=true --set takeover.standaloneRegistrar=true --set takeover.registrarAllNodes=true --set takeover.rollingUpdate=true
fails 'takeover.registrarLabel is empty' --set takeover.standaloneRegistrar=true --set takeover.registrarLabel=
fails 'is a key of nodeSelector:' --set takeover.standaloneRegistrar=true --set takeover.registrarLabel=kubernetes.io/os
fails 'is a key of nodeSelectorExpressions' --set takeover.standaloneRegistrar=true --set takeover.registrarLabel=zone --set 'nodeSelectorExpressions[0].key=zone' --set 'nodeSelectorExpressions[0].operator=Exists'
fails 'extraEnv may not set MOTTE_POD_UID' --set 'extraEnv[0].name=MOTTE_POD_UID' --set 'extraEnv[0].value=x'
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/run
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/var/run
fails 'stateDir may not be /, /run' --set takeover.serve=true --set stateDir=/var/run/motte
exit $status
