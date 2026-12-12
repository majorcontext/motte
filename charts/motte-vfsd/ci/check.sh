#!/bin/sh
# Renders the chart for each case of ci/cases and compares it with ci/golden; --update rewrites the golden files.
# A render that must fail is listed with the text of its error.
set -eu
cd "$(dirname "$0")/.."
status=0
for f in ci/cases/*.yaml; do
  name=$(basename "$f" .yaml)
  out=$(helm template motte-vfsd . -f ci/common.yaml -f "$f")
  if [ "${1:-}" = --update ]; then
    printf '%s\n' "$out" > "ci/golden/$name.yaml"
  elif ! printf '%s\n' "$out" | diff -u "ci/golden/$name.yaml" - ; then
    echo "the render of $name differs from ci/golden/$name.yaml" >&2
    status=1
  fi
done
if helm template motte-vfsd . -f ci/common.yaml --set takeover.rollingUpdate=true 2>&1 | grep -q 'takeover.rollingUpdate needs takeover.serve and takeover.standaloneRegistrar'; then :; else
  echo "takeover.rollingUpdate without the two stages before it must not render" >&2
  status=1
fi
exit $status
