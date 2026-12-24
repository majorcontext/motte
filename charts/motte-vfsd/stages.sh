#!/bin/sh
# Says for each node of the plugin whether it is ready for a stage of `takeover`; it only reads. The exit status is 0
# only when every node is ready (docs/design/csi-takeover.md, Stages).
#
#   stages.sh NAMESPACE rolling WIRE
#   stages.sh NAMESPACE settled
#   stages.sh NAMESPACE retire
#   stages.sh NAMESPACE back TIME      TIME is like 2006-01-02T15:04:05Z
set -eu
usage='usage: stages.sh NAMESPACE rolling WIRE | settled | retire | back TIME'
ns=${1:?$usage}
stage=${2:?$usage}
list=$(mktemp)
trap 'rm -f "$list"' EXIT
if ! kubectl -n "$ns" get nodes,daemonsets,pods -o json > "$list"; then
  echo "NOT READY: kubectl failed, so nothing is known" >&2
  exit 1
fi
jq -nr --arg stage "$stage" --arg wire "${3:-}" --arg since "${3:-}" -f "$(dirname "$0")/stages.jq" "$list"
