#!/usr/bin/env bash
# Rack awareness needs a zone label on the worker nodes. This lab has one site and no zone labels, so the four workers are split into
# three LOGICAL racks. Real clusters already carry topology.kubernetes.io/zone from the platform: then skip this script.
# Remove again with: oc label node <n> topology.kubernetes.io/zone-
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
i=0
for n in $(oc get nodes -l node-role.kubernetes.io/worker,'!node-role.kubernetes.io/master' -o name | sort); do
  cur=$(oc get "$n" -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')
  if [ -n "$cur" ]; then echo "$n: zone $cur (kept)"; i=$((i+1)); continue; fi
  z=rack-$(printf '\x'$(printf %x $((97 + i % 3))))
  oc label "$n" topology.kubernetes.io/zone="$z" && echo "$n -> $z"; i=$((i+1))
done
