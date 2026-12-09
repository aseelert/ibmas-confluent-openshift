#!/usr/bin/env bash
# A namespace stuck in Terminating: show what holds it and remove the finalizers of the CFK / CMF / Flink operator resources.
#   scripts/unstick-namespace.sh            show only (no change)
#   scripts/unstick-namespace.sh --fix      strip the finalizers (only when the operators are gone or cannot finish)
# Why it happens: CFK custom resources (Connector, KafkaTopic, Schema, ...) carry finalizers that the operator runs against Kafka, Connect or Schema
# Registry. If the operator or those clusters are deleted first, nobody can finish them and the namespace waits for ever.
set -uo pipefail
NS=${NS:-confluent}
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null || exit 1
phase=$(oc get ns "$NS" -o jsonpath='{.status.phase}' 2>/dev/null) || { echo "namespace $NS does not exist"; exit 0; }
echo "namespace $NS: $phase"
oc get ns "$NS" -o jsonpath='{range .status.conditions[*]}{.type}={.status}: {.message}{"\n"}{end}' | grep -v "=False"
echo "--- resources with finalizers"
for crd in $(oc get crd -o name | sed 's#.*/##' | grep -E '\.confluent\.io$|\.flink\.apache\.org$'); do
  for r in $(oc get "$crd" -n "$NS" -o name 2>/dev/null); do
    f=$(oc get "$r" -n "$NS" -o jsonpath='{.metadata.finalizers}' 2>/dev/null); [ -n "$f" ] || continue
    echo "$r  $f"
    [ "${1:-}" = --fix ] && oc patch "$r" -n "$NS" --type merge -p '{"metadata":{"finalizers":null}}' >/dev/null && echo "   finalizer removed"
  done
done
[ "${1:-}" = --fix ] || echo "(nothing changed; run with --fix to remove the finalizers)"
