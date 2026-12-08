#!/usr/bin/env bash
# Remove everything installed by install.sh. DESTROYS the Kafka data (PVCs on managed-nfs-storage are deleted with the namespace).
# Cluster-scoped CRDs of Confluent and Flink are left in place. Run in tmux.
set -uo pipefail
NS=confluent
DIR=$(cd "$(dirname "$0")/.." && pwd)
. "$DIR/scripts/connect.sh"
helm uninstall cmf -n $NS; helm uninstall cp-flink-kubernetes-operator -n $NS
oc delete -f "$DIR/manifests/connect.yaml" --ignore-not-found --wait=true --timeout=300s
oc delete -f "$DIR/manifests/confluent-platform.yaml" --wait=true --timeout=600s
helm uninstall confluent-operator -n $NS
oc delete project $NS --wait=true --timeout=600s
