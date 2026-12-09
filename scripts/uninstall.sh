#!/usr/bin/env bash
# Remove everything installed by install.sh. DESTROYS the Kafka data (PVCs on managed-nfs-storage are deleted with the namespace).
# Cluster-scoped CRDs of Confluent and Flink are left in place. Run in tmux.
set -euo pipefail
DIR=$(cd "$(dirname "$0")/.." && pwd)
exec bash "$DIR/scripts/cfctl" delete all "$@"
