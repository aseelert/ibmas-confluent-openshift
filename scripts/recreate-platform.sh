#!/usr/bin/env bash
# Delete the four Confluent Platform resources AND their data volumes, then create them again from confluent-platform.yaml.
# Needed when the KRaft controller count changes (quorum). The operator, Flink operator and CMF stay. Destroys Kafka data.
set -euo pipefail
NS=confluent; DIR=$(cd "$(dirname "$0")/.." && pwd)
. "$DIR/scripts/connect.sh"
oc delete controlcenter,schemaregistry,kafka,kraftcontroller --all -n $NS --wait=true --timeout=600s
oc delete pvc -n $NS -l 'platform.confluent.io/type in (kafka,kraft,controlcenter)' --wait=true --timeout=300s 2>&1 | tail -3
oc delete pvc -n $NS data0-kafka-0 data0-kraftcontroller-0 data0-controlcenter-0 prometheus-data-controlcenter-0 --ignore-not-found --wait=true --timeout=300s
oc delete secret ca-pair-sslcerts retail-truststore -n $NS --ignore-not-found
oc delete pvc data0-kafka-1 data0-kafka-2 data0-kraftcontroller-1 data0-kraftcontroller-2 -n $NS --ignore-not-found --wait=true --timeout=300s
oc get pods,pvc -n $NS
STEP=platform bash "$DIR/scripts/install.sh"
echo "=== RECREATE-DONE"
