#!/usr/bin/env bash
# Build and deploy the insurance data generator into the namespace "confluent" (2 web replicas + init Job + CronJob every 10 s).
#   STEP=secret|build|topics|app|connector|flink|all     (default all; flink = Flink SQL merge + governance, needs CMF)
# Needs: oc logged in as admin, the platform from ../../../scripts/install.sh (Kafka, Schema Registry, PostgreSQL, Connect, CMF).
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); ROOT=$(cd "$D/../.." && pwd); NS=confluent
. "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
STEP=${STEP:-all}; step() { echo; echo "=================== $(date +%T) $*"; }
want() { [ "$STEP" = all ] || [ "$STEP" = "$1" ]; }

if want secret; then
  step "1 Secret datagen-credentials (random password for the PostgreSQL role 'datagen', kept only in the cluster)"
  if oc get secret datagen-credentials -n $NS >/dev/null 2>&1; then echo "exists"; else
    oc create secret generic datagen-credentials -n $NS --from-literal=app-password="$(openssl rand -hex 16)"; fi
fi

if want build; then
  step "2 Image build in the cluster (BuildConfig, binary build from this folder, result: ImageStream insurance-datagen:latest)"
  oc apply -f "$D/openshift/datagen.yaml" --dry-run=server >/dev/null
  oc apply -f - <<YAML
apiVersion: image.openshift.io/v1
kind: ImageStream
metadata: {name: insurance-datagen, namespace: $NS}
spec: {lookupPolicy: {local: true}}
---
apiVersion: build.openshift.io/v1
kind: BuildConfig
metadata: {name: insurance-datagen, namespace: $NS}
spec:
  source: {type: Binary}
  strategy: {type: Docker, dockerStrategy: {}}
  output: {to: {kind: ImageStreamTag, name: "insurance-datagen:latest"}}
YAML
  oc start-build insurance-datagen --from-dir="$D" --follow --wait -n $NS
fi

if want topics; then
  step "3 Topics (replication factor 3, min ISR 2)"
  oc apply -f "$D/openshift/flink-topics.yaml"
fi

if want app; then
  step "4 Application: ConfigMap, PVC, Deployment (2 replicas), Service, Route, init Job, CronJob"
  oc delete job insurance-datagen-init -n $NS --ignore-not-found >/dev/null   # a finished Job is immutable: recreate to re-run the idempotent init
  oc apply -f "$D/openshift/datagen.yaml"
  oc wait --for=condition=complete job/insurance-datagen-init -n $NS --timeout=300s
  oc rollout status deployment/insurance-datagen -n $NS --timeout=300s
  oc get pods -l app=insurance-datagen -n $NS -o wide
  echo "UI: https://$(oc get route insurance-datagen -n $NS -o jsonpath='{.spec.host}')"
fi

if want connector; then
  step "5 Debezium connector insurance-cdc-postgres (needs Connect RUNNING and init Job done)"
  oc apply -f "$D/openshift/connector.yaml"
  for i in $(seq 1 30); do
    st=$(oc exec -n $NS connect-0 -c connect -- curl -s -m 8 http://localhost:8083/connectors/insurance-cdc-postgres/status 2>/dev/null || true)
    echo "$st" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"' && break; sleep 10
  done
  echo "$st"
fi

if want flink; then
  step "6 Flink SQL: curated customers/policies, governance violations, quality aggregate"
  bash "$D/scripts/flink-setup.sh"
fi
echo "=== INSURANCE-DATAGEN-DEPLOY-DONE"
