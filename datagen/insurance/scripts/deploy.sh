#!/usr/bin/env bash
# Build and deploy the insurance data generator into the namespace "confluent" (2 web replicas + init Job + CronJob every 10 s).
#   STEP=secret|build|topics|app|connector|flink|all     (default all; flink = Flink SQL merge + governance, needs CMF)
# Needs: oc logged in as admin, the platform from ../../../scripts/install.sh (Kafka, Schema Registry, PostgreSQL, Connect, CMF).
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); ROOT=$(cd "$D/../.." && pwd); NS=confluent
. "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
. "$ROOT/scripts/lib/ui.sh"
STEP=${STEP:-all}; step() { echo; echo "=================== $(date +%T) $*"; }
want() { [ "$STEP" = all ] || [ "$STEP" = "$1" ]; }

if want secret; then
  step "1 Secret datagen-credentials (password for the PostgreSQL role 'datagen' from STACK_PASSWORD, kept only in the cluster)"
  if oc get secret datagen-credentials -n $NS >/dev/null 2>&1; then echo "exists"; else
    oc create secret generic datagen-credentials -n $NS --from-literal=app-password="${STACK_PASSWORD:-confluent}"; fi
fi

if want build; then
  step "2 Image: local buildx (linux/amd64) and push to Docker Hub (needs docker login; the OpenShift internal registry is disabled)"
  IMAGE=${IMAGE:-docker.io/aseelert/insurance-data-generator:CFK-ORA-PG}
  RELEASE=${RELEASE:-$(git -C "$D" rev-parse --short HEAD 2>/dev/null || echo dev)$(git -C "$D" diff --quiet HEAD -- "$D" 2>/dev/null || echo -dirty)}
  # The solution guide (docs/explainer.html of the repository) goes into the image, so the pages can link to it at /explainer.
  GUIDE="$D/../../docs/explainer.html"; BUNDLED="$D/app/static/explainer.html"
  [ -f "$GUIDE" ] && cp "$GUIDE" "$BUNDLED" || echo "   no docs/explainer.html found: the image is built without the solution guide"
  docker buildx build --platform linux/amd64 --build-arg BASE_IMAGE="${BASE_IMAGE:-python:3.13-slim}" \
    --build-arg RELEASE="$RELEASE" --build-arg BUILT="$(date -u +%Y-%m-%dT%H:%MZ)" -t "$IMAGE" --push "$D" || { rm -f "$BUNDLED"; exit 1; }
  rm -f "$BUNDLED"                         # a copy for the build only, the file lives in docs/
fi

if want topics; then
  step "3 Direct Kafka input topics (replication factor 3, min ISR 2)"
  oc apply -f "$D/openshift/flink-topics.yaml"
fi

if want app; then
  step "4 Application: ConfigMap, PVC, Deployment (2 replicas), Service, Route, init Job, CronJob"
  oc delete job insurance-datagen-init -n $NS --ignore-not-found >/dev/null   # a finished Job is immutable: recreate to re-run the idempotent init
  oc apply -f "$D/openshift/datagen.yaml"
  oc wait --for=condition=complete job/insurance-datagen-init -n $NS --timeout=300s \
    || { echo "The init Job did not finish. Its log:"; oc logs job/insurance-datagen-init -n $NS --tail=40 || true; exit 1; }
  # The image tag is fixed, so a new image changes nothing in the Deployment and nothing would roll: restart the web pods
  # (imagePullPolicy Always fetches the new image).
  oc rollout restart deployment/insurance-datagen -n $NS
  oc rollout status deployment/insurance-datagen -n $NS --timeout=300s
  oc get pods -l app=insurance-datagen -n $NS -o wide
  echo "UI: https://$(oc get route insurance-datagen -n $NS -o jsonpath='{.spec.host}')"
fi

if want connector; then
  step "5 Debezium connector cfk-connect-insurance-postgres (needs Connect RUNNING and init Job done)"
  oc apply -f "$D/openshift/connector.yaml"
  wait_connector "$NS" cfk-connect-insurance-postgres
fi

if want flink; then
  step "6 Flink SQL: silver customers (correct rows), silver violations (rejected rows), silver policies, three gold topics from silver"
  bash "$D/scripts/flink-setup.sh"
fi
echo "=== INSURANCE-DATAGEN-DEPLOY-DONE"
