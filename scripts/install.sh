#!/usr/bin/env bash
# Install Confluent Platform (KRaft, small) + Flink on OpenShift in the namespace "confluent". Run in tmux (or via scripts/on-bastion.sh).
# Needs: oc logged in as cluster-admin (oc whoami), helm 3/4, internet access to packages.confluent.io and Docker Hub.
# Stops at the first error. Re-runnable (helm upgrade --install, oc apply).
#   STEP=operator|platform|postgres|connect|cdc|kafkaui|flink|monitoring|routes|flinksql|all   (default all)
set -euo pipefail
NS=confluent
DIR=$(cd "$(dirname "$0")/.." && pwd)
. "$DIR/scripts/connect.sh"
. "$DIR/versions.env"   # CFK_CHART, FLINK_OP, CMF (exact pins)
STEP=${STEP:-all}
step() { echo; echo "=================== $(date +%T) $*"; }
helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
helm repo update confluentinc >/dev/null

if [ "$STEP" = all ] || [ "$STEP" = operator ]; then
  step "1 namespace and Confluent for Kubernetes operator $CFK_CHART"
  oc get ns $NS >/dev/null 2>&1 || oc new-project $NS >/dev/null
  # namespaced=true: the operator manages only this namespace. podSecurity.enabled=false: OpenShift default SCC (restricted-v2) assigns the IDs.
  helm upgrade --install confluent-operator confluentinc/confluent-for-kubernetes --version $CFK_CHART \
    --namespace $NS --set namespaced=true --set podSecurity.enabled=false --wait --timeout 10m
  oc get pods -n $NS
fi

if [ "$STEP" = all ] || [ "$STEP" = platform ]; then
  step "2 Confluent Platform: 3 KRaft controllers, 3 brokers, Schema Registry, Control Center"
  # security and placement first: CA for the generated certificates, node zone labels, Kafka service account, NetworkPolicy
  bash "$DIR/scripts/tls-ca.sh"
  bash "$DIR/scripts/label-zones.sh"
  oc apply -f "$DIR/manifests/rbac-kafka.yaml" -f "$DIR/manifests/networkpolicy.yaml"
  oc apply -f "$DIR/manifests/confluent-platform.yaml" --dry-run=server
  oc apply -f "$DIR/manifests/confluent-platform.yaml"
  for r in kraftcontroller kafka schemaregistry controlcenter; do
    echo "waiting for $r ..."
    for i in $(seq 1 90); do
      s=$(oc get $r $r -n $NS -o jsonpath='{.status.phase}' 2>/dev/null || true)
      [ "$s" = RUNNING ] && break; sleep 10
    done
    echo "$r phase=$s"; [ "$s" = RUNNING ] || { oc get pods -n $NS; echo "STOP: $r not running"; exit 1; }
  done
  oc get pods,pvc -n $NS
fi

if [ "$STEP" = all ] || [ "$STEP" = postgres ]; then
  step "2a PostgreSQL with logical decoding, setup job and data generator (Secret pg-credentials is created first)"
  bash "$DIR/scripts/pg-secret.sh"
  oc apply -f "$DIR/manifests/postgres.yaml"
  oc wait --for=condition=complete job/postgres-setup -n $NS --timeout=600s
fi

if [ "$STEP" = all ] || [ "$STEP" = connect ]; then
  step "2b Kafka Connect with the Datagen connector (plugin is installed from Confluent Hub at pod start, about 7 minutes)"
  oc apply -f "$DIR/manifests/connect.yaml"
  for i in $(seq 1 90); do
    s=$(oc get connect connect -n $NS -o jsonpath='{.status.phase}' 2>/dev/null || true)
    [ "$s" = RUNNING ] && break; sleep 10
  done
  echo "connect phase=$s"; [ "$s" = RUNNING ] || { oc get pods -n $NS; echo "STOP: connect not running"; exit 1; }
fi

if [ "$STEP" = all ] || [ "$STEP" = cdc ]; then
  step "2c Debezium PostgreSQL CDC connector and its topics"
  oc apply -f "$DIR/manifests/postgres-cdc.yaml"
  for i in $(seq 1 30); do
    st=$(oc exec -n $NS connect-0 -c connect -- curl -sk -m 8 https://connect-0.connect.confluent.svc.cluster.local:8083/connectors/cfk-connect-postgres/status 2>/dev/null || true)
    echo "$st" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"' && break; sleep 10
  done
  echo "$st"
fi

if [ "$STEP" = all ] || [ "$STEP" = kafkaui ]; then
  step "2d Kafbat UI (Kafka, Schema Registry and Connect browser, TLS trust from retail-truststore)"
  oc apply -f "$DIR/manifests/kafka-ui.yaml"
  oc rollout status deploy/kafka-ui -n $NS --timeout=300s
fi

if [ "$STEP" = all ] || [ "$STEP" = flink ]; then
  step "3 Flink Kubernetes Operator (cert-manager already exists on the cluster, not installed again)"
  oc get crd certificates.cert-manager.io >/dev/null
  # Helm installs a chart's crds/ only on first install and never upgrades them (Apache Flink operator upgrade docs): apply them
  # explicitly, server-side, before every install or upgrade. CFK is different: its operator upgrades its own CRDs (manageCRDs=true).
  helm show crds confluentinc/flink-kubernetes-operator --version "$FLINK_OP" | oc apply --server-side --force-conflicts -f -
  helm upgrade --install cp-flink-kubernetes-operator confluentinc/flink-kubernetes-operator --version "$FLINK_OP" \
    --namespace $NS --set watchNamespaces="{$NS}" \
    --set podSecurityContext.runAsUser=null --set podSecurityContext.runAsGroup=null --wait --timeout 10m
  step "4 Confluent Manager for Apache Flink (CMF)"
  helm upgrade --install cmf confluentinc/confluent-manager-for-apache-flink --version "$CMF" \
    --namespace $NS --set encryption.enabled=false --set watchNamespaces="{$NS}" \
    --set podSecurity.securityContext.fsGroup=null --set podSecurity.securityContext.runAsUser=null --wait --timeout 10m
  oc get pods -n $NS
fi
if [ "$STEP" = all ] || [ "$STEP" = monitoring ]; then
  step "4b alerts: user workload monitoring on, PodMonitor and PrometheusRule for namespace confluent"
  # Adds enableUserWorkload to the existing cluster-monitoring-config (all other keys stay); cluster-wide switch, harmless if already on.
  if ! oc get cm cluster-monitoring-config -n openshift-monitoring -o jsonpath='{.data.config\.yaml}' | grep -q enableUserWorkload; then
    cur=$(oc get cm cluster-monitoring-config -n openshift-monitoring -o jsonpath='{.data.config\.yaml}')
    printf 'enableUserWorkload: true\n%s\n' "$cur" > /tmp/cmc.yaml
    oc create cm cluster-monitoring-config -n openshift-monitoring --from-file=config.yaml=/tmp/cmc.yaml --dry-run=client -o yaml | oc apply -f -
  fi
  oc apply -f "$DIR/manifests/monitoring.yaml"
fi

if [ "$STEP" = all ] || [ "$STEP" = routes ]; then
  step "5 routes (edge TLS, router certificate) for Control Center and CMF"
  # Control Center speaks TLS now (CFK generated cert), so the route re-encrypts and trusts our CA
  if ! oc get route controlcenter -n $NS >/dev/null 2>&1; then
    ca=$(mktemp); oc get secret retail-truststore -n $NS -o jsonpath='{.data.ca\.crt}' | base64 -d > "$ca"
    oc create route reencrypt controlcenter --service=controlcenter --port=9021 --dest-ca-cert="$ca" -n $NS; rm -f "$ca"
  fi
  oc get route kafka-ui -n $NS >/dev/null 2>&1 || oc create route edge kafka-ui --service=kafka-ui --port=http -n $NS
  oc get route cmf -n $NS >/dev/null 2>&1 || oc create route edge cmf --service=cmf-service --port=cmf-service-https -n $NS
  oc get route -n $NS
fi
if [ "$STEP" = all ] || [ "$STEP" = flinksql ]; then
  step "6 Flink SQL on the CDC topics: environment, Kafka catalog and database, compute pool, tables, streaming statements (about 8 minutes)"
  bash "$DIR/scripts/flink-sql-setup.sh"
fi
step "done"; helm list -n $NS; oc get pods -n $NS
echo "=== CONFLUENT-INSTALL-DONE"
