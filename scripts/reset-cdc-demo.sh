#!/usr/bin/env bash
# Remove the CDC demo data so it can be created again from scratch (needed after PostgreSQL is replaced, because the replication slot is gone).
# DELETES: the two Flink statements and their Flink clusters, the topics retail.curated.orders-flat, retail.agg.sales-by-country, retail.cdc.*, their schemas,
# the Debezium connector, the PostgreSQL deployment, generator, setup job and data volume.
# KEEPS: Kafka, Schema Registry, Connect, Control Center, CMF, the catalog, database and compute pool, the Datagen connector and its topic.
# Rebuild with:  STEP=postgres bash scripts/install.sh; STEP=cdc bash scripts/install.sh; STEP=flinksql bash scripts/install.sh
set -uo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$D/scripts/connect.sh" >/dev/null
NS=confluent
api() { bash "$D/scripts/cmf-api.sh" "$@" | tail -1; }
echo "== Flink statements"
for s in retail-sales-by-country retail-orders-flat retail-create-sales-by-country retail-create-orders-flat; do echo "$s: $(api DELETE /environments/retail-demo/statements/$s)"; done
echo "== Debezium connector and topics"
# The Debezium offset (LSN) lives in Connect's offsets topic and survives deleting the Connector; a new PostgreSQL would fail with
# "no longer available on the server". Stop the connector and clear its offsets first (the Connect image has Python, not curl).
oc exec -i -n $NS connect-0 -c connect -- python3 - <<'PY' 2>&1 | tail -3
import urllib.request, urllib.error, time, ssl
X = ssl._create_unverified_context()
B = "https://connect-0.connect.confluent.svc.cluster.local:8083/connectors/cfk-connect-postgres"
def call(m, p=""):
    try:
        return urllib.request.urlopen(urllib.request.Request(B + p, method=m), context=X).status
    except urllib.error.HTTPError as e:
        return e.code
print("stop", call("PUT", "/stop")); time.sleep(10); print("delete offsets", call("DELETE", "/offsets"))
PY
oc delete connectors.platform.confluent.io cfk-connect-postgres -n $NS --ignore-not-found --wait=true --timeout=120s
oc delete kafkatopics.platform.confluent.io retail.cdc.customers retail.cdc.orders -n $NS --ignore-not-found --wait=true --timeout=120s
bash "$(dirname "$0")/kafka-admin.sh" >/dev/null 2>&1; oc exec -n $NS kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --command-config /tmp/admin.properties --delete --if-exists --topic retail.curated.orders-flat 2>&1 | tail -1
bash "$(dirname "$0")/kafka-admin.sh" >/dev/null 2>&1; oc exec -n $NS kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --command-config /tmp/admin.properties --delete --if-exists --topic retail.agg.sales-by-country 2>&1 | tail -1
echo "== Schema Registry subjects (soft then hard delete)"
# The Schema Registry image has no curl, the Connect image has Python.
sr_delete() {
  oc exec -n $NS connect-0 -c connect -- python3 -c '
import sys, ssl, urllib.request, urllib.error
X = ssl._create_unverified_context()
url = "https://schemaregistry.confluent.svc.cluster.local:8081/subjects/" + sys.argv[1]
try:
    print(sys.argv[1], urllib.request.urlopen(urllib.request.Request(url, method="DELETE"), context=X).status)
except urllib.error.HTTPError as e:
    print(sys.argv[1], e.code)
' "$1"
}
for sub in retail.curated.orders-flat-value retail.agg.sales-by-country-key retail.agg.sales-by-country-value retail.cdc.customers-key retail.cdc.customers-value retail.cdc.orders-key retail.cdc.orders-value; do
  sr_delete "$sub"; sr_delete "$sub?permanent=true"
done
echo "== PostgreSQL"
oc delete deploy postgres-generator postgres -n $NS --ignore-not-found --wait=true --timeout=120s
oc delete job postgres-setup -n $NS --ignore-not-found --wait=true --timeout=60s
oc delete pvc postgres-data -n $NS --ignore-not-found --wait=true --timeout=120s
oc get pods -n $NS --no-headers | grep -E "postgres|orders-flat|sales-by" || echo "none left"
