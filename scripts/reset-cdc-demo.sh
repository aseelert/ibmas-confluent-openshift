#!/usr/bin/env bash
# Clear the retail CDC pipeline and its source tables. Rebuild with STEP=postgres, then cdc, then flinksql.
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
NS=confluent
. "$ROOT/scripts/connect.sh" >/dev/null
. "$ROOT/scripts/lib/ui.sh"
. "$ROOT/scripts/lib/lifecycle.sh"

case "${1:-}" in
  --yes) ;;
  '') ui_confirm "Reset retail source tables, Kafka topics, schemas and Flink statements?" || exit 1;;
  *) echo "usage: $0 [--yes]" >&2; exit 2;;
esac

retail_sql() {
  oc exec -i -n "$NS" deploy/postgres -c postgres -- sh -ec '
    export PGPASSWORD="$POSTGRESQL_ADMIN_PASSWORD"
    exec psql -h 127.0.0.1 -U postgres -d retail -v ON_ERROR_STOP=1 "$@"
  ' sh "$@"
}

# Verify the retail login before changing pipeline state.
retail_sql -c 'SELECT 1' </dev/null >/dev/null
del_flinksql

connector=cfk-connect-retail-postgres
resource=$(oc get connectors.platform.confluent.io "$connector" -n "$NS" --ignore-not-found -o name)
oc exec -i -n "$NS" connect-0 -c connect -- python3 - "$connector" "$resource" <<'PY'
import json
import ssl
import sys
import time
import urllib.error
import urllib.request

name, resource = sys.argv[1:]
base = f"https://connect-0.connect.confluent.svc.cluster.local:8083/connectors/{name}"
context = ssl._create_unverified_context()


def call(method, suffix):
    return urllib.request.urlopen(urllib.request.Request(base + suffix, method=method), context=context, timeout=10)


try:
    with call("PUT", "/stop"):
        pass
except urllib.error.HTTPError as error:
    if error.code == 404 and not resource:
        sys.exit(0)
    raise

for _ in range(30):
    with call("GET", "/status") as response:
        status = json.load(response)
    if status["connector"]["state"] == "STOPPED" and not status["tasks"]:
        break
    time.sleep(2)
else:
    sys.exit(f"{name} did not stop")

with call("DELETE", "/offsets"):
    pass
PY
del_cdc
oc delete deploy postgres-generator -n "$NS" --ignore-not-found --wait=true --timeout=120s
oc delete job postgres-setup -n "$NS" --ignore-not-found --wait=true --timeout=60s
retail_sql <<'SQL'
SELECT pg_drop_replication_slot(slot_name)
FROM pg_replication_slots WHERE slot_name = 'debezium_retail' AND database = current_database();
BEGIN;
DROP PUBLICATION IF EXISTS dbz_retail;
DROP TABLE IF EXISTS retail.orders, retail.customers;
COMMIT;
SQL
echo "Retail CDC reset complete. Rebuild with STEP=postgres, then cdc, then flinksql."
