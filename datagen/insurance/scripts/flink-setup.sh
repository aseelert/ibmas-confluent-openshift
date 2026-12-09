#!/usr/bin/env bash
# Create the insurance Flink SQL pipeline in CMF: sink tables, then the streaming statements.
#   scripts/flink-setup.sh            apply what does not exist yet
#   scripts/flink-setup.sh --recreate stop and delete the insurance-* statements first (needed after changing the SQL)
#   scripts/flink-setup.sh --kafka    also merge the direct Kafka feed (insurance.bronze.customers_direct) - only when the generator sends to Kafka as Avro
#   scripts/flink-setup.sh --infrastructure-only   create the CMF environment, catalog, database and pool
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); ROOT=$(cd "$D/../.." && pwd)
. "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
SQL="$D/flink-sql"
export FLINK_ENVIRONMENT=insurance-demo FLINK_CATALOG=insurance-catalog FLINK_DATABASE=insurance
ENV=$FLINK_ENVIRONMENT
POOL_FILE="$SQL/compute-pool.json"
POOL=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["metadata"]["name"])' "$POOL_FILE")
api() { bash "$ROOT/scripts/cmf-api.sh" "$@"; }
RECREATE=0; KAFKA=0; INFRA_ONLY=0
for a in "$@"; do
  case $a in
    --recreate) RECREATE=1;;
    --kafka) KAFKA=1;;
    --infrastructure-only) INFRA_ONLY=1;;
    *) echo "unknown option $a"; exit 2;;
  esac
done

ensure_resource() {
  local http
  http=$(CMF_ALLOW_NOT_FOUND=1 api GET "$1" | tail -1)
  case "$http" in
    'HTTP 200') echo "$1: exists";;
    'HTTP 404') echo "$1: creating"; api POST "$2" "$3" | tail -1;;
    *) return 1;;
  esac
}

umask 077
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
printf '{"name":"%s","kubernetesNamespace":"confluent"}\n' "$ENV" > "$work/environment.json"
ensure_resource "/environments/$ENV" /environments "$work/environment.json"
python3 - "$work/secret.json" <<'PY'
import base64
import json
import subprocess
import sys

def secret_data(secret, key):
    resource = json.loads(subprocess.check_output(["oc", "-n", "confluent", "get", "secret", secret, "-o", "json"]))
    return base64.b64decode(resource["data"][key]).decode()

ca = secret_data("retail-truststore", "ca.crt")
credentials = dict(line.split("=", 1) for line in secret_data("flink-kafka-cred", "plain.txt").splitlines() if "=" in line)
jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=%s password=%s;" % (
    json.dumps(credentials["username"]), json.dumps(credentials["password"]))
payload = {"apiVersion": "cmf.confluent.io/v1", "kind": "Secret", "metadata": {"name": "insurance-connection"},
           "spec": {"data": {"ssl.truststore.certificates": ca, "schema.registry.ssl.truststore.certificates": ca,
                             "sasl.jaas.config": jaas}}}
with open(sys.argv[1], "w") as out:
    json.dump(payload, out)
PY
ensure_resource /secrets/insurance-connection /secrets "$work/secret.json"
printf '%s\n' '{"apiVersion":"cmf.confluent.io/v1","kind":"EnvironmentSecretMapping","metadata":{"name":"insurance-connection"},"spec":{"secretName":"insurance-connection"}}' > "$work/mapping.json"
ensure_resource "/environments/$ENV/secret-mappings/insurance-connection" "/environments/$ENV/secret-mappings" "$work/mapping.json"
ensure_resource "/catalogs/kafka/$FLINK_CATALOG" /catalogs/kafka "$SQL/catalog.json"
ensure_resource "/catalogs/kafka/$FLINK_CATALOG/databases/$FLINK_DATABASE" "/catalogs/kafka/$FLINK_CATALOG/databases" "$SQL/database.json"
ensure_resource "/environments/$ENV/compute-pools/$POOL" "/environments/$ENV/compute-pools" "$POOL_FILE"
[ "$INFRA_ONLY" != 1 ] || exit 0

submit() { # submit <name> <sql-file> : create the statement if missing, then wait for RUNNING/COMPLETED
  local n=$1 f=$2 status
  status=$(CMF_ALLOW_NOT_FOUND=1 api GET "/environments/$ENV/statements/$n" | tail -1)
  case "$status" in
    'HTTP 200') FLINK_WAIT_ONLY=1 bash "$ROOT/scripts/flink-sql.sh" "$n" "$f" "$POOL";;
    'HTTP 404') bash "$ROOT/scripts/flink-sql.sh" "$n" "$f" "$POOL";;
    *) return 1;;
  esac
}

if [ $RECREATE = 1 ]; then
  for n in insurance-aggregate insurance-policies insurance-violations-postgres insurance-violations-kafka insurance-customers-postgres insurance-customers-kafka \
           insurance-create-curated-customers insurance-create-curated-policies insurance-create-violations insurance-create-aggregate; do
    api DELETE "/environments/$ENV/statements/$n" | tail -1
    for _ in $(seq 1 30); do
      status=$(CMF_ALLOW_NOT_FOUND=1 api GET "/environments/$ENV/statements/$n" | tail -1)
      [ "$status" = 'HTTP 404' ] && break
      sleep 5
    done
    [ "$status" = 'HTTP 404' ] || { echo "STOP: $n is still present" >&2; exit 1; }
  done
fi

oc apply -f "$D/openshift/flink-topics.yaml"
render() { # render <template> <source> <out> : replace __SRC__/__BASE__ with sources/customers-<source>.sql
  python3 - "$1" "$2" "$3" "$SQL" <<'PY'
import sys
tpl, src, out, sql = sys.argv[1:5]
template = open(tpl).read().replace("__SOURCE__", src)
if src == "postgres":
    source = "postgres-current" if "\n__SRC__\n" in template else "postgres-cdc"
else:
    source = "kafka-direct"
base = open(f"{sql}/sources/customers-{source}.sql").read().strip()
rendered = template.replace("\n__SRC__\n", f"\n{base}\n").replace("(__BASE__)", f"({base})")
if "__SRC__" in rendered or "__BASE__" in rendered:
    sys.exit(f"Unexpanded source placeholder in {tpl}")
open(out, "w").write(rendered)
PY
}
submit insurance-create-curated-customers "$SQL/10-create-curated-customers.sql"
submit insurance-create-curated-policies "$SQL/11-create-curated-policies.sql"
submit insurance-create-violations "$SQL/12-create-governance-violations.sql"
submit insurance-create-aggregate "$SQL/13-create-quality-agg.sql"
# Confirm the DDL registered typed outputs and Debezium has published both input schemas.
oc exec -i -n confluent schemaregistry-0 -c schemaregistry -- python3 - "$KAFKA" <<'PY'
import json
import ssl
import sys
import time
import urllib.request

required = {"insurance.silver.customers", "insurance.silver.policies_enriched", "insurance.gold.quality_by_source"}
outputs = {f"{topic}-{part}" for topic in required for part in ("key", "value")}
outputs.add("insurance.silver.violations-value")
inputs = {"insurance.bronze.customers-value", "insurance.bronze.policies-value"}
if sys.argv[1] == "1":
    inputs.add("insurance.bronze.customers_direct-value")
url = "https://schemaregistry-0.schemaregistry.confluent.svc.cluster.local:8081/subjects"
deadline = time.monotonic() + 120
while True:
    with urllib.request.urlopen(url, context=ssl._create_unverified_context(), timeout=10) as response:
        subjects = set(json.load(response))
    missing_outputs = outputs - subjects
    if missing_outputs:
        sys.exit("STOP: missing output schemas: " + ", ".join(sorted(missing_outputs)) +
                 ". Check for legacy KafkaTopic resources before retrying.")
    missing_inputs = inputs - subjects
    if not missing_inputs:
        break
    if time.monotonic() >= deadline:
        sys.exit("STOP: waiting for input schemas: " + ", ".join(sorted(missing_inputs)))
    time.sleep(5)
PY
render "$SQL/20-customers-merge.sql.tpl" postgres "$work/c-pg.sql"; submit insurance-customers-postgres "$work/c-pg.sql"
render "$SQL/21-violations.sql.tpl" postgres "$work/v-pg.sql";       submit insurance-violations-postgres "$work/v-pg.sql"
if [ $KAFKA = 1 ]; then
  render "$SQL/20-customers-merge.sql.tpl" kafka "$work/c-k.sql";    submit insurance-customers-kafka "$work/c-k.sql"
  render "$SQL/21-violations.sql.tpl" kafka "$work/v-k.sql";         submit insurance-violations-kafka "$work/v-k.sql"
fi
submit insurance-policies "$SQL/22-policies-enriched.sql"
submit insurance-aggregate "$SQL/23-quality-aggregate.sql"
echo "=== INSURANCE-FLINK-SETUP-DONE"
