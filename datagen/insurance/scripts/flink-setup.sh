#!/usr/bin/env bash
# Create the insurance Flink SQL pipeline in CMF: sink tables, then the streaming statements.
#   scripts/flink-setup.sh            apply what does not exist yet
#   scripts/flink-setup.sh --recreate stop and delete the insurance-* statements first (needed after changing the SQL)
#   scripts/flink-setup.sh --kafka    also merge the direct Kafka feed (insurance.bronze.customers_direct) - only when the generator sends to Kafka as Avro
# Reuses the platform scripts: ../../../scripts/cmf-api.sh (route + REST), same environment retail-demo, catalog, database and compute pool.
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); ROOT=$(cd "$D/../.." && pwd)
. "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
SQL="$D/flink-sql"; ENV=retail-demo
api() { bash "$ROOT/scripts/cmf-api.sh" "$@"; }
RECREATE=0; KAFKA=0
for a in "$@"; do case $a in --recreate) RECREATE=1;; --kafka) KAFKA=1;; *) echo "unknown option $a"; exit 2;; esac; done

submit() { # submit <name> <sql-file> : create the statement if missing, then wait for RUNNING/COMPLETED
  local status
  status=$(CMF_ALLOW_NOT_FOUND=1 api GET "/environments/$ENV/statements/$1" | tail -1)
  case "$status" in
    'HTTP 200') FLINK_WAIT_ONLY=1 bash "$ROOT/scripts/flink-sql.sh" "$@";;
    'HTTP 404') bash "$ROOT/scripts/flink-sql.sh" "$@";;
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
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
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
# A topic made before its DDL can appear as an inferred raw-bytes table. Confirm the expected Avro schemas before starting jobs.
oc exec -i -n confluent schemaregistry-0 -c schemaregistry -- python3 - <<'PY'
import json
import ssl
import sys
import urllib.request

required = {"insurance.silver.customers", "insurance.silver.policies_enriched", "insurance.gold.quality_by_source"}
subjects = {f"{topic}-{part}" for topic in required for part in ("key", "value")}
subjects.add("insurance.silver.violations-value")
url = "https://schemaregistry-0.schemaregistry.confluent.svc.cluster.local:8081/subjects"
with urllib.request.urlopen(url, context=ssl._create_unverified_context(), timeout=10) as response:
    missing = subjects - set(json.load(response))
if missing:
    sys.exit("STOP: missing output schemas: " + ", ".join(sorted(missing)) +
             ". Check for legacy KafkaTopic resources before retrying.")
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
