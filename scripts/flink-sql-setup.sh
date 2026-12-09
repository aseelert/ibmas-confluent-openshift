#!/usr/bin/env bash
# Set up Flink SQL on the CDC topics through the CMF REST API. Safe to run again: anything that exists is skipped.
#   environment retail-demo -> Kafka catalog -> Kafka database -> compute pool -> tables (the topics are created by the CREATE TABLE, RF 3, 3 buckets) -> the two streaming statements
# Needs: CMF and its route (STEP=flink and STEP=routes), Kafka, Schema Registry and the CDC topics retail.bronze.* (STEP=cdc).
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$D/scripts/connect.sh" >/dev/null
NS=confluent
api() { bash "$D/scripts/cmf-api.sh" "$@"; }
code() { CMF_ALLOW_NOT_FOUND=1 api "$@" | tail -1 | awk '{print $2}'; }
ensure() { # ensure <label> <get-path> <post-path> <json-file>
  local c; c=$(code GET "$2")
  case "$c" in
    200) echo "$1: exists";;
    404) echo "$1: creating"; api POST "$3" "$4" | tail -1;;
    *) return 1;;
  esac; }
stmt() { # stmt <name> <sql file>: submit once, wait for the phase
  local c; c=$(code GET "/environments/retail-demo/statements/$1")
  case "$c" in
    200) FLINK_WAIT_ONLY=1 bash "$D/scripts/flink-sql.sh" "$1" "$2";;
    404) bash "$D/scripts/flink-sql.sh" "$1" "$2";;
    *) return 1;;
  esac; }

# environment retail-demo (also created by flink-test.sh)
t=$(mktemp); trap 'rm -f "$t"' EXIT
echo '{"name":"retail-demo","kubernetesNamespace":"confluent"}' > "$t"
ensure "environment retail-demo" /environments/retail-demo /environments "$t"
# TLS to Kafka and Schema Registry: the CA certificate (PEM) goes into a CMF secret that is mapped to the environment and merged into the connection
# config as ssl.truststore.certificates. UNCONFIRMED: the exact secret / mapping REST paths and whether SR clients accept PEM; check the first run.
python3 - "$t" <<'PY'
import json,subprocess,sys
ca=subprocess.check_output(["oc","get","secret","retail-truststore","-n","confluent","-o","jsonpath={.data.ca\\.crt}"]).decode()
import base64; pem=base64.b64decode(ca).decode()
data={"ssl.truststore.certificates":pem,"schema.registry.ssl.truststore.certificates":pem}
# SASL/PLAIN login of the flink user (secret flink-kafka-cred, key plain.txt), when client authentication is enabled
cred=base64.b64decode(subprocess.check_output(["oc","get","secret","flink-kafka-cred","-n","confluent","-o","jsonpath={.data.plain\\.txt}"])).decode()
kv=dict(l.split("=",1) for l in cred.splitlines() if "=" in l)
data["sasl.jaas.config"]='org.apache.kafka.common.security.plain.PlainLoginModule required username=%s password=%s;'%(json.dumps(kv["username"]),json.dumps(kv["password"]))
json.dump({"apiVersion":"cmf.confluent.io/v1","kind":"Secret","metadata":{"name":"retail-ca-secret"},"spec":{"data":data}},open(sys.argv[1],"w"))
PY
ensure "secret retail-ca-secret" /secrets/retail-ca-secret /secrets "$t"
echo '{"apiVersion":"cmf.confluent.io/v1","kind":"EnvironmentSecretMapping","metadata":{"name":"retail-ca-secret"},"spec":{"secretName":"retail-ca-secret"}}' > "$t"
ensure "secret mapping" /environments/retail-demo/secret-mappings/retail-ca-secret /environments/retail-demo/secret-mappings "$t"
ensure "catalog retail-catalog" /catalogs/kafka/retail-catalog /catalogs/kafka "$D/flink-sql/catalog.json"
ensure "database retail" /catalogs/kafka/retail-catalog/databases/retail /catalogs/kafka/retail-catalog/databases "$D/flink-sql/database.json"
ensure "compute pool retail-sql-pool" /environments/retail-demo/compute-pools/retail-sql-pool /environments/retail-demo/compute-pools "$D/flink-sql/compute-pool.json"

# The output topics are created by the CREATE TABLE statements (RF 3 and 3 buckets in the SQL). A KafkaTopic resource would create them
# without an Avro schema and Flink would then read the topic as raw key/val bytes.
stmt retail-create-silver-orders-flat "$D/flink-sql/statements/01-create-tables.sql"
stmt retail-create-gold-sales-by-country "$D/flink-sql/statements/03-create-sales-by-country.sql"
stmt retail-silver-orders-flat "$D/flink-sql/statements/02-orders-flat.sql"
stmt retail-gold-sales-by-country "$D/flink-sql/statements/04-sales-by-country.sql"
echo "=== FLINK-SQL-SETUP-DONE"
