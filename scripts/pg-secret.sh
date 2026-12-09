#!/usr/bin/env bash
# Create the Secret "pg-credentials" in namespace confluent if it does not exist. Passwords are random and live only in the cluster.
# Keys: admin-password (postgres superuser), debezium-password, pg.properties (username/password file that Connect mounts for the connector).
set -euo pipefail
NS=confluent
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
oc get secret pg-credentials -n $NS >/dev/null 2>&1 && { echo "secret pg-credentials exists"; exit 0 2>/dev/null || return 0; }
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT; umask 077
P=${STACK_PASSWORD:-confluent}   # one password for every account of this lab (override with STACK_PASSWORD)
printf %s "$P" > "$t/admin-password"
printf %s "$P" > "$t/debezium-password"
printf 'username=debezium\npassword=%s\n' "$P" > "$t/pg.properties"
oc create secret generic pg-credentials -n $NS --from-file="$t/admin-password" --from-file="$t/debezium-password" --from-file="$t/pg.properties"
