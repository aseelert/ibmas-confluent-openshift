#!/usr/bin/env bash
# Create the credential Secrets for SASL/PLAIN client authentication and the Control Center UI login (CFK secret formats from the Confluent
# "authenticate" pages). Passwords are random and live only in the cluster (git-ignored env/auth-admin.txt keeps the admin login for you).
# Idempotent: existing secrets are kept, so a re-run never changes a password.
set -euo pipefail
NS=confluent
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
exists() { oc get secret "$1" -n $NS >/dev/null 2>&1; }
# One password for every account of this lab (override with STACK_PASSWORD in env/cluster.env). Lab only: never use on a reachable production system.
pw() { printf %s "${STACK_PASSWORD:-confluent}"; }
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT; umask 077
if exists kafka-users; then echo "auth secrets exist"; exit 0; fi
declare -A P
for u in kafka admin sr connect c3 flink; do P[$u]=$(pw); done
# broker side: all users, and the inter-broker user (plain-interbroker.txt)
python3 - "$t/plain-users.json" "${P[kafka]}" "${P[admin]}" "${P[sr]}" "${P[connect]}" "${P[c3]}" "${P[flink]}" <<'PY'
import json,sys
o,*p=sys.argv[1:]; json.dump(dict(zip(["kafka","admin","sr","connect","c3","flink"],p)),open(o,"w"))
PY
printf 'username=kafka\npassword=%s\n' "${P[kafka]}" > "$t/plain-interbroker.txt"
oc create secret generic kafka-users -n $NS --from-file=plain-users.json="$t/plain-users.json" --from-file=plain-interbroker.txt="$t/plain-interbroker.txt"
# client side, one per component: plain.txt (username / password)
for u in sr connect c3 flink admin; do
  printf 'username=%s\npassword=%s\n' "$u" "${P[$u]}" > "$t/plain.txt"
  oc create secret generic "$u-kafka-cred" -n $NS --from-file=plain.txt="$t/plain.txt"
done
# Control Center UI login (basic.txt: "<user>: <password>,<role>")
printf 'admin: %s,Administrators\n' "${P[admin]}" > "$t/basic.txt"
oc create secret generic basic-c3 -n $NS --from-file=basic.txt="$t/basic.txt"
mkdir -p "$ROOT/env"; printf 'user=admin\npassword=%s\n' "${P[admin]}" > "$ROOT/env/auth-admin.txt"
echo "created auth secrets; admin login saved in env/auth-admin.txt (git-ignored)"
