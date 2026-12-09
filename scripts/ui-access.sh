#!/usr/bin/env bash
# Display the demo UI routes and their application logins in the current terminal.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
NS=confluent

route_url() {
  local host
  host=$(oc get route "$1" -n "$NS" --ignore-not-found -o jsonpath='{.spec.host}') || return 1
  if [ -n "$host" ]; then printf 'https://%s\n' "$host"; else printf '%s\n' 'Route not installed'; fi
}

show_login() {
  local title=$1 route=$2 secret=$3 entry=$4 url value
  url=$(route_url "$route")
  printf '\n%s\n  URL       %s\n' "$title" "$url"
  [ "$url" != 'Route not installed' ] || return 0
  if [ -z "$secret" ]; then
    printf '  Login     No demo UI login configured\n'
    return 0
  fi
  value=$(oc get secret "$secret" -n "$NS" --ignore-not-found -o "go-template={{index .data \"$entry\"}}")
  if [ -z "$value" ] || [ "$value" = '<no value>' ]; then
    printf '  Login     Secret %s is missing or incomplete\n' "$secret"
    return 0
  fi
  printf '%s' "$value" | python3 -c '
import base64, sys

value = base64.b64decode(sys.stdin.read(), validate=True).decode().rstrip("\r\n")
if sys.argv[1] == "basic.txt":
    user, entry = value.split(":", 1)
    password, _ = entry.strip().rsplit(",", 1)
else:
    user, password = "admin", value
print(f"  Username  {user}\n  Password  {password}")
' "$entry"
}

show_login "Control Center (C3)" controlcenter basic-c3 basic.txt
show_login "Kafbat Kafka UI" kafka-ui kafka-ui-credentials ui-password
show_login "Confluent Manager for Apache Flink" cmf "" ""
show_login "Insurance Data Generator" insurance-datagen "" ""
