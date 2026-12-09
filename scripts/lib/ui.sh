#!/usr/bin/env bash
# Shared terminal helpers for cfctl. Source it; do not run it.
# Colors only when stdout is a terminal and NO_COLOR is unset.
if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
  C_RED=$'\e[31m'; C_GREEN=$'\e[32m'; C_YELLOW=$'\e[33m'; C_BLUE=$'\e[34m'; C_CYAN=$'\e[36m'
  C_GREY=$'\e[90m'; C_BOLD=$'\e[1m'; C_RESET=$'\e[0m'
else
  C_RED=; C_GREEN=; C_YELLOW=; C_BLUE=; C_CYAN=; C_GREY=; C_BOLD=; C_RESET=
fi
ui_title() { printf '\n%s%s== %s ==%s\n' "$C_BOLD" "$C_CYAN" "$*" "$C_RESET"; }
ui_ok()    { printf '  %s✔%s %s\n' "$C_GREEN" "$C_RESET" "$*"; }
ui_warn()  { printf '  %s!%s %s\n' "$C_YELLOW" "$C_RESET" "$*"; }
ui_fail()  { printf '  %s✘%s %s\n' "$C_RED" "$C_RESET" "$*"; }
ui_info()  { printf '  %s•%s %s\n' "$C_BLUE" "$C_RESET" "$*"; }
ui_dim()   { printf '%s%s%s\n' "$C_GREY" "$*" "$C_RESET"; }
# ui_state <text>: colour a Kubernetes/CFK state word (RUNNING/Running/Ready/True green; Pending/Creating yellow; others red)
ui_state() {
  case "$1" in
    RUNNING|Running|Ready|True|Succeeded|Complete|HEALTHY|OK) printf '%s%s%s' "$C_GREEN" "$1" "$C_RESET";;
    Pending|PENDING|Creating|CREATING|ContainerCreating|Init:*|PodInitializing|UNASSIGNED|WARN) printf '%s%s%s' "$C_YELLOW" "$1" "$C_RESET";;
    *) printf '%s%s%s' "$C_RED" "$1" "$C_RESET";;
  esac
}
# ui_row <col1> <col2> ...: left-aligned columns, widths from UI_WIDTHS (space separated, default 28 14 ...)
ui_confirm() { [ "${ASSUME_YES:-}" = 1 ] && return 0; printf '%s%s [y/N] %s' "$C_BOLD" "$1" "$C_RESET"; read -r a; [ "$a" = y ] || [ "$a" = Y ]; }

# pod_get <ns> <pod> <container> <url> [seconds]: print the response body of an HTTP GET made INSIDE the pod.
# pod_code <ns> <pod> <container> <url> [seconds]: print only the HTTP status code (nothing if the pod cannot be reached).
# TLS is on inside the namespace: certificates are not checked here (localhost is not in the SANs). Uses curl when the image has it, otherwise python3 (cp-server-connect has no curl, only python3).
pod_get() {
  oc exec -n "$1" "$2" -c "$3" -- sh -c 'u=$1; t=${2:-10}
    if command -v curl >/dev/null 2>&1; then curl -sk -m "$t" "$u"
    else python3 -c "import sys,ssl,urllib.request,urllib.error
c=ssl._create_unverified_context()
try: sys.stdout.write(urllib.request.urlopen(sys.argv[1],timeout=int(sys.argv[2]),context=c).read().decode())
except urllib.error.HTTPError as e: sys.stdout.write(e.read().decode())
except Exception: pass" "$u" "$t"; fi' sh "$4" "${5:-10}" 2>/dev/null
}
pod_code() {
  oc exec -n "$1" "$2" -c "$3" -- sh -c 'u=$1; t=${2:-10}
    if command -v curl >/dev/null 2>&1; then curl -sk -m "$t" -o /dev/null -w "%{http_code}" "$u"
    else python3 -c "import sys,ssl,urllib.request,urllib.error
c=ssl._create_unverified_context()
try: print(urllib.request.urlopen(sys.argv[1],timeout=int(sys.argv[2]),context=c).getcode())
except urllib.error.HTTPError as e: print(e.code)
except Exception: pass" "$u" "$t"; fi' sh "$4" "${5:-10}" 2>/dev/null
}

wait_connector() {
  local ns=$1 name=$2 body result
  for _ in $(seq 1 30); do
    body=$(pod_get "$ns" connect-0 connect "https://connect-0.connect.$ns.svc.cluster.local:8083/connectors/$name/status" 8) || body=
    result=$(printf '%s' "$body" | python3 -c '
import json, sys
try:
    status = json.load(sys.stdin)
except ValueError:
    sys.exit(0)
worker = status.get("connector", {}).get("state")
tasks = [task.get("state") for task in status.get("tasks", [])]
if "FAILED" in [worker, *tasks]:
    print("FAILED")
elif worker == "RUNNING" and tasks and all(task == "RUNNING" for task in tasks):
    print("RUNNING")
')
    case "$result" in
      RUNNING) echo "$name and all tasks are RUNNING"; return 0;;
      FAILED) echo "STOP: $name or one of its tasks failed" >&2; return 1;;
    esac
    sleep 10
  done
  echo "STOP: $name did not reach RUNNING with all tasks" >&2
  return 1
}
