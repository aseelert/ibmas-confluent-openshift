#!/usr/bin/env bash
# create / delete / recreate / scale for cfctl. Source it after ui.sh; uses DRY_RUN, ASSUME_YES, NS, CRDS, ROOT set by cfctl.
COMPONENTS="operator platform postgres connect cdc flink monitoring routes flinksql"   # create order; delete runs it reversed

# run <cmd...>: execute, or print when --dry-run
run() {
  if [ "${DRY_RUN:-0}" = 1 ]; then printf '%s+ %s%s\n' "$C_GREY" "$*" "$C_RESET"; return 0; fi
  "$@"
}
# soft <cmd...>: like run, but a failure is only a warning
soft() { run "$@" || ui_warn "failed (ignored): $*"; }

norm_component() {
  case "$1" in
    all|"") echo all;;
    operator|platform|postgres|connect|cdc|flink|monitoring|routes|flinksql) echo "$1";;
    kraft|kafka|sr|schemaregistry|c3|controlcenter) echo platform;;
    cmf) echo flink;;
    *) return 1;;
  esac
}

# purge <kind> [timeout]: delete all of a kind in NS, wait; if that times out remove finalizers
purge() {
  local kind=$1 t=${2:-300} n
  run oc delete "$kind" --all -n "$NS" --ignore-not-found --wait=true --timeout="${t}s" && return 0
  ui_warn "$kind did not vanish in ${t}s, removing finalizers"
  for n in $(oc get "$kind" -n "$NS" -o name 2>/dev/null); do
    soft oc patch "$n" -n "$NS" --type merge -p '{"metadata":{"finalizers":null}}'
  done
}
helm_rm() {
  if [ "${DRY_RUN:-0}" = 1 ] || helm status "$1" -n "$NS" >/dev/null 2>&1; then soft helm uninstall "$1" -n "$NS" --wait --timeout 5m
  else ui_info "helm release $1 not installed"; fi
}
cmf() { run bash "$ROOT/scripts/cmf-api.sh" "$@"; }

# ---------------------------------------------------------------- create
create_component() {
  local c; c=$(norm_component "${1:-all}") || { ui_fail "unknown component: $1 (${COMPONENTS// /|}|all)"; return 2; }
  [ "$NS" = confluent ] || { ui_fail "install.sh is fixed to namespace confluent"; return 2; }
  ui_title "create $c"
  if [ "$c" = all ] && [ ! -s "${TRIAL_FILE:-/nonexistent}" ] && type trial_start >/dev/null 2>&1; then trial_start; fi
  if [ "${DRY_RUN:-0}" = 1 ]; then ui_dim "+ STEP=$c bash $ROOT/scripts/install.sh"; return 0; fi
  STEP=$c bash "$ROOT/scripts/install.sh"
}

# ---------------------------------------------------------------- delete, one component each
del_flinksql() {
  ui_info "Flink SQL: statements, compute pool, database, catalog, environment, topics"
  if [ "${DRY_RUN:-0}" != 1 ] && ! oc get route cmf -n "$NS" >/dev/null 2>&1; then ui_warn "CMF route not found, skipping the CMF API part"; else
    local s
    for s in retail-sales-by-country retail-orders-flat retail-create-sales-by-country retail-create-orders-flat; do soft bash "$ROOT/scripts/cmf-api.sh" DELETE "/environments/retail-demo/statements/$s"; done
    soft bash "$ROOT/scripts/cmf-api.sh" DELETE /environments/retail-demo/compute-pools/retail-sql-pool
    soft bash "$ROOT/scripts/cmf-api.sh" DELETE /catalogs/kafka/retail-catalog/databases/retail
    soft bash "$ROOT/scripts/cmf-api.sh" DELETE /catalogs/kafka/retail-catalog
    soft bash "$ROOT/scripts/cmf-api.sh" DELETE /environments/retail-demo
  fi
  purge flinkdeployments.flink.apache.org 300
  if [ "${DRY_RUN:-0}" = 1 ] || oc get pod kafka-0 -n "$NS" >/dev/null 2>&1; then
    local t
    for t in retail.curated.orders-flat retail.agg.sales-by-country; do
      soft oc exec -n "$NS" kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --command-config /tmp/admin.properties --delete --if-exists --topic "$t"
    done
    sr_subjects retail.curated.orders-flat-value retail.agg.sales-by-country-value
  fi
}
sr_subjects() { # soft then hard delete of Schema Registry subjects
  local sub perm
  if [ "${DRY_RUN:-0}" != 1 ] && ! oc get pod schemaregistry-0 -n "$NS" >/dev/null 2>&1; then return 0; fi
  for sub in "$@"; do for perm in "" "?permanent=true"; do
    soft oc exec -n "$NS" schemaregistry-0 -c schemaregistry -- curl -sk -o /dev/null -X DELETE "https://schemaregistry-0.schemaregistry.confluent.svc.cluster.local:8081/subjects/$sub$perm"
  done; done
}
del_routes() { soft oc delete route controlcenter cmf -n "$NS" --ignore-not-found; }
del_flink() {
  helm_rm cmf
  purge flinkapplications.cmf.confluent.io 120 2>/dev/null || true
  purge flinkdeployments.flink.apache.org 300
  helm_rm cp-flink-kubernetes-operator
}
del_cdc() {
  soft oc delete -f "$ROOT/manifests/postgres-cdc.yaml" --ignore-not-found --wait=true --timeout=120s
  sr_subjects retail.cdc.customers-key retail.cdc.customers-value retail.cdc.orders-key retail.cdc.orders-value
}
del_connect() { soft oc delete -f "$ROOT/manifests/connect.yaml" --ignore-not-found --wait=true --timeout=300s; }
del_postgres() {
  soft oc delete -f "$ROOT/manifests/postgres.yaml" --ignore-not-found --wait=true --timeout=180s
  soft oc delete pvc postgres-data -n "$NS" --ignore-not-found --wait=true --timeout=180s
  ui_info "Secret pg-credentials is kept (removed with the namespace by 'delete all')"
}
del_platform() {
  local k
  for k in controlcenter schemaregistry kafka kraftcontroller; do purge "$k" 600; done
  soft oc delete pvc -n "$NS" -l 'platform.confluent.io/type in (kafka,kraft,controlcenter,schemaregistry)' --ignore-not-found --wait=true --timeout=300s
  soft oc delete pvc data0-kafka-0 data0-kafka-1 data0-kafka-2 data0-kraftcontroller-0 data0-kraftcontroller-1 data0-kraftcontroller-2 data0-controlcenter-0 prometheus-data-controlcenter-0 -n "$NS" --ignore-not-found --wait=true --timeout=300s
  # a rebuild gets a new CA: remove the old CA, truststore and generated certificate secrets, and the policies
  soft oc delete secret ca-pair-sslcerts retail-truststore -n "$NS" --ignore-not-found
  soft oc delete secret -n "$NS" -l 'platform.confluent.io/managed-by=confluent-operator' --ignore-not-found
  soft oc delete -f "$ROOT/manifests/networkpolicy.yaml" -f "$ROOT/manifests/rbac-kafka.yaml" --ignore-not-found
}
del_monitoring() { soft oc delete -f "$ROOT/manifests/monitoring.yaml" --ignore-not-found; }
del_operator() { helm_rm confluent-operator; }
del_namespace() {
  run oc delete project "$NS" --ignore-not-found --wait=true --timeout=600s || ui_warn "namespace $NS still terminating; check: oc get ns $NS -o yaml (spec.finalizers / status.conditions)"
}
del_crds() {
  ui_info "cluster-scoped CRDs of CFK, CMF and the Flink operator"
  if [ "${DRY_RUN:-0}" = 1 ]; then
    ui_dim "+ oc get crd -o name | grep -E '\\.confluent\\.io\$|\\.flink\\.apache\\.org\$' | xargs oc delete --wait=true --timeout=300s"; return 0
  fi
  local l; l=$(oc get crd -o name 2>/dev/null | grep -E '\.confluent\.io$|\.flink\.apache\.org$' || true)
  [ -n "$l" ] || { ui_info "no such CRDs"; return 0; }
  # shellcheck disable=SC2086
  soft oc delete $l --wait=true --timeout=300s
}

# delete_component <component|all>: reverse install order, waits for finalizers, removes PVCs
delete_component() {
  local c; c=$(norm_component "${1:-all}") || { ui_fail "unknown component: $1 (${COMPONENTS// /|}|all)"; return 2; }
  if [ "${NO_CONFIRM:-0}" != 1 ] && [ "${DRY_RUN:-0}" != 1 ]; then
    if [ "$c" = all ]; then
      ui_confirm "DELETE everything in namespace $NS (Helm releases, CFK resources, data, namespace$([ "${CRDS:-0}" = 1 ] && echo ', cluster CRDs'))?" || { ui_warn aborted; return 1; }
    else
      ui_confirm "Delete component $c (data volumes included)?" || { ui_warn aborted; return 1; }
    fi
  fi
  ui_title "delete $c"
  if [ "$c" = all ]; then
    local x
    for x in flinksql routes flink cdc connect postgres platform operator; do ui_title "delete $x"; "del_$x"; done
    del_namespace
    if [ "${CRDS:-0}" = 1 ]; then del_crds; else ui_info "CRDs kept (use --crds to remove them)"; fi
  else
    "del_$c"
  fi
  ui_ok "delete $c done"
}

recreate_component() {
  local c; c=$(norm_component "${1:-all}") || { ui_fail "unknown component: $1"; return 2; }
  [ "${DRY_RUN:-0}" = 1 ] || ui_confirm "RECREATE $c: delete it (data is lost) and install it again?" || { ui_warn aborted; return 1; }
  NO_CONFIRM=1 delete_component "$c" || return $?
  create_component "$c"
}

# scale <component> <n>
scale_component() {
  local c=${1:-} n=${2:-}
  case "$n" in ''|*[!0-9]*) ui_fail "usage: cfctl scale <kafka|kraftcontroller|schemaregistry|connect|postgres|generator|cmf> <n>"; return 2;; esac
  case "$c" in
    kafka|kraftcontroller|schemaregistry|connect)
      [ "$c" = kraftcontroller ] && [ $((n % 2)) = 0 ] && ui_warn "KRaft quorum needs an odd number of controllers"
      run oc patch "$c" "$c" -n "$NS" --type merge -p "{\"spec\":{\"replicas\":$n}}";;
    kraft) scale_component kraftcontroller "$n";;
    sr) scale_component schemaregistry "$n";;
    postgres) run oc scale deploy/postgres -n "$NS" --replicas="$n";;
    generator) run oc scale deploy/postgres-generator -n "$NS" --replicas="$n";;
    cmf) run oc scale deploy/cmf-deployment -n "$NS" --replicas="$n";;
    *) ui_fail "cannot scale '$c'"; return 2;;
  esac
}
