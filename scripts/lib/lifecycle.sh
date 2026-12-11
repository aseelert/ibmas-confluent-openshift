#!/usr/bin/env bash
# create / delete / recreate / scale for cfctl. Source it after ui.sh; uses DRY_RUN, ASSUME_YES, NS, CRDS, ROOT set by cfctl.
COMPONENTS="operator platform postgres connect cdc kafkaui flink monitoring routes flinksql insurance"   # create order; delete runs it reversed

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
    operator|platform|postgres|connect|cdc|kafkaui|flink|monitoring|routes|flinksql|insurance) echo "$1";;
    kraft|kafka|sr|schemaregistry|c3|controlcenter) echo platform;;
    cmf) echo flink;;
    *) return 1;;
  esac
}

# purge is for shared components and full teardown. Component-specific deletion uses names.
purge() {
  local kind=$1 t=${2:-300} n
  run oc delete "$kind" --all -n "$NS" --ignore-not-found --wait=true --timeout="${t}s" && return 0
  [ "${FORCE:-0}" = 1 ] || { ui_fail "$kind deletion failed; finalizers retained"; return 1; }
  local remaining
  remaining=$(oc get "$kind" -n "$NS" -o name) || return 1
  for n in $remaining; do
    run oc patch "$n" -n "$NS" --type merge -p '{"metadata":{"finalizers":null}}' || return 1
  done
  run oc delete "$kind" --all -n "$NS" --ignore-not-found --wait=true --timeout="${t}s"
}
# strip_finalizers: remove the finalizers of EVERY custom resource of the CFK, CMF and Flink operator API groups in NS.
# Their finalizers (for example connector.finalizers.platform.confluent.io, kafkatopic..., schema...) are executed by the operators. Once an operator
# or the Kafka/Connect/Schema Registry cluster it talks to is gone, nobody can run them and the namespace stays in Terminating for ever.
# Only use it after the operators are removed (or when they cannot finish): the external objects (topics, connectors, subjects) are not deleted by it.
operator_crds() {
  oc get crd --no-headers -o 'custom-columns=NAME:.metadata.name,SCOPE:.spec.scope' \
    | awk '$2 == "Namespaced" && $1 ~ /(\.confluent\.io|\.flink\.apache\.org)$/ {print $1}'
}

strip_finalizers() {
  local crd r n resources
  resources=$(operator_crds) || return 1
  for crd in $resources; do
    for r in $(oc get "$crd" -n "$NS" -o name 2>/dev/null); do
      n=$(oc get "$r" -n "$NS" -o jsonpath='{.metadata.finalizers}' 2>/dev/null)
      [ -n "$n" ] || continue
      ui_warn "stripping finalizer of $r: $n"
      soft oc patch "$r" -n "$NS" --type merge -p '{"metadata":{"finalizers":null}}'
    done
  done
  return 0
}
# Kinds with operator finalizers, in dependency order: things that live INSIDE a cluster first, the clusters last.
CFK_KINDS="flinkstatements flinkapplications flinkcomputepools flinkkafkadatabases flinkkafkacatalogs flinkenvironments \
  connectors.platform.confluent.io schemas kafkatopics.platform.confluent.io \
  controlcenter schemaregistry connect kafka kraftcontroller"
# with_finalizers: names of all operator-owned resources in NS that still have a finalizer (empty = nothing can block the namespace)
with_finalizers() {
  local crd r resources
  resources=$(operator_crds) || return 1
  for crd in $resources; do
    for r in $(oc get "$crd" -n "$NS" -o name 2>/dev/null); do
      [ -n "$(oc get "$r" -n "$NS" -o jsonpath='{.metadata.finalizers}' 2>/dev/null)" ] && echo "$r"
    done
  done
  return 0
}
# drain: delete every operator-owned resource WHILE the operators and clusters still run, so each finalizer finishes by itself.
# Strict by default: if something cannot finish it stops with the reason, and the operator is NOT uninstalled (that is what caused the hang).
drain() {
  local k left
  for k in $CFK_KINDS; do
    run oc delete "$k" --all -n "$NS" --ignore-not-found --wait=true --timeout=300s || ui_warn "$k: not gone after 300s"
  done
  [ "${DRY_RUN:-0}" = 1 ] && return 0
  left=$(with_finalizers) || return 1
  [ -z "$left" ] && { ui_ok "all operator resources are gone, the namespace cannot hang on finalizers"; return 0; }
  ui_fail "these resources still have finalizers and the operator must stay until they are gone:"; echo "$left" | sed 's/^/    /'
  if [ "${FORCE:-0}" = 1 ]; then ui_warn "FORCE=1: stripping their finalizers (external objects are NOT cleaned up)"; strip_finalizers; return 0; fi
  ui_info "look at why: oc describe <resource>, oc logs deploy/confluent-operator; to override: FORCE=1 scripts/cfctl delete all"
  return 1
}
helm_rm() {
  if [ "${DRY_RUN:-0}" = 1 ] || helm status "$1" -n "$NS" >/dev/null 2>&1; then run helm uninstall "$1" -n "$NS" --wait --timeout 5m
  else ui_info "helm release $1 not installed"; fi
}
cmf() { NS=$NS run bash "$ROOT/scripts/cmf-api.sh" "$@"; }


# ---------------------------------------------------------------- parallel create (cfctl create all)
# Every job starts at once and waits ONLY for what it really needs (marker files in $LD). A pod that starts before its neighbour is ready just
# retries, so Kafka, Connect (8 minutes of plugin download), Flink, PostgreSQL, Kafbat UI and the insurance app come up side by side.
#   operator -> prep -> { platform | connect | kafkaui | routes }      flink, monitoring, postgres start at once after the operator
#   postgres -> insurance secret, topics, app          connect + postgres -> cdc          connect + postgres + app + platform -> insurance connector
#   cdc + flink + routes + platform -> Flink SQL (retail)              insurance connector + flink + routes -> Flink SQL (insurance)
_stamp() { printf '[%02d:%02d] ' $(( ($(date +%s)-T0)/60 )) $(( ($(date +%s)-T0)%60 )); }
_job() { # _job <name> <cmd...>: run in the background, log to $LD/<name>.log, write the result to $LD/<name>.rc
  local n=$1; shift
  ( s=$(date +%s); "$@" >"$LD/$n.log" 2>&1; rc=$?; echo $rc >"$LD/$n.rc"
    printf '%s\t%s\t%s\t%s\n' "$n" $((s-T0)) $(( $(date +%s)-T0 )) $rc >>"$LD/times.tsv" ) &
  _stamp; ui_info "start  $n"
}
_after() { # _after <job...>: wait for the jobs; fail when one of them failed
  local n
  for n in "$@"; do
    until [ -f "$LD/$n.rc" ]; do sleep 3; done
    [ "$(cat "$LD/$n.rc")" = 0 ] || { echo "dependency $n failed"; return 1; }
  done
}
_gate() { # _gate <kind> <name>: wait until the custom resource exists (the operator creates the pods later)
  local i; for i in $(seq 1 60); do oc get "$1" "$2" -n "$NS" >/dev/null 2>&1 && return 0; sleep 3; done; echo "$1/$2 never appeared"; return 1
}
_inst() { STEP=$1 PAR=1 bash "$ROOT/scripts/install.sh"; }
_ins() { STEP=$1 bash "$ROOT/datagen/insurance/scripts/deploy.sh"; }
j_platform() { _after prep && _inst platform; }
j_flink() { _inst flink; }
j_monitoring() { _inst monitoring; }
j_routes() { _after prep && _inst routes; }
j_postgres() { _inst postgres; }
j_kafkaui() { _after prep && _inst kafkaui; }
j_connect() { _after prep && _gate kafka kafka && _inst connect; }
j_ins_app() { _after postgres prep && _ins secret && _ins topics && _ins app; }
j_cdc() { _after connect postgres && _inst cdc; }
j_ins_conn() { _after connect postgres ins_app platform && _ins connector; }
j_flinksql() { _after cdc flink routes platform && _inst flinksql; }
j_ins_flink() { _after ins_conn flink routes && _ins flink; }

create_all_parallel() {
  LD=$(mktemp -d -t cfctl-create.XXXXXX); T0=$(date +%s); export LD T0 PAR=1
  local n failed=
  helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
  helm repo update confluentinc >/dev/null
  _stamp; ui_info "operator"; STEP=operator bash "$ROOT/scripts/install.sh" >"$LD/operator.log" 2>&1 || { tail -20 "$LD/operator.log"; return 1; }
  printf 'operator\t0\t%s\t0\n' $(( $(date +%s)-T0 )) >>"$LD/times.tsv"
  _stamp; ui_info "prep"; STEP=prep bash "$ROOT/scripts/install.sh" >"$LD/prep.log" 2>&1 || { tail -20 "$LD/prep.log"; return 1; }
  echo 0 >"$LD/prep.rc"; printf 'prep\t0\t%s\t0\n' $(( $(date +%s)-T0 )) >>"$LD/times.tsv"
  for n in platform flink monitoring routes postgres kafkaui connect ins_app cdc ins_conn flinksql ins_flink; do _job "$n" "j_$n"; done
  for n in platform flink monitoring routes postgres kafkaui connect ins_app cdc ins_conn flinksql ins_flink; do
    until [ -f "$LD/$n.rc" ]; do sleep 5; done
    if [ "$(cat "$LD/$n.rc")" = 0 ]; then _stamp; ui_ok "done   $n"; else _stamp; ui_fail "FAILED $n (log $LD/$n.log)"; tail -15 "$LD/$n.log" | sed 's/^/      /'; failed="$failed $n"; fi
  done
  echo; ui_title "time per task (start, end, seconds)"
  sort -t$'\t' -k2,2n "$LD/times.tsv" | awk -F'\t' '{printf "  %-12s %5ds -> %5ds  = %4ds  %s\n",$1,$2,$3,$3-$2,($4==0?"ok":"FAILED")}'
  _stamp; ui_info "total $(( $(date +%s)-T0 )) s, logs in $LD"
  [ -z "$failed" ] || { ui_fail "failed:$failed"; return 1; }
  ui_ok "create all done"
}

# ---------------------------------------------------------------- create
create_component() {
  local c; c=$(norm_component "${1:-all}") || { ui_fail "unknown component: $1 (${COMPONENTS// /|}|all)"; return 2; }
  [ "$NS" = confluent ] || { ui_fail "install.sh is fixed to namespace confluent"; return 2; }
  ui_title "create $c"
  if [ "${DRY_RUN:-0}" = 1 ]; then
    if [ "$c" = insurance ]; then ui_dim "+ datagen/insurance/scripts/deploy.sh for STEP in secret topics app connector flink"; return 0; fi
    if [ "$c" = all ] && [ "${SERIAL:-0}" != 1 ]; then ui_dim "+ parallel: operator, prep, then platform flink monitoring routes postgres kafkaui connect insurance... each waits only for its dependencies"; return 0; fi
    ui_dim "+ STEP=$c bash $ROOT/scripts/install.sh"; return 0
  fi
  if [ "$c" = all ] && [ ! -s "${TRIAL_FILE:-/nonexistent}" ] && type trial_start >/dev/null 2>&1; then trial_start; fi
  if [ "$c" = insurance ]; then create_insurance; return $?; fi
  if [ "$c" = all ]; then
    if [ "${SERIAL:-0}" = 1 ]; then STEP=all bash "$ROOT/scripts/install.sh" || return $?; create_insurance; return $?; fi
    create_all_parallel; return $?
  fi
  STEP=$c bash "$ROOT/scripts/install.sh"
}
# insurance app (datagen/insurance): secret, topics, web app + route, Debezium connector, Flink SQL. The image is pulled from Docker Hub (no build here).
create_insurance() {
  local s
  ui_title "create insurance"
  for s in secret topics app connector flink; do
    STEP=$s bash "$ROOT/datagen/insurance/scripts/deploy.sh" || return $?
  done
}

# ---------------------------------------------------------------- delete, one component each
del_flinksql() {
  local route service statement path status
  ui_info "Flink SQL: retail statements, output topics and subjects"
  if [ "${DRY_RUN:-0}" != 1 ]; then
    route=$(oc get route cmf -n "$NS" --ignore-not-found -o name) || return 1
    service=$(oc get svc cmf-service -n "$NS" --ignore-not-found -o name) || return 1
    if [ -z "$route" ] && [ -n "$service" ]; then
      ui_fail "CMF is installed but its route is missing"
      return 1
    fi
  fi
  if [ "${DRY_RUN:-0}" = 1 ] || [ -n "${route:-}" ]; then
    for statement in retail-gold-sales-by-country retail-silver-orders-flat retail-create-gold-sales-by-country retail-create-silver-orders-flat; do
      path="/environments/retail-demo/statements/$statement"
      cmf DELETE "$path" || return 1
      if [ "${DRY_RUN:-0}" != 1 ]; then
        for _ in $(seq 1 30); do
          status=$(CMF_ALLOW_NOT_FOUND=1 cmf GET "$path" | tail -1) || return 1
          [ "$status" = "HTTP 404" ] && break
          sleep 5
        done
        [ "$status" = "HTTP 404" ] || { ui_fail "$statement is still present in CMF"; return 1; }
      fi
    done
  fi
  local kafka
  if [ "${DRY_RUN:-0}" != 1 ]; then
    kafka=$(oc get kafka kafka -n "$NS" --ignore-not-found -o name) || return 1
  fi
  if [ "${DRY_RUN:-0}" = 1 ] || [ -n "${kafka:-}" ]; then
    local t
    run bash "$ROOT/scripts/kafka-admin.sh" || return 1
    for t in retail.silver.orders_flat retail.gold.sales_by_country; do
      run oc exec -n "$NS" kafka-0 -c kafka -- kafka-topics --bootstrap-server "kafka-0.kafka.$NS.svc.cluster.local:9092" --command-config /tmp/admin.properties --delete --if-exists --topic "$t" || return 1
    done
    sr_subjects retail.silver.orders_flat-value retail.gold.sales_by_country-key retail.gold.sales_by_country-value || return 1
  fi
}
sr_subjects() { # soft then hard delete of Schema Registry subjects
  local registry
  if [ "${DRY_RUN:-0}" != 1 ]; then
    registry=$(oc get schemaregistry schemaregistry -n "$NS" --ignore-not-found -o name) || return 1
    [ -n "$registry" ] || return 0
  fi
  run oc exec -n "$NS" schemaregistry-0 -c schemaregistry -- python3 -c '
import json, ssl, sys, urllib.error, urllib.request
host = f"https://schemaregistry-0.schemaregistry.{sys.argv[1]}.svc.cluster.local:8081"
for subject in sys.argv[2:]:
    for query in ("", "?permanent=true"):
        request = urllib.request.Request(f"{host}/subjects/{subject}{query}", method="DELETE")
        try:
            with urllib.request.urlopen(request, context=ssl._create_unverified_context(), timeout=10):
                pass
        except urllib.error.HTTPError as error:
            code = json.load(error).get("error_code")
            if code not in (40401, 40404, 40406):
                raise
' "$NS" "$@"
}
# insurance app: Flink statements (CMF environment insurance-demo), connector, all insurance.* topics and subjects, web app, route, secret
del_insurance() {
  local n t path status route topics
  ui_info "insurance: statements, connector, topics, subjects, app"
  if [ "${DRY_RUN:-0}" != 1 ]; then route=$(oc get route cmf -n "$NS" --ignore-not-found -o name) || return 1; fi
  if [ "${DRY_RUN:-0}" = 1 ] || [ -n "${route:-}" ]; then
    for n in insurance-aggregate insurance-gold-kpis insurance-gold-segments insurance-gold-minute insurance-policies insurance-violations-postgres insurance-violations-kafka \
             insurance-customers-postgres insurance-customers-kafka insurance-create-silver-customers insurance-create-silver-policies insurance-create-silver-violations insurance-create-gold-kpis insurance-create-gold-segments insurance-create-gold-minute \
             insurance-create-curated-customers insurance-create-curated-policies insurance-create-violations insurance-create-aggregate; do
      path="/environments/insurance-demo/statements/$n"
      CMF_ALLOW_NOT_FOUND=1 cmf DELETE "$path" >/dev/null || true
      if [ "${DRY_RUN:-0}" != 1 ]; then
        for _ in $(seq 1 30); do
          status=$(CMF_ALLOW_NOT_FOUND=1 cmf GET "$path" | tail -1) || break
          [ "$status" = "HTTP 404" ] && break
          sleep 5
        done
      fi
    done
  fi
  run oc delete -f "$ROOT/datagen/insurance/openshift/datagen.yaml" --ignore-not-found --wait=true --timeout=180s || return 1
  run oc delete job insurance-datagen-init -n "$NS" --ignore-not-found
  run oc delete connectors.platform.confluent.io cfk-connect-insurance-postgres -n "$NS" --ignore-not-found --wait=true --timeout=120s || return 1
  run oc delete -f "$ROOT/datagen/insurance/openshift/flink-topics.yaml" --ignore-not-found --wait=true --timeout=180s || return 1
  if [ "${DRY_RUN:-0}" != 1 ] && [ -n "$(oc get kafka kafka -n "$NS" --ignore-not-found -o name)" ]; then
    run bash "$ROOT/scripts/kafka-admin.sh" || return 1
    topics=$(oc exec -n "$NS" kafka-0 -c kafka -- kafka-topics --bootstrap-server "kafka-0.kafka.$NS.svc.cluster.local:9092" --command-config /tmp/admin.properties --list | grep '^insurance\.' || true)
    for t in $topics; do
      run oc exec -n "$NS" kafka-0 -c kafka -- kafka-topics --bootstrap-server "kafka-0.kafka.$NS.svc.cluster.local:9092" --command-config /tmp/admin.properties --delete --if-exists --topic "$t" || return 1
    done
    for t in $topics; do set -- "$@" "$t-value" "$t-key"; done
    [ $# -gt 0 ] && sr_subjects "$@"
  fi
  soft oc delete secret datagen-credentials -n "$NS" --ignore-not-found
  soft oc delete pvc datagen-output -n "$NS" --ignore-not-found
}
del_routes() { soft oc delete route controlcenter kafka-ui cmf -n "$NS" --ignore-not-found; }
del_kafkaui() { soft oc delete -f "$ROOT/manifests/kafka-ui.yaml" --ignore-not-found --wait=true --timeout=120s; }
del_flink() {
  local resources=
  if [ "${DRY_RUN:-0}" != 1 ]; then
    resources=$(oc api-resources --api-group=flink.apache.org --namespaced -o name) || return 1
  fi
  if [ "${DRY_RUN:-0}" = 1 ] || [[ "$resources" = *flinkdeployments.flink.apache.org* ]]; then
    purge flinkdeployments.flink.apache.org 300 || return 1
  fi
  helm_rm cmf || return 1
  helm_rm cp-flink-kubernetes-operator
}
del_cdc() {
  run oc delete connectors.platform.confluent.io cfk-connect-retail-postgres -n "$NS" --ignore-not-found --wait=true --timeout=120s || return 1
  run oc delete kafkatopics.platform.confluent.io retail.bronze.customers retail.bronze.orders -n "$NS" --ignore-not-found --wait=true --timeout=180s || return 1
  sr_subjects retail.bronze.customers-key retail.bronze.customers-value retail.bronze.orders-key retail.bronze.orders-value
}
del_connect() { soft oc delete -f "$ROOT/manifests/connect.yaml" --ignore-not-found --wait=true --timeout=300s; }
del_postgres() {
  run oc delete -f "$ROOT/manifests/postgres.yaml" --ignore-not-found --wait=true --timeout=180s || return 1
  ui_info "Secret pg-credentials is kept (removed with the namespace by 'delete all')"
}
del_platform() {
  local k
  for k in controlcenter schemaregistry kafka kraftcontroller; do purge "$k" 600 || return 1; done
  soft oc delete pvc -n "$NS" -l 'platform.confluent.io/type in (kafka,kraft,controlcenter,schemaregistry)' --ignore-not-found --wait=true --timeout=300s
  soft oc delete pvc data0-kafka-0 data0-kafka-1 data0-kafka-2 data0-kraftcontroller-0 data0-kraftcontroller-1 data0-kraftcontroller-2 data0-controlcenter-0 prometheus-data-controlcenter-0 -n "$NS" --ignore-not-found --wait=true --timeout=300s
  # a rebuild gets a new CA: remove the old CA, truststore and generated certificate secrets, and the policies
  soft oc delete secret ca-pair-sslcerts retail-truststore -n "$NS" --ignore-not-found
  soft oc delete secret -n "$NS" -l 'platform.confluent.io/managed-by=confluent-operator' --ignore-not-found
  soft oc delete -f "$ROOT/manifests/networkpolicy.yaml" -f "$ROOT/manifests/rbac-kafka.yaml" --ignore-not-found
}
del_monitoring() { soft oc delete -f "$ROOT/manifests/monitoring.yaml" --ignore-not-found; }
del_operator() {
  # Never remove the operator while a resource still waits for its finalizer: nobody could finish it afterwards.
  local remaining
  if [ "${DRY_RUN:-0}" != 1 ] && [ "${FORCE:-0}" != 1 ]; then
    remaining=$(with_finalizers) || return 1
    if [ -n "$remaining" ]; then
      ui_fail "operator NOT removed: resources with finalizers remain (run: scripts/unstick-namespace.sh)"; return 1
    fi
  fi
  helm_rm confluent-operator
}
del_namespace() {
  local i
  [ "${DRY_RUN:-0}" = 1 ] && { ui_dim "+ oc delete project $NS"; return 0; }
  oc get ns "$NS" >/dev/null 2>&1 || return 0
  run oc delete project "$NS" --ignore-not-found --wait=false
  for i in $(seq 1 60); do
    oc get ns "$NS" >/dev/null 2>&1 && : || { ui_ok "namespace $NS deleted"; return 0; }
    [ "${FORCE:-0}" = 1 ] && [ "$i" -gt 1 ] && strip_finalizers
    sleep 10
  done
  ui_fail "namespace $NS still terminating: scripts/unstick-namespace.sh shows what holds it"; return 1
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
    for x in insurance flinksql flink routes kafkaui cdc; do ui_title "delete $x"; "del_$x" || return 1; done
    purge connectors.platform.confluent.io 120 || return 1
    purge kafkatopics.platform.confluent.io 180 || return 1
    for x in connect postgres platform; do ui_title "delete $x"; "del_$x" || return 1; done
    # Gate: the operator is removed only when no resource waits for a finalizer any more. Otherwise stop here (nothing is hung yet,
    # the operator is still running and can finish the work once the cause is fixed).
    ui_title "drain operator resources"; drain || { ui_fail "stopped before removing the operator; fix the cause above and run the delete again"; return 1; }
    ui_title "delete operator"; del_operator || return 1
    del_namespace || return 1
    if [ "${CRDS:-0}" = 1 ]; then del_crds; else ui_info "CRDs kept (use --crds to remove them)"; fi
  else
    "del_$c" || return 1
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
