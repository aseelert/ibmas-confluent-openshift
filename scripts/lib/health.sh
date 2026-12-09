#!/usr/bin/env bash
# cfctl health: one PASS/WARN/FAIL line per check, a summary, exit code 1 if any FAIL (cron/CI friendly).
# Source it; it defines cmd_health. Needs oc (logged in; scripts/connect.sh). python3, curl are optional: a check that
# cannot run degrades to WARN, it never aborts the run.
#   cmd_health [--json] [--component name[,name...]] [--list]
# Env: NS (default confluent), HEALTH_RESTART_WARN (3), HEALTH_LAG_MB (100), HEALTH_FRESH_WAIT (60 s), HEALTH_CMF_ENVS (default: all)
# Add a check: write `chk_<name>() { ...; _h_rec PASS|WARN|FAIL <name> "text"; }` and append <name> to HEALTH_CHECKS.
# Bash 3.2 compatible (no associative arrays, no mapfile, no ${var,,}).

_HEALTH_LIB=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
type ui_ok >/dev/null 2>&1 || . "$_HEALTH_LIB/ui.sh"

HEALTH_CHECKS="operators crs pods pvcs kafka quorum topics schemaregistry connect debezium postgres controlcenter cmf flink freshness resources"

# ---------- recording and output ----------
_H_N=0; _H_PASS=0; _H_WARN=0; _H_FAIL=0; _H_JSON=0; _H_SEC=""; _H_TMP=""
_H_LVL=(); _H_CMP=(); _H_MSG=()

_h_sec() { _H_SEC=$1; [ "$_H_JSON" = 1 ] || ui_title "$1"; }
# _h_rec PASS|WARN|FAIL component message
_h_rec() {
  _H_LVL[$_H_N]=$1; _H_CMP[$_H_N]=$2; _H_MSG[$_H_N]=$3; _H_N=$((_H_N + 1))
  case "$1" in PASS) _H_PASS=$((_H_PASS + 1));; WARN) _H_WARN=$((_H_WARN + 1));; *) _H_FAIL=$((_H_FAIL + 1));; esac
  [ "$_H_JSON" = 1 ] && return 0
  case "$1" in PASS) ui_ok "$3";; WARN) ui_warn "$3";; *) ui_fail "$3";; esac
}
# _h_feed reads "LEVEL|component|message" lines from stdin (output of the python/awk helpers)
# (reads $_H_TMP, not a pipe: a pipeline subshell would lose the counters)
_h_feed() {
  local lv cp ms
  while IFS='|' read -r lv cp ms; do
    case "$lv" in PASS|WARN|FAIL) _h_rec "$lv" "$cp" "$ms";; esac
  done < "$_H_TMP"
}
_h_detail() { [ "$_H_JSON" = 1 ] || ui_dim "      $*"; }
_h_jesc() { printf '%s' "$1" | tr '\n\t' '  ' | tr -d '\000-\037' | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'; }

# ---------- tool wrappers ----------
_h_to() { local s=$1; shift
  if command -v timeout >/dev/null 2>&1; then timeout "$s" "$@"
  elif command -v gtimeout >/dev/null 2>&1; then gtimeout "$s" "$@"
  else "$@"; fi; }
_h_oc() { _h_to 60 oc "$@"; }
_h_ocok() { command -v oc >/dev/null 2>&1 && return 0; _h_rec WARN "${_H_SEC:-health}" "oc not found in PATH, check skipped"; return 1; }
_h_pyok() { command -v python3 >/dev/null 2>&1 && return 0; _h_rec WARN "$1" "python3 not found, check skipped"; return 1; }
# In-pod Kafka tools: port 9092 needs SASL/PLAIN + TLS now. scripts/kafka-admin.sh writes the admin client config to /tmp/admin.properties in kafka-0.
_h_kx() { _h_to 90 oc exec -n "$NS" kafka-0 -c kafka -- "$@" 2>/dev/null; }
_h_bs=kafka-0.kafka.${NS:-confluent}.svc.cluster.local:9092
_h_kcfg() { _h_to 60 bash "${CFCTL_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}/scripts/kafka-admin.sh" >/dev/null 2>&1 || true; }

# _h_route_get <route> <path> <outfile>: prints the HTTP code (000 when unreachable); pins the host to the router node if DNS fails
_h_route_get() {
  local host ra="" ip
  host=$(_h_oc get route "$1" -n "$NS" -o jsonpath='{.spec.host}' 2>/dev/null)
  [ -n "$host" ] || { echo NOROUTE; return 0; }
  if command -v python3 >/dev/null 2>&1 && ! python3 -c "import socket,sys; socket.gethostbyname(sys.argv[1])" "$host" 2>/dev/null; then
    ip=$(_h_oc get pods -n openshift-ingress -o jsonpath='{.items[0].status.hostIP}' 2>/dev/null)
    [ -n "$ip" ] && ra="--resolve $host:443:$ip"
  fi
  # shellcheck disable=SC2086
  curl -sk -m 15 -o "$3" -w '%{http_code}' $ra "https://$host$2" 2>/dev/null || true
}

# ---------- checks ----------
chk_operators() {
  _h_sec "Operators"; _h_ocok || return 0; _h_pyok operators || return 0
  local j; j=$(_h_oc get deploy -n "$NS" -o json 2>/dev/null)
  if [ -z "$j" ]; then _h_rec WARN operators "cannot list deployments in $NS"; else
    printf '%s' "$j" | python3 -c '
import sys,json,re
try: d=json.load(sys.stdin)["items"]
except Exception: print("WARN|operators|cannot parse deployments"); sys.exit()
want=[("CFK operator","confluent-operator|confluent-for-kubernetes"),("Flink operator","flink-kubernetes-operator"),("CMF","confluent-manager-for-apache-flink|^cmf")]
for label,rx in want:
  m=[x for x in d if re.search(rx,x["metadata"]["name"])]
  if not m: print("FAIL|operators|%s: no deployment found (pattern %s)"%(label,rx)); continue
  for x in m:
    r=x.get("spec",{}).get("replicas",1); a=x.get("status",{}).get("availableReplicas",0) or 0
    print("%s|operators|%s %s: %s/%s available"%("PASS" if a>=r and r>0 else "FAIL",label,x["metadata"]["name"],a,r))
' > "$_H_TMP"; _h_feed
  fi
  local out
  if out=$(_h_oc get crd certificates.cert-manager.io issuers.cert-manager.io 2>&1); then _h_rec PASS operators "cert-manager CRDs present"
  else case "$out" in *NotFound*|*"not found"*) _h_rec FAIL operators "cert-manager CRDs missing";; *) _h_rec WARN operators "cannot read cert-manager CRDs (no permission?)";; esac; fi
}

chk_crs() {
  _h_sec "Confluent for Kubernetes resources"; _h_ocok || return 0
  local k out nm ph column
  for k in kraftcontroller kafka schemaregistry controlcenter connect connectors.platform.confluent.io kafkatopics.platform.confluent.io; do
    column=.status.phase
    [ "$k" != connectors.platform.confluent.io ] || column=.status.state
    if ! out=$(_h_oc get "$k" -n "$NS" -o "custom-columns=N:.metadata.name,P:$column" --no-headers 2>&1); then
      _h_rec WARN crs "$k: cannot read (CRD missing or no permission)"; continue; fi
    out=$(printf '%s\n' "$out" | grep -v '^No resources')
    if [ -z "$out" ]; then
      case "$k" in connectors.*|kafkatopics.*) ;; *) _h_rec WARN crs "$k: none found";; esac; continue; fi
    while read -r nm ph; do
      [ -n "$nm" ] || continue
      case "$ph" in
        RUNNING) _h_rec PASS crs "$k/$nm phase RUNNING";;
        CREATED) case "$k" in connectors.*|kafkatopics.*) _h_rec PASS crs "$k/$nm phase CREATED";; *) _h_rec WARN crs "$k/$nm phase CREATED";; esac;;
        PROVISIONING|PENDING|CREATING|"<none>"|"") _h_rec WARN crs "$k/$nm phase ${ph:-unknown} (not RUNNING yet)";;
        *) _h_rec FAIL crs "$k/$nm phase $ph";;
      esac
    done <<EOF
$out
EOF
  done
}

chk_pods() {
  _h_sec "Pods"; _h_ocok || return 0; _h_pyok pods || return 0
  local j; j=$(_h_oc get pods -n "$NS" -o json 2>/dev/null)
  [ -n "$j" ] || { _h_rec WARN pods "cannot list pods in $NS"; return 0; }
  printf '%s' "$j" | python3 -c '
import sys,json
thr=int(sys.argv[1]); BAD=("CrashLoopBackOff","ImagePullBackOff","ErrImagePull","CreateContainerConfigError","OOMKilled")
try: items=json.load(sys.stdin)["items"]
except Exception: print("WARN|pods|cannot parse pods"); sys.exit()
n=0; maxr=0; bad=0
for p in items:
  nm=p["metadata"]["name"]; st=p.get("status",{}); ph=st.get("phase","")
  if ph=="Succeeded": continue
  n+=1
  cs=st.get("containerStatuses",[])+st.get("initContainerStatuses",[])
  ready=any(c.get("type")=="Ready" and c.get("status")=="True" for c in st.get("conditions",[]))
  rs=max([c.get("restartCount",0) for c in cs] or [0]); maxr=max(maxr,rs)
  why=[]
  for c in cs:
    w=(c.get("state",{}).get("waiting") or {}).get("reason","")
    if w in BAD: why.append("%s %s"%(c["name"],w))
    t=(c.get("lastState",{}).get("terminated") or {})
    if t.get("reason")=="OOMKilled": why.append("%s last exit OOMKilled"%c["name"])
  if why: bad+=1; print("FAIL|pods|%s: %s (restarts %d)"%(nm,"; ".join(why),rs))
  elif ph=="Pending": bad+=1; print("WARN|pods|%s: Pending"%nm)
  elif not ready: bad+=1; print("FAIL|pods|%s: not Ready (phase %s)"%(nm,ph))
  elif rs>thr: bad+=1; print("WARN|pods|%s: %d restarts (threshold %d)"%(nm,rs,thr))
if n==0: print("WARN|pods|no pods found in namespace")
elif bad==0: print("PASS|pods|%d pods Ready, max restarts %d"%(n,maxr))
' "${HEALTH_RESTART_WARN:-3}" > "$_H_TMP"; _h_feed
}

chk_pvcs() {
  _h_sec "Persistent volume claims"; _h_ocok || return 0
  local out nm ph bad=0 n=0
  out=$(_h_oc get pvc -n "$NS" -o custom-columns=N:.metadata.name,P:.status.phase --no-headers 2>/dev/null | grep -v '^No resources')
  [ -n "$out" ] || { _h_rec WARN pvcs "no PVCs found or cannot list"; return 0; }
  while read -r nm ph; do
    [ -n "$nm" ] || continue; n=$((n + 1))
    [ "$ph" = Bound ] || { bad=$((bad + 1)); _h_rec FAIL pvcs "pvc/$nm is $ph"; }
  done <<EOF
$out
EOF
  [ "$bad" = 0 ] && _h_rec PASS pvcs "$n PVCs Bound"
  return 0
}

# full topic description of kafka-0, cached per run
_H_DESC=""; _H_DESC_RC=""
_h_desc() {
  [ -n "$_H_DESC_RC" ] && return "$_H_DESC_RC"
  _H_DESC=$(_h_kx kafka-topics --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --describe); _H_DESC_RC=$?
  [ -n "$_H_DESC" ] || _H_DESC_RC=1
  return "$_H_DESC_RC"
}

chk_kafka() {
  _h_sec "Kafka partitions"; _h_ocok || return 0
  if ! _h_desc; then _h_rec WARN kafka "cannot run kafka-topics in kafka-0 (pod missing or not ready)"; return 0; fi
  local urp off n sample out
  if ! out=$(_h_kx kafka-topics --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --describe --under-replicated-partitions); then
    _h_rec FAIL kafka "cannot check under-replicated partitions"; return 0
  fi
  urp=$(printf '%s\n' "$out" | awk '/Partition:/ {n++} END {print n+0}')
  if ! out=$(_h_kx kafka-topics --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --describe --unavailable-partitions); then
    _h_rec FAIL kafka "cannot check unavailable partitions"; return 0
  fi
  off=$(printf '%s\n' "$out" | awk '/Partition:/ {n++} END {print n+0}')
  # ISR shrink: partitions whose ISR is smaller than the replica set (sample of the first five)
  sample=$(printf '%s\n' "$_H_DESC" | awk '/Replicas:/ && /Isr:/ {
      t="";p="";r="";i="";for(k=1;k<=NF;k++){if($k=="Topic:")t=$(k+1);if($k=="Partition:")p=$(k+1);if($k=="Replicas:")r=$(k+1);if($k=="Isr:")i=$(k+1)}
      if(split(i,a,",")<split(r,b,",")){c++; if(c<=5)s=s" "t"-"p} } END{print c+0 "|" s}')
  n=${sample%%|*}; sample=${sample#*|}
  if [ "${urp:-0}" -gt 0 ] || [ "$n" -gt 0 ]; then _h_rec FAIL kafka "under-replicated partitions: ${urp:-0}, ISR shrunk on $n partition(s):$sample"
  else _h_rec PASS kafka "under-replicated partitions 0, ISR complete"; fi
  if [ "${off:-0}" -gt 0 ]; then _h_rec FAIL kafka "offline/unavailable partitions: $off"; else _h_rec PASS kafka "offline partitions 0"; fi
}

chk_quorum() {
  _h_sec "KRaft controller quorum"; _h_ocok || return 0
  local q leader lag voters
  q=$(_h_kx kafka-metadata-quorum --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties describe --status)
  [ -n "$q" ] || { _h_rec WARN quorum "kafka-metadata-quorum failed or kafka-0 unavailable"; return 0; }
  leader=$(printf '%s\n' "$q" | sed -n 's/^LeaderId:[[:space:]]*//p' | head -1)
  lag=$(printf '%s\n' "$q" | sed -n 's/^MaxFollowerLag:[[:space:]]*//p' | head -1)
  voters=$(printf '%s\n' "$q" | grep '^CurrentVoters' | grep -o '"id"\|id=' | wc -l | tr -d ' ')
  case "$leader" in
    ''|-1) _h_rec FAIL quorum "no quorum leader (LeaderId=${leader:-unknown})"; return 0;;
  esac
  _h_rec PASS quorum "quorum leader $leader, ${voters:-?} voter(s)"
  case "$lag" in ''|*[!0-9]*) ;; *) [ "$lag" -gt 1000 ] && _h_rec WARN quorum "max follower lag $lag records" ;; esac
  [ "${voters:-0}" = 1 ] && _h_rec WARN quorum "single controller voter: no controller fault tolerance"
  return 0
}

chk_topics() {
  _h_sec "Topic replication"; _h_ocok || return 0
  if ! _h_desc; then _h_rec WARN topics "cannot describe topics (kafka-0 unavailable)"; return 0; fi
  local brokers dmin
  brokers=$(_h_oc get kafka kafka -n "$NS" -o jsonpath='{.spec.replicas}' 2>/dev/null)
  case "$brokers" in ''|*[!0-9]*) brokers=$(_h_oc get pods -n "$NS" --no-headers 2>/dev/null | grep -c '^kafka-[0-9]');; esac
  dmin=$(_h_kx kafka-configs --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --entity-type brokers --entity-name 0 --describe --all | grep -o 'min.insync.replicas=[0-9]*' | head -1 | cut -d= -f2)
  case "$dmin" in ''|*[!0-9]*) dmin=1;; esac
  if [ "${brokers:-0}" -lt 1 ]; then _h_rec WARN topics "broker count unknown, replication check skipped"; return 0; fi
  printf '%s\n' "$_H_DESC" | awk -v B="$brokers" -v D="$dmin" '
    /ReplicationFactor:/ { t=$2; rf=0; pc=0; cfg=""
      for(i=1;i<=NF;i++){ if($i=="ReplicationFactor:")rf=$(i+1); if($i=="PartitionCount:")pc=$(i+1); if($i=="Configs:")cfg=$(i+1) }
      m=D; if(match(cfg,/min\.insync\.replicas=[0-9]+/)) m=substr(cfg,RSTART+20,RLENGTH-20)
      n++
      if(m>rf)       {print "FAIL|topics|" t ": min.insync.replicas " m " > replication factor " rf " (producers with acks=all cannot write)"; bad++}
      else if(rf>B)  {print "WARN|topics|" t ": replication factor " rf " > brokers " B; bad++}
      else if(rf==1) {print "WARN|topics|" t ": replication factor 1 (no redundancy)"; bad++}
      else if(m>=rf) {print "WARN|topics|" t ": min.insync.replicas " m " = replication factor " rf " (no broker may fail)"; bad++}
    }
    END { if(n==0) print "WARN|topics|no topics found"; else if(!bad) print "PASS|topics|" n " topics: replication factor and min.insync.replicas fit " B " broker(s)" }' > "$_H_TMP"; _h_feed
}

chk_schemaregistry() {
  _h_sec "Schema Registry"; _h_ocok || return 0
  local code mode
  code=$(pod_code "$NS" schemaregistry-0 schemaregistry https://schemaregistry-0.schemaregistry.confluent.svc.cluster.local:8081/subjects 10)
  case "$code" in
    200) _h_rec PASS schemaregistry "/subjects answers 200";;
    '') _h_rec WARN schemaregistry "cannot exec into schemaregistry-0 (pod missing or curl absent)"; return 0;;
    *) _h_rec FAIL schemaregistry "/subjects answers $code"; return 0;;
  esac
  mode=$(pod_get "$NS" schemaregistry-0 schemaregistry https://schemaregistry-0.schemaregistry.confluent.svc.cluster.local:8081/mode 10 | sed -n 's/.*"mode"[[:space:]]*:[[:space:]]*"\([A-Z_]*\)".*/\1/p')
  case "$mode" in
    READWRITE) _h_rec PASS schemaregistry "mode READWRITE";;
    '') _h_rec WARN schemaregistry "mode not readable";;
    *) _h_rec WARN schemaregistry "mode $mode (not READWRITE)";;
  esac
}

chk_connect() {
  _h_sec "Kafka Connect"; _h_ocok || return 0; _h_pyok connect || return 0
  local code j
  code=$(pod_code "$NS" connect-0 connect https://connect-0.connect.confluent.svc.cluster.local:8083/ 10)
  case "$code" in
    200) _h_rec PASS connect "REST API answers 200";;
    '') _h_rec WARN connect "cannot exec into connect-0 (pod missing or curl absent)"; return 0;;
    *) _h_rec FAIL connect "REST API answers $code"; return 0;;
  esac
  j=$(pod_get "$NS" connect-0 connect 'https://connect-0.connect.confluent.svc.cluster.local:8083/connectors?expand=status' 20)
  printf '%s' "$j" | python3 -c '
import sys,json
try: d=json.load(sys.stdin)
except Exception: print("WARN|connect|cannot parse connector status"); sys.exit()
if not d: print("WARN|connect|no connectors registered"); sys.exit()
def tr(x): return (x.get("trace") or "").strip().splitlines()[:1]
for n,v in sorted(d.items()):
  s=v.get("status",{}); c=s.get("connector",{}); st=c.get("state","UNKNOWN")
  if st=="FAILED": print("FAIL|connect|connector %s FAILED: %s"%(n," ".join(tr(c)) or "no trace"))
  elif st!="RUNNING": print("WARN|connect|connector %s state %s"%(n,st))
  else: print("PASS|connect|connector %s RUNNING"%n)
  ts=s.get("tasks",[])
  if not ts: print("WARN|connect|connector %s has no tasks"%n)
  for t in ts:
    ts_=t.get("state","UNKNOWN")
    if ts_=="FAILED": print("FAIL|connect|%s task %s FAILED: %s"%(n,t.get("id"), " ".join(tr(t)) or "no trace"))
    elif ts_!="RUNNING": print("WARN|connect|%s task %s state %s"%(n,t.get("id"),ts_))
    else: print("PASS|connect|%s task %s RUNNING"%(n,t.get("id")))
' > "$_H_TMP"; _h_feed
}

# run SQL in the postgres pod as admin (password comes from the container environment); prints rows, returns non-zero on failure
_h_psql() {
  _h_to 60 oc exec -n "$NS" deploy/postgres -c postgres -- bash -c 'PGPASSWORD="$POSTGRESQL_ADMIN_PASSWORD" psql -h 127.0.0.1 -U postgres -d retail -Atq -c "$1"' _ "$1" 2>/dev/null
}

chk_debezium() {
  _h_sec "Debezium replication slot"; _h_ocok || return 0
  local rows lag mb slot act
  rows=$(_h_psql "select slot_name||'|'||active||'|'||coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn),0)::bigint from pg_replication_slots")
  [ $? = 0 ] || { _h_rec WARN debezium "cannot query pg_replication_slots (postgres pod or psql unavailable)"; return 0; }
  [ -n "$rows" ] || { _h_rec WARN debezium "no replication slots in PostgreSQL (connector not started or database recreated)"; return 0; }
  while IFS='|' read -r slot act lag; do
    [ -n "$slot" ] || continue
    case "$lag" in ''|*[!0-9]*) lag=0;; esac
    mb=$((lag / 1048576))
    if [ "$act" != t ] && [ "$act" != true ]; then _h_rec FAIL debezium "slot $slot is not active (lag ${mb} MB)"
    elif [ "$mb" -gt "${HEALTH_LAG_MB:-100}" ]; then _h_rec WARN debezium "slot $slot active, lag ${mb} MB (> ${HEALTH_LAG_MB:-100} MB)"
    else _h_rec PASS debezium "slot $slot active, lag ${mb} MB"; fi
  done <<EOF
$rows
EOF
}

chk_postgres() {
  _h_sec "PostgreSQL"; _h_ocok || return 0
  local out wl
  if out=$(_h_to 60 oc exec -n "$NS" deploy/postgres -c postgres -- pg_isready -h 127.0.0.1 2>&1); then _h_rec PASS postgres "pg_isready: accepting connections"
  else
    case "$out" in *"no response"*|*"rejecting"*) _h_rec FAIL postgres "pg_isready: $out"; return 0;;
      *) _h_rec WARN postgres "cannot run pg_isready in deploy/postgres: $(printf '%s' "$out" | head -1)"; return 0;; esac
  fi
  wl=$(_h_psql "show wal_level")
  case "$wl" in
    logical) _h_rec PASS postgres "wal_level=logical";;
    '') _h_rec WARN postgres "wal_level not readable";;
    *) _h_rec FAIL postgres "wal_level=$wl (Debezium needs logical)";;
  esac
}

_h_http_verdict() { # name code
  case "$2" in
    200) _h_rec PASS "$1" "$1 route answers 200";;
    301|302|303|307|308|401|403) _h_rec PASS "$1" "$1 route answers $2 (up, login or redirect)";;
    NOROUTE) _h_rec WARN "$1" "no route '$3' in $NS";;
    ''|000) _h_rec FAIL "$1" "$1 route unreachable (curl code 000)";;
    *) _h_rec FAIL "$1" "$1 route answers $2";;
  esac
}

chk_controlcenter() {
  _h_sec "Control Center"; _h_ocok || return 0
  command -v curl >/dev/null 2>&1 || { _h_rec WARN controlcenter "curl not found, check skipped"; return 0; }
  local tmp code; tmp=$(mktemp); code=$(_h_route_get controlcenter / "$tmp"); rm -f "$tmp"
  _h_http_verdict controlcenter "$code" controlcenter
}

chk_cmf() {
  _h_sec "Confluent Manager for Flink (CMF)"; _h_ocok || return 0; _h_pyok cmf || return 0
  command -v curl >/dev/null 2>&1 || { _h_rec WARN cmf "curl not found, check skipped"; return 0; }
  local tmp code envs e body
  tmp=$(mktemp); code=$(_h_route_get cmf /cmf/api/v1/environments "$tmp")
  case "$code" in
    200) _h_rec PASS cmf "REST /cmf/api/v1/environments answers 200";;
    NOROUTE) _h_rec WARN cmf "no route 'cmf' in $NS"; rm -f "$tmp"; return 0;;
    *) _h_rec FAIL cmf "REST /cmf/api/v1/environments answers ${code:-000}"; rm -f "$tmp"; return 0;;
  esac
  envs=${HEALTH_CMF_ENVS:-$(python3 -c 'import sys,json
d=json.load(open(sys.argv[1])); d=d.get("items",[]) if isinstance(d,dict) else d
print(" ".join(x["name"] if "name" in x else x["metadata"]["name"] for x in d))' "$tmp" 2>/dev/null)}
  if [ -z "$envs" ]; then _h_rec WARN cmf "no Flink environments defined"; rm -f "$tmp"; return 0; fi
  for e in $envs; do
    body=$(mktemp)
    code=$(_h_route_get cmf "/cmf/api/v1/environments/$e/compute-pools" "$body")
    if [ "$code" = 200 ]; then
      python3 -c 'import sys,json
d=json.load(open(sys.argv[1])); d=d.get("items",[]) if isinstance(d,dict) else d
e=sys.argv[2]
print("PASS|cmf|env %s: compute pool %s present"%(e,", ".join(x["metadata"]["name"] for x in d)) if d else "FAIL|cmf|env %s: no compute pool"%e)' "$body" "$e" 2>/dev/null > "$_H_TMP"; _h_feed
    else _h_rec WARN cmf "env $e: compute pools not readable (HTTP ${code:-000})"; fi
    code=$(_h_route_get cmf "/cmf/api/v1/environments/$e/statements" "$body")
    if [ "$code" = 200 ]; then
      python3 -c 'import sys,json
d=json.load(open(sys.argv[1])); d=d.get("items",[]) if isinstance(d,dict) else d
e=sys.argv[2]
if not d: print("WARN|cmf|env %s: no statements"%e)
for x in d:
  n=x["metadata"]["name"]; s=x.get("status",{}); p=s.get("phase","UNKNOWN"); det=(s.get("detail") or "")[:120]
  if p in ("RUNNING","COMPLETED"): print("PASS|cmf|statement %s/%s %s"%(e,n,p))
  elif p in ("FAILED","FAILING"): print("FAIL|cmf|statement %s/%s %s %s"%(e,n,p,det))
  else: print("WARN|cmf|statement %s/%s %s %s"%(e,n,p,det))' "$body" "$e" 2>/dev/null > "$_H_TMP"; _h_feed
    else _h_rec WARN cmf "env $e: statements not readable (HTTP ${code:-000})"; fi
    rm -f "$body"
  done
  rm -f "$tmp"
}

chk_flink() {
  _h_sec "Flink jobs and checkpoints (best effort)"; _h_ocok || return 0; _h_pyok flink || return 0
  local names fd jm out
  names=$(_h_oc get flinkdeployment -n "$NS" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null)
  [ -n "$names" ] || { _h_rec WARN flink "no FlinkDeployments found (statements not started or CRD missing)"; return 0; }
  for fd in $names; do
    out=$(_h_oc get flinkdeployment "$fd" -n "$NS" -o jsonpath='{.status.jobStatus.state}|{.status.jobManagerDeploymentStatus}' 2>/dev/null)
    case "$out" in
      RUNNING\|READY) _h_rec PASS flink "$fd job RUNNING, JobManager READY";;
      *) _h_rec FAIL flink "$fd job/JobManager state: ${out:-unknown}";;
    esac
    jm=$(_h_oc get pods -n "$NS" -l "app=$fd,component=jobmanager" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -z "$jm" ]; then _h_rec WARN flink "$fd: no JobManager pod, checkpoints not checked"; continue; fi
    out=$(_h_to 60 oc exec -n "$NS" "$jm" -- sh -c 'for j in $(curl -s -m 10 localhost:8081/jobs | grep -o "[0-9a-f]\{32\}"); do curl -s -m 10 localhost:8081/jobs/$j/checkpoints; echo; done' 2>/dev/null)
    if [ -z "$out" ]; then _h_rec WARN flink "$fd: JobManager REST not reachable, checkpoints not checked"; continue; fi
    printf '%s\n' "$out" | python3 -c '
import sys,json
fd=sys.argv[1]; seen=0
for ln in sys.stdin:
  ln=ln.strip()
  if not ln: continue
  try: c=json.loads(ln)
  except Exception: continue
  seen+=1; cn=c.get("counts",{}); f=cn.get("failed",0); comp=cn.get("completed",0)
  last=(c.get("latest",{}) or {}).get("failed")
  if last: print("FAIL|flink|%s: latest checkpoint failed (%s)"%(fd,(last.get("failure_message") or "")[:100]))
  elif f>0 and comp==0: print("FAIL|flink|%s: %d failed checkpoints, none completed"%(fd,f))
  elif f>0: print("WARN|flink|%s: %d failed, %d completed checkpoints"%(fd,f,comp))
  else: print("PASS|flink|%s: %d checkpoints completed, 0 failed"%(fd,comp))
if not seen: print("WARN|flink|%s: checkpoint data not parseable"%fd)
' "$fd" > "$_H_TMP"; _h_feed
  done
}

# sum of end offsets of a topic (empty on failure)
_h_endoff() {
  local o
  o=$(_h_kx kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --topic "$1" --time -1)
  [ -n "$o" ] || o=$(_h_kx kafka-run-class org.apache.kafka.tools.GetOffsetShell --bootstrap-server "$_h_bs" --command-config /tmp/admin.properties --topic "$1" --time -1)
  printf '%s\n' "$o" | awk -F: 'NF>=3 && $3 ~ /^[0-9]+$/ {s+=$3; n++} END{if(n) print s}'
}

chk_freshness() {
  _h_sec "End-to-end freshness"; _h_ocok || return 0
  local wait=${HEALTH_FRESH_WAIT:-60} topics=${HEALTH_FRESH_TOPICS:-"retail.bronze.orders retail.silver.orders_flat"} t a0 a1 start now el done_
  local names=() base=() i=0 st=()
  for t in $topics; do
    a0=$(_h_endoff "$t")
    if [ -z "$a0" ]; then _h_rec WARN freshness "$t: end offsets not readable (topic missing or kafka-0 unavailable)"; continue; fi
    names[$i]=$t; base[$i]=$a0; st[$i]=0; i=$((i + 1))
  done
  [ "$i" -gt 0 ] || return 0
  start=$(date +%s)
  while :; do
    done_=1; now=$(date +%s); el=$((now - start))
    for ((t = 0; t < i; t++)); do
      [ "${st[$t]}" = 0 ] || continue
      a1=$(_h_endoff "${names[$t]}")
      if [ -n "$a1" ] && [ "$a1" -gt "${base[$t]}" ]; then st[$t]=1; _h_rec PASS freshness "${names[$t]}: +$((a1 - base[t])) records in ${el}s"
      else done_=0; fi
    done
    [ "$done_" = 1 ] && break
    [ "$el" -ge "$wait" ] && break
    sleep 5
  done
  for ((t = 0; t < i; t++)); do
    [ "${st[$t]}" = 0 ] && _h_rec FAIL freshness "${names[$t]}: end offset ${base[$t]} did not advance in ${wait}s"
  done
  return 0
}

chk_resources() {
  _h_sec "Resource pressure"; _h_ocok || return 0
  if _h_pyok resources; then
    local pj nj
    pj=$(_h_oc get pods -n "$NS" -o json 2>/dev/null); nj=$(_h_oc get nodes -o json 2>/dev/null)
    if [ -z "$pj" ] || [ -z "$nj" ]; then _h_rec WARN resources "cannot read pods or nodes (node access needs cluster-admin)"
    else
      printf '%s' "$pj" > "${TMPDIR:-/tmp}/.health-pods.$$"
      printf '%s' "$nj" | python3 -c '
import sys,json
def q(s):
  s=str(s)
  for k,m in (("Ki",2**10),("Mi",2**20),("Gi",2**30),("Ti",2**40),("k",1e3),("M",1e6),("G",1e9),("T",1e12),("m",1e-3)):
    if s.endswith(k): return float(s[:-len(k)])*m
  return float(s)
try:
  nodes=json.load(sys.stdin)["items"]; pods=json.load(open(sys.argv[1]))["items"]
except Exception: print("WARN|resources|cannot parse pods/nodes"); sys.exit()
w=[n for n in nodes if not any(k in n["metadata"].get("labels",{}) for k in ("node-role.kubernetes.io/master","node-role.kubernetes.io/control-plane"))] or nodes
ac=sum(q(n["status"]["allocatable"]["cpu"]) for n in w); am=sum(q(n["status"]["allocatable"]["memory"]) for n in w)
rc=rm=0.0
for p in pods:
  if p.get("status",{}).get("phase") in ("Succeeded","Failed"): continue
  for c in p["spec"].get("containers",[]):
    r=c.get("resources",{}).get("requests",{})
    rc+=q(r.get("cpu",0)); rm+=q(r.get("memory",0))
for lab,u,a,fmt in (("CPU",rc,ac,"%.1f cores"),("memory",rm,am,"%.1f GiB")):
  pc=100.0*u/a if a else 0
  s=(fmt%(u if lab=="CPU" else u/2**30))+" of "+(fmt%(a if lab=="CPU" else a/2**30))+" allocatable on %d node(s), %.0f%%"%(len(w),pc)
  print("%s|resources|namespace requests %s: %s"%("FAIL" if pc>=95 else "WARN" if pc>=80 else "PASS",lab,s))
' "${TMPDIR:-/tmp}/.health-pods.$$" > "$_H_TMP"; _h_feed
      rm -f "${TMPDIR:-/tmp}/.health-pods.$$"
    fi
  fi
  local pend ev nev
  pend=$(_h_oc get pods -n "$NS" --field-selector status.phase=Pending --no-headers 2>/dev/null | grep -v '^No resources' | awk '{print $1}' | tr '\n' ' ')
  if [ -n "$pend" ]; then _h_rec WARN resources "pending pods: $pend"; else _h_rec PASS resources "no pending pods"; fi
  ev=$(_h_oc get events -n "$NS" --field-selector type=Warning --sort-by=.lastTimestamp --no-headers 2>/dev/null | grep -v '^No resources' | tail -10)
  if [ -n "$ev" ]; then
    nev=$(printf '%s\n' "$ev" | wc -l | tr -d ' ')
    _h_rec WARN resources "$nev recent Warning event(s); newest: $(printf '%s\n' "$ev" | tail -1 | tr -s ' ' | cut -c1-160)"
    printf '%s\n' "$ev" | while IFS= read -r l; do _h_detail "$(printf '%s' "$l" | tr -s ' ' | cut -c1-200)"; done
  else _h_rec PASS resources "no Warning events"; fi
}

# ---------- entry point ----------
cmd_health() {
  NS=${NS:-confluent}
  _h_bs=kafka-0.kafka.$NS.svc.cluster.local:9092
  NS=$NS _h_kcfg
  local sel="" c bad="" ok
  _H_N=0; _H_PASS=0; _H_WARN=0; _H_FAIL=0; _H_JSON=0; _H_DESC=""; _H_DESC_RC=""; _H_LVL=(); _H_CMP=(); _H_MSG=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --json) _H_JSON=1;;
      --component) shift; sel="$sel ${1:-}";;
      --component=*) sel="$sel ${1#--component=}";;
      --list) echo "$HEALTH_CHECKS" | tr ' ' '\n'; return 0;;
      -h|--help) echo "usage: cfctl health [--json] [--component name[,name...]] [--list]"; echo "checks: $HEALTH_CHECKS"; return 0;;
      *) echo "health: unknown option $1" >&2; return 2;;
    esac
    shift
  done
  _H_TMP=$(mktemp "${TMPDIR:-/tmp}/cfctl-health.XXXXXX")
  trap 'rm -f "$_H_TMP"' RETURN
  sel=$(printf '%s' "$sel" | tr ',' ' ')
  for c in $sel; do
    case " $HEALTH_CHECKS " in *" $c "*) ;; *) bad="$bad $c";; esac
  done
  if [ -n "$bad" ]; then echo "health: unknown component(s):$bad (available: $HEALTH_CHECKS)" >&2; return 2; fi
  for c in $HEALTH_CHECKS; do
    ok=1
    if [ -n "$sel" ]; then case " $sel " in *" $c "*) ;; *) ok=0;; esac; fi
    [ "$ok" = 1 ] || continue
    type "chk_$c" >/dev/null 2>&1 || { _h_rec WARN "$c" "check function chk_$c not defined"; continue; }
    "chk_$c" || true
  done
  local status=PASS i
  [ "$_H_WARN" -gt 0 ] && status=WARN
  [ "$_H_FAIL" -gt 0 ] && status=FAIL
  if [ "$_H_JSON" = 1 ]; then
    printf '{"namespace":"%s","time":"%s","status":"%s","summary":{"pass":%d,"warn":%d,"fail":%d},"checks":[' \
      "$(_h_jesc "$NS")" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$status" "$_H_PASS" "$_H_WARN" "$_H_FAIL"
    for ((i = 0; i < _H_N; i++)); do
      [ "$i" -gt 0 ] && printf ','
      printf '{"component":"%s","level":"%s","message":"%s"}' "$(_h_jesc "${_H_CMP[$i]}")" "${_H_LVL[$i]}" "$(_h_jesc "${_H_MSG[$i]}")"
    done
    printf ']}\n'
  else
    ui_title "Summary"
    printf '  %s%d PASS%s   %s%d WARN%s   %s%d FAIL%s   => %s\n' "$C_GREEN" "$_H_PASS" "$C_RESET" "$C_YELLOW" "$_H_WARN" "$C_RESET" \
      "$C_RED" "$_H_FAIL" "$C_RESET" "$(ui_state "$status")"
  fi
  [ "$_H_FAIL" -eq 0 ]
}
