#!/usr/bin/env bash
# cmd_status and cmd_versions for cfctl. Source it (after ui.sh, table.sh and connect.sh); do not run it.
# bash 3.2 compatible. Uses oc/helm; jq or python3 only for the Connect/CMF JSON replies (both optional, graceful when missing).
_ST_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
[ -n "$(type -t ui_title)" ] || . "$_ST_ROOT/scripts/lib/ui.sh"
[ -n "$(type -t tbl_row)" ] || . "$_ST_ROOT/scripts/lib/table.sh"
_TAB=$(printf '\t')

# ---- small helpers ---------------------------------------------------------------------------------------------
_epoch() { date -u -d "$1" +%s 2>/dev/null || date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$1" +%s 2>/dev/null; }
_age() {  # RFC3339 timestamp -> 3d4h / 5h12m / 7m / 30s
  local e now d
  case "$1" in ''|-|'<none>') echo -; return;; esac
  e=$(_epoch "$1") || { echo -; return; }
  [ -n "$e" ] || { echo -; return; }
  now=$(date -u +%s); d=$((now - e)); [ "$d" -lt 0 ] && d=0
  if [ "$d" -ge 86400 ]; then echo "$((d/86400))d$(( (d%86400)/3600 ))h"
  elif [ "$d" -ge 3600 ]; then echo "$((d/3600))h$(( (d%3600)/60 ))m"
  elif [ "$d" -ge 60 ]; then echo "$((d/60))m"
  else echo "${d}s"; fi
}
_fmt_cpu() { awk -v m="${1:-0}" 'BEGIN{ if (m>=1000) printf "%.1f", m/1000; else printf "%dm", m }'; }
_fmt_mem() { awk -v m="${1:-0}" 'BEGIN{ if (m>=1024) printf "%.1fGi", m/1024; else printf "%dMi", m }'; }
# quantity -> millicores / MiB (awk source shared by several pipes)
_QTY_AWK='
function cpu_m(q){ if (q=="" || q=="-" ) return 0; if (q ~ /m$/) { sub(/m$/,"",q); return q+0 } return q*1000 }
function mem_mi(q,  n){ if (q=="" || q=="-") return 0; n=q+0
  if (q ~ /Ki$/) return n/1024; if (q ~ /Mi$/) return n; if (q ~ /Gi$/) return n*1024; if (q ~ /Ti$/) return n*1048576
  if (q ~ /k$/) return n*1000/1048576; if (q ~ /M$/) return n*1000000/1048576; if (q ~ /G$/) return n*1000000000/1048576
  return n/1048576 }'
_json_ok() { command -v jq >/dev/null 2>&1 || command -v python3 >/dev/null 2>&1; }
# _json_conn: Connect "connectors?expand=status" JSON on stdin -> name<TAB>connector state<TAB>task states
_json_conn() {
  if command -v jq >/dev/null 2>&1; then
    jq -r 'to_entries[]|[.key,(.value.status.connector.state//"-"),(([.value.status.tasks[]?.state]|join(","))|if .=="" then "-" else . end)]|@tsv' 2>/dev/null
  elif command -v python3 >/dev/null 2>&1; then
    python3 -I -c 'import sys,json
d=json.load(sys.stdin)
for k,v in d.items():
    s=v.get("status",{}); print("\t".join([k,s.get("connector",{}).get("state","-"),",".join(t.get("state","?") for t in s.get("tasks",[])) or "-"]))' 2>/dev/null
  fi
}
# _json_stmt: CMF statements list JSON -> name<TAB>phase<TAB>detail
_json_stmt() {
  if command -v jq >/dev/null 2>&1; then
    jq -r '(.items // .)[]|[.metadata.name,(.status.phase//"-"),((.status.detail//"-")|gsub("[\t\n]";" ")|.[0:60])]|@tsv' 2>/dev/null
  elif command -v python3 >/dev/null 2>&1; then
    python3 -I -c 'import sys,json
d=json.load(sys.stdin); d=d.get("items",d) if isinstance(d,dict) else d
for s in d:
    st=s.get("status",{}); print("\t".join([s["metadata"]["name"],st.get("phase","-"),(st.get("detail") or "-").replace("\n"," ")[:60]]))' 2>/dev/null
  fi
}
# _json_plugins: Connect "connector-plugins" JSON -> class<TAB>version
_json_plugins() {
  if command -v jq >/dev/null 2>&1; then
    jq -r '.[]|[.class,(.version//"-")]|@tsv' 2>/dev/null
  elif command -v python3 >/dev/null 2>&1; then
    python3 -I -c 'import sys,json
for p in json.load(sys.stdin): print(p["class"]+"\t"+p.get("version","-"))' 2>/dev/null
  fi
}
_connect_get() { pod_get "$_NS" connect-0 connect "https://connect-0.connect.confluent.svc.cluster.local:8083$1" 8; }

# ---- cmd_status ------------------------------------------------------------------------------------------------
_status_once() {
  local T line n i k
  _NS=${NS:-confluent}
  T=$(mktemp -d "${TMPDIR:-/tmp}/cfstatus.XXXXXX") || return 1

  ui_title "Cluster"
  printf '  %-11s %s\n  %-11s %s\n  %-11s %s\n  %-11s %s\n' \
    "cluster" "$(oc whoami --show-server 2>/dev/null || echo unreachable)" \
    "user" "$(oc whoami 2>/dev/null || echo unknown)" "namespace" "$_NS" "time" "$(date '+%F %T')"

  # (2) CFK custom resources
  ui_title "Confluent for Kubernetes resources"
  local W="16 24 9 10 7"
  tbl_head "$W" KIND NAME READY STATE AGE
  for k in kraftcontroller kafka schemaregistry controlcenter connect connector; do
    local phcol='.status.phase'; [ "$k" = connector ] && phcol='.status.state'
    oc get "$k" -n "$_NS" --no-headers \
      -o "custom-columns=N:.metadata.name,D:.spec.replicas,R:.status.readyReplicas,P:$phcol,T:.metadata.creationTimestamp" \
      2>/dev/null > "$T/cr.$k" || true
    if [ ! -s "$T/cr.$k" ]; then tbl_row "$W" "$k" "@d:none" - - -; continue; fi
    while read -r nm des rdy ph ts; do
      [ "$des" = '<none>' ] && des=-; [ "$rdy" = '<none>' ] && rdy=0; [ "$ph" = '<none>' ] && ph=-
      if [ "$des" = - ]; then rdy=-; else rdy="$rdy/$des"; fi
      tbl_row "$W" "$k" "$nm" "$rdy" "@s:$ph" "$(_age "$ts")"
    done < "$T/cr.$k"
  done
  oc get kafkatopic -n "$_NS" --no-headers -o 'custom-columns=P:.status.phase' 2>/dev/null > "$T/topics" || true
  n=$(grep -c . "$T/topics" 2>/dev/null || true); i=$(grep -c '^RUNNING$\|^CREATED$' "$T/topics" 2>/dev/null || true)
  if [ "${n:-0}" -gt 0 ]; then
    if [ "$i" = "$n" ]; then tbl_row "$W" kafkatopic "$n topics" "$i/$n" "@s:RUNNING" -; else tbl_row "$W" kafkatopic "$n topics" "$i/$n" "@s:NOT-ALL" -; fi
  else tbl_row "$W" kafkatopic "@d:none" - - -; fi

  # (3) pods: one jsonpath read, usage from "oc adm top" when metrics work
  ui_title "Pods by component"
  oc get pods -n "$_NS" -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.labels.app}{"\t"}{.metadata.labels.platform\.confluent\.io/type}{"\t"}{.status.phase}{"\t"}{.spec.nodeName}{"\t"}{.metadata.creationTimestamp}{"\t"}{range .status.containerStatuses[*]}{.ready},{.restartCount};{end}{"\t"}{.status.containerStatuses[*].state.waiting.reason}{"\t"}{range .spec.containers[*]}{.resources.requests.cpu},{.resources.requests.memory};{end}{"\t"}{.spec.containers[*].image} {.spec.initContainers[*].image}{"\n"}{end}' \
    2>/dev/null > "$T/pods.raw" || true
  oc adm top pods -n "$_NS" --no-headers 2>/dev/null > "$T/top.txt" || : > "$T/top.txt"
  local have_top=0; [ -s "$T/top.txt" ] && have_top=1
  awk -F'\t' -v OFS='\t' -v top="$T/top.txt" "$_QTY_AWK"'
    FILENAME==top { split($0, f, " "); t_cpu[f[1]]=cpu_m(f[2]); t_mem[f[1]]=mem_mi(f[3]); seen[f[1]]=1; next }
    function dash(s){ return (s==""?"-":s) }
    {
      name=$1; comp=$3; if (comp=="") comp=$2
      if (comp=="") { comp=name; sub(/(-[a-z0-9]+-[a-z0-9]{5})$/,"",comp); sub(/-[0-9]+$/,"",comp) }
      n=split($7, cs, ";"); tot=0; rdy=0; rst=0
      for (i=1;i<=n;i++) if (cs[i]!="") { split(cs[i], p, ","); tot++; if (p[1]=="true") rdy++; rst+=p[2] }
      st=$4; if ($8!="") { split($8, w, " "); st=w[1] }
      rc=0; rm=0; m=split($9, rs, ";")
      for (i=1;i<=m;i++) if (rs[i]!="") { split(rs[i], q, ","); rc+=cpu_m(q[1]); rm+=mem_mi(q[2]) }
      uc="-"; um="-"; if (name in seen) { uc=int(t_cpu[name]); um=int(t_mem[name]) }
      print comp, name, rdy "/" tot, st, rst, dash($5), int(rc), int(rm), uc, um, dash($6)
    }' "$T/top.txt" "$T/pods.raw" 2>/dev/null | sort -t "$_TAB" -k1,1 -k2,2 > "$T/pods.tsv"

  local PW="34 6 18 4 22 15 15 7"
  local cur='' sp=0 sc=0 sm=0 suc=0 sum=0 tp=0 trun=0 trc=0 trm=0 tuc=0 tum=0 comp name rd st rs node rc rm uc um ts
  _flush_comp() {
    [ -n "$cur" ] || return 0
    tbl_row "$PW" "@d:  sum $cur ($sp pods)" - - - - "@d:req $(_fmt_cpu "$sc")/$(_fmt_mem "$sm")" "$( [ "$have_top" = 1 ] && [ "$suc" -gt 0 -o "$sum" -gt 0 ] && echo "@d:use $(_fmt_cpu "$suc")/$(_fmt_mem "$sum")" || echo @d:use-n/a)" -
  }
  if [ -s "$T/pods.tsv" ]; then
    tbl_head "$PW" POD READY STATUS RST NODE "REQ cpu/mem" "USE cpu/mem" AGE
    while IFS="$_TAB" read -r comp name rd st rs node rc rm uc um ts; do
      if [ "$comp" != "$cur" ]; then
        _flush_comp; cur=$comp; sp=0; sc=0; sm=0; suc=0; sum=0
        printf '  %s%s%s\n' "$C_BOLD" "$comp" "$C_RESET"
      fi
      sp=$((sp+1)); tp=$((tp+1)); sc=$((sc+rc)); sm=$((sm+rm)); trc=$((trc+rc)); trm=$((trm+rm))
      [ "$st" = Running ] && trun=$((trun+1))
      local use='-'
      if [ "$uc" != - ]; then use="$(_fmt_cpu "$uc")/$(_fmt_mem "$um")"; suc=$((suc+uc)); sum=$((sum+um)); tuc=$((tuc+uc)); tum=$((tum+um)); fi
      local rdc="@y:$rd"; [ "${rd%/*}" = "${rd#*/}" ] && rdc="@g:$rd"
      local rsc=$rs; [ "$rs" -gt 0 ] 2>/dev/null && rsc="@y:$rs"
      tbl_row "$PW" "  $name" "$rdc" "@s:$st" "$rsc" "$node" "$(_fmt_cpu "$rc")/$(_fmt_mem "$rm")" "$use" "$(_age "$ts")"
    done < "$T/pods.tsv"
    _flush_comp
  else
    ui_warn "no pods found (or no access)"
  fi
  [ "$have_top" = 1 ] || ui_dim "  live usage: metrics not available (oc adm top failed); only requests shown"

  # (4) Helm
  ui_title "Helm releases"
  if command -v helm >/dev/null 2>&1; then
    helm list -n "$_NS" 2>/dev/null | awk -F'\t' 'NR>1{ for(i=1;i<=NF;i++) gsub(/^ +| +$/,"",$i); print $1"\t"$5"\t"$6"\t"$7 }' > "$T/helm.tsv"
    tbl_head "30 12 40" RELEASE STATUS "CHART / APP VERSION"
    for k in confluent-operator cp-flink-kubernetes-operator cmf; do
      line=$(grep "^$k$_TAB" "$T/helm.tsv" | head -1)
      if [ -n "$line" ]; then
        IFS="$_TAB" read -r nm st ch av <<EOH
$line
EOH
        tbl_row "30 12 40" "$nm" "@s:$st" "$ch (app $av)"
      else tbl_row "30 12 40" "$k" "@r:missing" -; fi
    done
  else ui_warn "helm not found"; fi

  # (5) PVCs
  ui_title "Persistent volume claims"
  oc get pvc -n "$_NS" -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.capacity.storage}{"\t"}{.spec.storageClassName}{"\t"}{.status.phase}{"\n"}{end}' 2>/dev/null \
    | awk -F'\t' -v OFS='\t' '{ for(i=1;i<=4;i++) if($i=="") $i="-"; print }' > "$T/pvc.tsv"
  if [ -s "$T/pvc.tsv" ]; then
    tbl_head "40 8 22" PVC SIZE STORAGECLASS STATE
    while IFS="$_TAB" read -r nm sz sc ph; do tbl_row "40 8 22" "$nm" "$sz" "$sc" "@s:$ph"; done < "$T/pvc.tsv"
  else ui_dim "  none"; fi

  # (6) routes
  ui_title "Routes"
  oc get route -n "$_NS" -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.host}{"\t"}{.spec.tls.termination}{"\n"}{end}' 2>/dev/null > "$T/routes.tsv" || true
  if [ -s "$T/routes.tsv" ]; then
    while IFS="$_TAB" read -r nm host tls; do
      local sch=http; [ -n "$tls" ] && sch=https
      tbl_row "20" "$nm" "$sch://$host"
    done < "$T/routes.tsv"
  else ui_dim "  none"; fi

  # (7) connector tasks and CMF statements
  ui_title "Connectors (Connect REST)"
  _connect_get "/connectors?expand=status" > "$T/conn.json"
  if [ ! -s "$T/conn.json" ]; then ui_warn "Connect REST not reachable (connect-0 not running?)"
  elif ! _json_ok; then ui_warn "neither jq nor python3 found, cannot parse connector status"
  else
    _json_conn < "$T/conn.json" > "$T/conn.tsv"
    if [ -s "$T/conn.tsv" ]; then
      tbl_head "30 12 30" CONNECTOR STATE TASKS
      while IFS="$_TAB" read -r nm st tk; do
        local tkc="@g:$tk"; case "$tk" in *FAILED*) tkc="@r:$tk";; *PAUSED*|*UNASSIGNED*|-) tkc="@y:$tk";; esac
        tbl_row "30 12 30" "$nm" "@s:$st" "$tkc"
      done < "$T/conn.tsv"
    else ui_dim "  no connectors"; fi
  fi
  ui_title "Flink SQL statements (CMF retail-demo)"
  if ! grep -q "^cmf$_TAB" "$T/routes.tsv" 2>/dev/null; then ui_dim "  CMF route not found"
  elif ! _json_ok; then ui_warn "neither jq nor python3 found, cannot parse statements"
  else
    bash "$_ST_ROOT/scripts/cmf-api.sh" GET /environments/retail-demo/statements 2>/dev/null | sed '$d' > "$T/stmt.json" || true
    _json_stmt < "$T/stmt.json" > "$T/stmt.tsv" 2>/dev/null
    if [ -s "$T/stmt.tsv" ]; then
      tbl_head "40 12 60" STATEMENT PHASE DETAIL
      while IFS="$_TAB" read -r nm ph dt; do tbl_row "40 12 60" "$nm" "@s:$ph" "$dt"; done < "$T/stmt.tsv"
    else ui_warn "CMF API not reachable or no statements"; fi
  fi

  # (8) totals and sizing
  ui_title "Totals and sizing"
  printf '  pods running/total   %s/%s\n' "$trun" "$tp"
  printf '  requested in %s   cpu %s, memory %s\n' "$_NS" "$(_fmt_cpu "$trc")" "$(_fmt_mem "$trm")"
  if [ "$have_top" = 1 ]; then printf '  live usage in %s     cpu %s, memory %s\n' "$_NS" "$(_fmt_cpu "$tuc")" "$(_fmt_mem "$tum")"
  else printf '  live usage in %s     n/a (metrics not available)\n' "$_NS"; fi
  oc get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.allocatable.cpu}{"\t"}{.status.allocatable.memory}{"\n"}{end}' 2>/dev/null \
    | awk -F'\t' -v OFS='\t' -v wl="$(oc get nodes -l node-role.kubernetes.io/worker -o name 2>/dev/null | sed 's|.*/||' | tr '\n' ' ')" "$_QTY_AWK"'BEGIN{ n=split(wl, a, " "); for(i=1;i<=n;i++) w[a[i]]=1 } { print $1, ($1 in w ? "yes":"no"), int(cpu_m($2)), int(mem_mi($3)) }' > "$T/nodes.tsv"
  if [ -s "$T/nodes.tsv" ]; then
    local wn=0 wc=0 wm=0 nrole nc nm2
    echo "  nodes (allocatable):"
    while IFS="$_TAB" read -r nm nrole nc nm2; do
      printf '    %-44s %-7s cpu %-6s mem %s\n' "$nm" "$([ "$nrole" = yes ] && echo worker || echo other)" "$(_fmt_cpu "$nc")" "$(_fmt_mem "$nm2")"
      if [ "$nrole" = yes ]; then wn=$((wn+1)); wc=$((wc+nc)); wm=$((wm+nm2)); fi
    done < "$T/nodes.tsv"
    if [ "$wn" -gt 0 ]; then
      printf '  workers: %s, allocatable cpu %s, memory %s; requests use %s%% cpu, %s%% memory (of workers, whole cluster not only this project)\n' \
        "$wn" "$(_fmt_cpu "$wc")" "$(_fmt_mem "$wm")" "$((trc*100/wc))" "$((trm*100/wm))"
    fi
  else ui_dim "  node capacity not readable (cluster-admin needed)"; fi
  rm -rf "$T"
}

cmd_status() {
  local watch=0 a
  for a in "$@"; do
    case "$a" in
      -w|--watch) watch=1;;
      --no-color) export NO_COLOR=1; C_RED=; C_GREEN=; C_YELLOW=; C_BLUE=; C_CYAN=; C_GREY=; C_BOLD=; C_RESET=;;
      -h|--help) echo "usage: cfctl status [-w] [--no-color]"; return 0;;
    esac
  done
  if [ "$watch" = 1 ]; then
    while :; do
      [ -t 1 ] && printf '\033[H\033[2J'
      _status_once
      ui_dim "  refresh every 5 s, Ctrl-C to stop"
      sleep 5
    done
  else _status_once; fi
}

# ---- cmd_versions ----------------------------------------------------------------------------------------------
# tag of the first image containing $2 in the pod-image list file $1 (tag after the last colon)
_live_tag() { grep -o "[^ ]*$2[^ ]*" "$1" 2>/dev/null | head -1 | sed 's/.*://'; }
# tag of the $2-th..: configured image tag: first "image-substring:TAG" in file $1
_cfg_tag() { grep -o "$2:[^ \"']*" "$1" 2>/dev/null | head -1 | sed 's/.*://'; }
_vnorm() { echo "$1" | sed 's/^v//; s/^\([0-9][0-9.]*[0-9]\).*/\1/'; }
# _vrow component configured running [mode]: mode "plugin" compares leading numeric part; "range" configured is ~a.b.c
_vrow() {
  local c=$1 cfg=${2:--} run=${3:--} mode=${4:-} st
  if [ "$run" = - ] || [ -z "$run" ]; then st="@d:n/a"; run=-
  elif [ "$cfg" = - ]; then st="@d:n/a"
  else
    case "$mode" in
      plugin) [ "$(_vnorm "$cfg")" = "$(_vnorm "$run")" ] && st="@g:match" || st="@r:DRIFT";;
      range) local pre=${cfg#\~}; pre=${pre%.*}.; case "$run" in "$pre"*) st="@g:match";; *) st="@r:DRIFT";; esac;;
      *) [ "$cfg" = "$run" ] && st="@g:match" || st="@r:DRIFT";;
    esac
  fi
  tbl_row "36 22 22" "$c" "$cfg" "$run" "$st"
}

cmd_versions() {
  local a T
  for a in "$@"; do case "$a" in
    --no-color) export NO_COLOR=1; C_RED=; C_GREEN=; C_YELLOW=; C_BLUE=; C_CYAN=; C_GREY=; C_BOLD=; C_RESET=;;
    -h|--help) echo "usage: cfctl versions [--no-color]"; return 0;; esac; done
  _NS=${NS:-confluent}
  local M="$_ST_ROOT/manifests" CP="$_ST_ROOT/manifests/confluent-platform.yaml"
  T=$(mktemp -d "${TMPDIR:-/tmp}/cfver.XXXXXX") || return 1
  # one line per pod: all (init and app) container images
  oc get pods -n "$_NS" -o jsonpath='{range .items[*]}{.spec.containers[*].image} {.spec.initContainers[*].image}{"\n"}{end}' 2>/dev/null | tr ' ' '\n' | sort -u > "$T/images"
  # kafka-0 images only for init container (every CFK pod uses the same init image)
  if command -v helm >/dev/null 2>&1; then
    helm list -n "$_NS" 2>/dev/null | awk -F'\t' 'NR>1{ for(i=1;i<=NF;i++) gsub(/^ +| +$/,"",$i); print $1"\t"$6 }' > "$T/helm"
  else : > "$T/helm"; fi
  _chart_ver() { grep "^$1$_TAB" "$T/helm" | head -1 | cut -f2 | sed 's/^.*-\([0-9][0-9.]*[^-]*\)$/\1/'; }

  ui_title "Versions: configured (manifests) vs running (cluster $_NS)"
  tbl_head "36 22 22" COMPONENT CONFIGURED RUNNING STATUS
  _vrow "KRaft controller (cp-server)" "$(_cfg_tag "$CP" confluentinc/cp-server)" "$(_live_tag "$T/images" confluentinc/cp-server)"
  _vrow "Kafka (cp-server)" "$(_cfg_tag "$CP" confluentinc/cp-server)" "$(_live_tag "$T/images" confluentinc/cp-server)"
  _vrow "Schema Registry" "$(_cfg_tag "$CP" confluentinc/cp-schema-registry)" "$(_live_tag "$T/images" confluentinc/cp-schema-registry)"
  _vrow "Kafka Connect" "$(_cfg_tag "$M/connect.yaml" confluentinc/cp-server-connect)" "$(_live_tag "$T/images" confluentinc/cp-server-connect)"
  _vrow "Control Center (next gen)" "$(_cfg_tag "$CP" confluentinc/cp-enterprise-control-center-next-gen)" "$(_live_tag "$T/images" cp-enterprise-control-center-next-gen)"
  _vrow "  C3 Prometheus" "$(_cfg_tag "$CP" confluentinc/cp-enterprise-prometheus)" "$(_live_tag "$T/images" cp-enterprise-prometheus)"
  _vrow "  C3 Alertmanager" "$(_cfg_tag "$CP" confluentinc/cp-enterprise-alertmanager)" "$(_live_tag "$T/images" cp-enterprise-alertmanager)"
  _vrow "CFK init container" "$(_cfg_tag "$CP" confluentinc/confluent-init-container)" "$(_live_tag "$T/images" confluent-init-container)"
  local cfkchart; cfkchart=$(sed -n 's/^CFK_CHART=\([^ #]*\).*/\1/p' "$_ST_ROOT/versions.env" | head -1)
  _vrow "CFK operator chart" "$cfkchart" "$(_chart_ver confluent-operator)"
  _vrow "CFK operator image" "$cfkchart" "$(_live_tag "$T/images" confluent-operator)"

  # Connect plugins: configured name+version from connect.yaml, running from REST
  local plug="$T/plugins.tsv"; _connect_get /connector-plugins > "$T/plugins.json"
  if [ -s "$T/plugins.json" ] && _json_ok; then _json_plugins < "$T/plugins.json" > "$plug"; else : > "$plug"; fi
  awk '/^ *- name:/ {n=$3} /^ *owner:/ {next} /^ *version:/ && n!="" {print n"\t"$2; n=""}' "$M/connect.yaml" > "$T/cfgplug.tsv"
  local pn pv cls live
  while IFS="$_TAB" read -r pn pv; do
    case "$pn" in
      kafka-connect-datagen) cls=DatagenConnector;;
      debezium-connector-postgresql) cls=io.debezium.connector.postgresql.PostgresConnector;;
      *) cls=$pn;;
    esac
    live=$(grep "$cls" "$plug" | head -1 | cut -f2)
    _vrow "Connect plugin $pn" "$pv" "$live" plugin
  done < "$T/cfgplug.tsv"

  local flop cmfv
  flop=$(sed -n 's/^FLINK_OP=\([^ #]*\).*/\1/p' "$_ST_ROOT/versions.env" | head -1)
  cmfv=$(sed -n 's/^CMF=\([^ #]*\).*/\1/p' "$_ST_ROOT/versions.env" | head -1)
  _vrow "Flink operator chart" "$flop" "$(_chart_ver cp-flink-kubernetes-operator)" range
  _vrow "Flink operator image" "-" "$(_live_tag "$T/images" cp-flink-kubernetes-operator)"
  _vrow "CMF chart" "$cmfv" "$(_chart_ver cmf)" range
  _vrow "CMF image" "-" "$(_live_tag "$T/images" cp-cmf)"
  local sqlimg; sqlimg=$(sed -n 's/.*"image": *"\([^"]*\)".*/\1/p' "$_ST_ROOT/flink-sql/compute-pool.json" | head -1)
  _vrow "Flink SQL image" "${sqlimg##*:}" "$(_live_tag "$T/images" cp-flink-sql)"
  _vrow "PostgreSQL" "$(_cfg_tag "$M/postgres.yaml" quay.io/sclorg/postgresql-18-c9s)" "$(_live_tag "$T/images" postgresql-18-c9s)"

  local ver ocv kv cocv ckv
  ver=$(oc version 2>/dev/null)
  ocv=$(echo "$ver" | sed -n 's/^Server Version: *//p' | head -1)
  kv=$(echo "$ver" | sed -n 's/^Kubernetes Version: *v\{0,1\}//p' | head -1)
  cocv=$(grep '^| OpenShift / Kubernetes' "$_ST_ROOT/README.md" | awk -F'|' '{print $3}' | awk -F/ '{gsub(/ /,"",$1); print $1}')
  ckv=$(grep '^| OpenShift / Kubernetes' "$_ST_ROOT/README.md" | awk -F'|' '{print $3}' | awk -F/ '{gsub(/ /,"",$2); print $2}')
  _vrow "OpenShift (README)" "$cocv" "$ocv"
  _vrow "Kubernetes (README)" "$ckv" "$kv"
  ui_dim "  n/a = not running or not readable; image tags are compared exactly, plugins by leading number, Helm ranges by prefix."
  rm -rf "$T"
}
