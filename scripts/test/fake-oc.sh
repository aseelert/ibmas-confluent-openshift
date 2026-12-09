#!/usr/bin/env bash
# Offline test for scripts/lib/status.sh: fake oc/helm on PATH with canned output.  bash scripts/test/fake-oc.sh
D=$(cd "$(dirname "$0")/../.." && pwd); B=$(mktemp -d); trap 'rm -rf "$B"' EXIT
T=$(printf '\t')
cat > "$B/oc" <<OC
#!/usr/bin/env bash
a="\$*"
case "\$a" in
  "whoami --show-server") echo https://api.fake:6443;;
  "whoami") echo admin;;
  "version") printf 'Client Version: 4.20.0\nKubernetes Version: v1.33.13\nServer Version: 4.20.46\n';;
  *"get pods"*"jsonpath"*) printf 'kafka-0${T}kafka${T}kafka${T}Running${T}w1${T}2026-12-08T10:00:00Z${T}true,0;${T}${T}500m,2Gi;${T}confluentinc/cp-server:8.4.1 confluentinc/confluent-init-container:3.4.1\n'
     printf 'connect-0${T}connect${T}connect${T}Running${T}w2${T}2026-12-09T08:00:00Z${T}false,3;${T}${T}500m,1536Mi;${T}confluentinc/cp-server-connect:8.4.0 confluentinc/confluent-init-container:3.4.1\n'
     printf 'postgres-1-abcde${T}postgres${T}${T}Pending${T}w1${T}2026-12-09T08:00:00Z${T}false,0;${T}ContainerCreating${T}100m,128Mi;${T}quay.io/sclorg/postgresql-18-c9s:20261202\n';;
  *"adm top"*) echo "kafka-0 120m 1900Mi";;
  *"get kafka "*|*"get kafka -n"*) echo "kafka 2 2 RUNNING 2026-12-08T10:00:00Z";;
  *"get connector "*|*"get connector -n"*) echo "postgres-cdc <none> <none> CREATED 2026-12-08T10:00:00Z";;
  *"get kafkatopic"*) printf 'CREATED\nCREATED\n';;
  *"get pvc"*) printf 'data-kafka-0${T}20Gi${T}managed-nfs-storage${T}Bound\n';;
  *"get route"*) printf 'cmf${T}cmf.apps.fake${T}edge\ncontrolcenter${T}cc.apps.fake${T}edge\n';;
  *"get nodes"*"-l "*) echo node/w1;;
  *"get nodes"*) printf 'w1${T}7500m${T}30000000Ki\nm1${T}3500m${T}15000000Ki\n';;
  *"connector-plugins"*) echo '[{"class":"io.debezium.connector.postgresql.PostgresConnector","version":"3.2.6.Final"},{"class":"io.confluent.kafka.connect.datagen.DatagenConnector","version":"0.7.4"}]';;
  *"connectors?expand"*) echo '{"postgres-cdc":{"status":{"connector":{"state":"RUNNING"},"tasks":[{"state":"FAILED"}]}}}';;
esac
OC
cat > "$B/helm" <<HE
#!/usr/bin/env bash
printf 'NAME\tNAMESPACE\tREVISION\tUPDATED\tSTATUS\tCHART\tAPP VERSION\nconfluent-operator\tconfluent\t1\tx\tdeployed\tconfluent-for-kubernetes-0.2038.24\t3.4.1\ncmf\tconfluent\t1\tx\tdeployed\tconfluent-manager-for-apache-flink-2.4.0\t2.4.0\n'
HE
chmod +x "$B/oc" "$B/helm"
cd "$D" && PATH="$B:$PATH" NS=confluent bash -c '. scripts/lib/ui.sh; . scripts/lib/table.sh; . scripts/lib/status.sh; cmd_status --no-color; cmd_versions --no-color'
