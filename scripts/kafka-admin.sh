#!/usr/bin/env bash
# Write a Kafka client config for the admin user to /tmp/admin.properties inside kafka-0, so kafka-topics & co work against the
# SASL_SSL listener (9092). The password is read from the Secret admin-kafka-cred and never printed.
set -euo pipefail
NS=${NS:-confluent}
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
secret=$(oc get secret admin-kafka-cred -n "$NS" --ignore-not-found -o name)
if [ -z "$secret" ]; then
  # authentication not enabled (yet): plain client config
  oc exec -n $NS kafka-0 -c kafka -- sh -c 'printf "security.protocol=PLAINTEXT\n" > /tmp/admin.properties'; exit 0
fi
cred=$(oc get secret admin-kafka-cred -n $NS -o jsonpath='{.data.plain\.txt}' | base64 -d)
u=$(printf '%s\n' "$cred" | sed -n 's/^username=//p'); p=$(printf '%s\n' "$cred" | sed -n 's/^password=//p')
# the CLI tools do not know the file config provider: read the truststore password inside the pod and write it into the file there
oc exec -i -n $NS kafka-0 -c kafka -- sh -c 'umask 077; { cat; printf "ssl.truststore.password=%s\n" "$(sed -n "s/^jksPassword=//p" /mnt/sslcerts/jksPassword.txt)"; } > /tmp/admin.properties' <<PROPS
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="$u" password="$p";
ssl.truststore.location=/mnt/sslcerts/truststore.jks
PROPS
