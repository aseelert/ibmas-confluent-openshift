# Runbook: start, check, stop, reset

Everything goes through `scripts/cfctl`. Login comes from the git-ignored `env/cluster.env` (see `env/cluster.env.example`).

| I want to | Command |
|---|---|
| see what runs | `scripts/cfctl status` |
| check it really works | `scripts/cfctl health` |
| build everything from nothing | `scripts/cfctl create all --yes` |
| throw it away and build again | `scripts/cfctl recreate all --yes` |
| remove everything (namespace too) | `scripts/cfctl delete all --yes` |
| rebuild one part | `scripts/cfctl recreate platform` (or `connect`, `cdc`, `flink`, `flinksql`, ...) |
| pause (save CPU, keep data) | `scripts/cfctl scale connect 0`, later `... 2` (same for `kafka`, `schemaregistry`) |
| days left of the 30-day trial | `scripts/cfctl trial` |

A full build takes about 30 to 40 minutes. Connect downloads its plugins from Confluent Hub at every start (10 to 15 minutes of that).

## Login data (all git-ignored)

- OpenShift: `env/cluster.env` or `secrets/credentials.env`
- Control Center: user `admin`, password `confluent` (every account of the lab, see PASSWORDS.md; also in `env/auth-admin.txt`)
- Kafka users (SASL/PLAIN) live in the Secret `kafka-users` and the `<component>-kafka-cred` Secrets. `scripts/auth-secrets.sh` creates them once with `${STACK_PASSWORD:-confluent}` and never changes an existing password; rotation steps are in PASSWORDS.md.

## Order inside a build (what `create all` does)

1. operator (CFK Helm chart) 2. CA, auth secrets, zone labels, NetworkPolicy, then KRaft, Kafka, Schema Registry, Control Center
3. Postgres 4. Connect, then the connectors 5. Flink operator and CMF 6. monitoring, routes 7. Flink SQL

## When something is wrong

| Symptom | Cause | Fix |
|---|---|---|
| KRaft pods crash with `ClusterAuthorizationException` | controller and replication listeners have no SASL, peers are `User:ANONYMOUS` | `User:ANONYMOUS` must be in `superUsers` of both CRs (it is, in `confluent-platform.yaml`) |
| Pods stay on an old revision after `oc apply` | a rolling update waits for the crashed pod to be Ready | delete the crashing pods once: `oc delete pod kraftcontroller-0 ...` |
| Connect CR FAILED, `secretRef ... not found` | the auth Secrets did not exist yet | `bash scripts/auth-secrets.sh`, then `cfctl recreate connect` |
| Namespace stuck Terminating | finalizers on CRs | `bash scripts/unstick-namespace.sh` |
| Debezium `password authentication failed` | Postgres and `pg-credentials` out of step | `cfctl recreate postgres`, then `cfctl recreate cdc` |
| Flink statement fails on a column mismatch | output topic was created by hand | never pre-create Flink output topics (see UPGRADE.md) |

## Proof it works end to end

`cfctl health` must show: 3 controllers and 3 brokers Ready, no under-replicated partitions, 2 Schema Registry, 2 Connect with all connector tasks RUNNING, Flink statements RUNNING, Control Center route answering 200.
