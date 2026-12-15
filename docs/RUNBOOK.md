# Runbook: start, check, stop, reset

Everything goes through `scripts/cfctl`. Login comes from the git-ignored `env/cluster.env` (see `env/cluster.env.example`).

| I want to | Command |
|---|---|
| see what runs | `scripts/cfctl status` |
| check it really works | `scripts/cfctl health` |
| build everything from nothing (parallel, includes the insurance app) | `scripts/cfctl create all --yes` (`SERIAL=1` for the old one-after-another order) |
| throw it away and build again | `scripts/cfctl recreate all --yes` |
| remove everything (namespace too) | `scripts/cfctl delete all --yes` |
| rebuild one part | `scripts/cfctl recreate platform` (or `connect`, `cdc`, `flink`, `flinksql`, `insurance`, ...) |
| compare two states of the namespace | `scripts/state-snapshot.sh > a.txt`, rebuild, `... > b.txt`, `diff a.txt b.txt` |
| pause (save CPU, keep data) | `scripts/cfctl scale connect 0`, later `... 2` (same for `kafka`, `schemaregistry`) |
| days left of the 30-day trial | `scripts/cfctl trial` |

A full build takes about 31 minutes (parallel, images cached; see the measurements below). Connect downloads its plugins from Confluent Hub at every start (about 9 minutes of that: 8:39 measured).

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

## Measured: full reset with `cfctl recreate all --yes` (10 December 2026)

Run on the lab cluster (4 workers) with the images already cached on the nodes, except for the new Flink SQL image on one node. Result of `cfctl health` afterwards: **41 PASS, 6 WARN, 0 FAIL**. Nothing hung; the longest waits were Connect plugins and Flink pods.

| Step | What | Time (min:sec) |
|---|---|---|
| delete all | Flink statements, Flink, connectors, platform, namespace | 7:16 |
| 1 | namespace and CFK operator | 0:19 |
| 2 | 3 KRaft, 3 brokers, 2 Schema Registry, Control Center | 3:09 |
| 2a | PostgreSQL, setup job, generator | 0:18 |
| 2b | Connect (2 workers), plugins from Confluent Hub at pod start | 8:39 |
| 2c | Debezium CDC connector and topics | 0:12 |
| 2d | Kafbat UI | 1:27 |
| 3 | Flink Kubernetes Operator | 0:14 |
| 4 | CMF | 1:02 |
| 4b, 5 | alerts, routes | 0:00 |
| 6 | Flink SQL (silver and gold, wait for RUNNING) | 11:39 |
| **Total** | | **34:16** |

Notes:
- Step 6 included a 2:54 image pull of `cp-flink-sql:2.3-cmf2.5-cp2` on one node. With the image cached it is shorter.
- A first run on a cluster without cached images takes longer: add the pull time of every image on every node that gets a pod.
- The 6 warnings are old events (probe failures while pods started, one image pull secret that does not exist) and the Flink REST check for checkpoints, which is not reachable from outside the pod.

### Image sizes (as reported by the nodes, compressed layers unpacked)

| Image | Size |
|---|---|
| cp-cmf 2.5.1 | 1.89 GB |
| cp-server-connect 8.4.1 | 1.54 GB |
| cp-server 8.4.1 (KRaft and brokers) | 1.29 GB |
| cp-flink-sql 2.3-cmf2.5-cp2 | 1.18 GB |
| cp-schema-registry 8.4.1 | 0.90 GB |
| **Subtotal of the five measured** | **6.8 GB** |

Not measured (the node status did not list them): confluent-operator, confluent-init-container, Control Center next-gen, cp-enterprise-prometheus, cp-enterprise-alertmanager, cp-flink-kubernetes-operator, PostgreSQL 18, Kafbat UI. Expect roughly 3 to 5 GB more, so plan for about 10 GB per node that runs a pod of each kind (unverified estimate; measure with `crictl images` on a node).

## Measured: parallel `cfctl create all` (10 December 2026)

`create all` now starts the independent parts at the same time and each waits only for what it needs. A pod that starts before Kafka is ready retries. Full reset (`recreate all --yes`): delete about 7 minutes, create **31 min 21 s**, images already on the nodes. The result is the same as before the reset: same resources, same 3 connectors, same 8 streaming Flink statements, same 33 topics (checked with `scripts/state-snapshot.sh`). `cfctl health`: 57 PASS, 18 WARN, 0 FAIL.

| Task | Starts after | Start | End | Duration |
|---|---|---|---|---|
| operator | nothing | 0:00 | 0:21 | 21 s |
| prep (CA, auth secrets, zone labels, NetworkPolicy) | operator | 0:00 | 0:26 | 26 s |
| monitoring, routes | prep | 0:26 | 0:28 | 1-2 s |
| postgres | prep | 0:26 | 0:46 | 20 s |
| Kafbat UI | prep | 0:26 | 1:22 | 56 s |
| insurance app (secret, topics, web app, route) | postgres | 0:27 | 1:08 | 41 s |
| Flink operator and CMF | prep | 0:26 | 2:04 | 98 s |
| Confluent Platform (3 KRaft, 3 brokers, 2 SR, C3) | prep | 0:26 | 9:01 | 515 s |
| Connect, plugins downloaded | prep, Kafka resource | 0:26 | 9:36 | 550 s |
| Debezium retail, Debezium insurance | Connect, postgres | 0:27 | 9:52 | 565 s |
| Flink SQL retail (silver, gold) | CDC, Flink, routes, platform | 0:27 | 16:27 | 960 s |
| Flink SQL insurance (6 streaming statements) | insurance connector, Flink, routes | 0:27 | 31:17 | 1850 s |

Compared with the one-after-another build (34 min 16 s for create without the insurance app, which then needed about 16 more minutes) this is roughly half. The long pole is now the insurance Flink SQL: its six streaming statements start one after another, each waits for a Flink pod to be scheduled.

Warnings seen after a parallel build: Schema Registry and Control Center restarted 5 times (they start before Kafka is ready), Flink REST not reachable from outside for the checkpoint check, and one missing image pull secret event. None of them blocks anything.
