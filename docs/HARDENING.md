# Hardening and best practices: what is set, why, and what is open

Written 2026-12-09. **C** = read on a Confluent or Debezium docs page, **J** = my judgement for this small layout, **U** = not confirmed.

## Client authentication and authorization (manifests, `scripts/auth-secrets.sh`)

| Item | Setting | Status |
|---|---|---|
| Kafka listeners | SASL/PLAIN over TLS on `internal` (9071) and `external` (9092); users in Secret `kafka-users` (`plain-users.json`, `plain-interbroker.txt`) | C (co-authenticate-kafka) |
| Replication and controller listeners | Inter-broker SASL/PLAIN over TLS with `plain-interbroker.txt`; controller TLS with auto-generated certificates | C |
| Components to Kafka | `dependencies.kafka.authentication` type `plain`, Secret key `plain.txt` (`username=`, `password=`), one user per component: `sr`, `connect`, `c3`, `flink`, `admin` | C |
| Authorization | `authorization.type: simple` with `superUsers` on Kafka and the KRaft controller. All component accounts are super users: coarse, there are no per-topic ACLs yet | C (co-simple-acls), J |
| Control Center UI | basic login, Secret `basic-c3` (`admin: <password>,Administrators`); password in git-ignored `env/auth-admin.txt` | C |
| Schema Registry and Connect REST | TLS + NetworkPolicy only, no login | J |
| RBAC | not done. Needs MDS with a token key pair and an OAuth, LDAP or mTLS provider; there is no standalone file user store | C (co-rbac) |
| SCRAM | not supported by the CFK API | C |
| mTLS | not used: the docs give no client certificate flow with auto-generated certificates | C |
| Switching it on for a running cluster | not documented; expect a rolling restart and short client errors | U |

## Brokers and KRaft controllers

| Setting | Value here | Production | Status |
|---|---|---|---|
| `default.replication.factor` / `min.insync.replicas` | 3 / 2 | same | C |
| `unclean.leader.election.enable` | false | false | C |
| `auto.create.topics.enable` | false | false | default C, "false in prod" U |
| `num.partitions` | 3 | by throughput | C |
| `log.segment.bytes` | 256 MiB | 1 GiB (default) | J |
| `log.retention.hours`, `replica.lag.time.max.ms`, `group.initial.rebalance.delay.ms` | 96, 30000, 3000 (explicit overrides) | same | C |
| JVM | `-Xms1g -Xmx1g`, G1, `MaxGCPauseMillis=20`, `InitiatingHeapOccupancyPercent=35`, `ExplicitGCInvokesConcurrent` | `-Xms6g -Xmx6g`; the doc example's `G1HeapRegionSize=16M` is dropped for a 1 GiB heap | doc example C (tuned on JDK 8), `ExplicitGCInvokesConcurrent` U |
| Controllers | 3 dedicated, 1 CPU / 2Gi | 3 to 5, 4 cores, 4 GB, 64 GB SSD | C: far below the documented size |
| Self-Balancing Clusters | on (CFK default, `confluent.balancer.enable=true`) | on | C; heavy for pods this small |
| Quotas, `confluent.durability.audit.*` | not set | per workload | U |
| OS limits | node level: file descriptors at least 100000, `vm.max_map_count` at least 262144 | same | C; how to set them on OpenShift is U |

## Kafka Connect

| Setting | Value here | Status |
|---|---|---|
| Internal topics | RF 3, `min.insync.replicas=2`, offsets 25 partitions, status 5 partitions | C |
| `producer.acks=all`, `enable.idempotence=true`, `compression.type=lz4` | worker defaults | J (the docs only warn about weakening defaults) |
| `connector.client.config.override.policy` | `Principal` | default is `All` C; the choice J |
| `task.shutdown.graceful.timeout.ms` | 15000 | default 5000 C; value J |
| Secrets | `FileConfigProvider` for the Postgres password and the truststore password | C |
| Dead letter queue, `exactly.once.source.support` | not set | U |
| Plugins | downloaded from Confluent Hub at every start (about 10 to 15 minutes) | C; a prebuilt image is the production way |

## Debezium PostgreSQL

| Setting | Value here | Status |
|---|---|---|
| `heartbeat.interval.ms` | 10000 (default 0). Without it an idle slot can hold WAL | C |
| `slot.drop.on.stop` | false | C |
| `max.queue.size` / `max.batch.size` | 16384 / 4096 (defaults 8192 / 2048); the queue must stay larger than the batch | defaults C, values J |
| `snapshot.mode` | initial; after a restart the connector resumes from the stored LSN | C |
| `publication.autocreate.mode` | disabled, publication created by the setup job | C |
| `REPLICA IDENTITY FULL` | set on both tables (before images) | C |
| Server: `max_slot_wal_keep_size` | 2GB: caps the WAL a stalled slot can keep; beyond it the slot is invalidated and a new snapshot is needed | PostgreSQL docs, not on the Debezium page: U |
| Server: `wal_sender_timeout` | 60s | U |
| Server: `idle_replication_slot_timeout` (PG18) | not set | U |

## Alerts: checked against the running cluster

The PodMonitor port is `prometheus` (7778), path `/metrics`, plain HTTP. All 10 targets were `up` and every rule evaluates (health `ok`) in the cluster's user-workload Prometheus. Metric names were read from the pods, not guessed: `kafka_server_replicamanager_value{name="UnderReplicatedPartitions"|"UnderMinIsrPartitionCount"}`, `kafka_controller_kafkacontroller_value{name="ActiveControllerCount"|"OfflinePartitionsCount"}`, `kafka_server_kafkarequesthandlerpool_oneminuterate{name="BrokerRequestHandlerAvgIdlePercent"}`, `kafka_connect_connect_worker_metrics_connector_failed_task_count`, `..._running_task_count`. Not yet tested: that an alert really fires (no failure was induced), and where it is routed (no Alertmanager receiver is configured).
