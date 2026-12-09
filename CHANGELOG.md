# Changelog

## 2026-12-09 (kafka-ui)

* Kafbat UI shows the cluster as `ibmas-cfk` and the Connect cluster as `cfk-connect`; topic keys and values default to the Schema Registry serde. Connectors renamed in the manifests: `retail-cdc-postgres` -> `cfk-connect-postgres`, `retail-datagen-users` -> `cfk-connect-datagen` (not yet applied to the live cluster).

* New `manifests/kafka-ui.yaml`: Kafbat UI 1.5.1 (Deployment, ConfigMap `kafka-ui-config`, Service) for the existing cluster: Kafka 9071, Schema Registry and Connect over TLS, CA trust from Secret `retail-truststore`. `install.sh` step `kafkaui` and an edge route `kafka-ui`. Applied and verified on the cluster: 3 brokers, 21 topics, Schema Registry and Connect reachable. (The only TLS error in its log is the UI's update check against api.github.com.)
* `scripts/connect.sh` now logs in with `env/cluster.env` whenever `oc` points at a server other than `OCP_API` (before, any working `oc` context such as a local one was used silently).

## 2026-12-09 (datagen)

* New `datagen/insurance/`: insurance data generator (Kafka Avro, PostgreSQL, Oracle) with UI, 2-replica Deployment, a CronJob that generates every 10 seconds (loop inside a per-minute run), Debezium connector, Flink SQL merge and governance statements, and an end-to-end validation (`python -m app.cli validate`). See `datagen/insurance/README.md`. Not yet tested on the cluster.

## 2026-12-09

* Upgrade to Confluent Platform 8.4.1 (KRaft, Kafka, Schema Registry, Connect), Control Center next-gen 2.7.1 with Prometheus and Alertmanager 2.7.1, Flink SQL image `cp-flink-sql:2.3-cmf2.5-cp2`, PostgreSQL 18.1 (tag pinned). Applied and verified on the cluster: all CRs `RUNNING`, 0 under-replicated partitions, Debezium streams from PostgreSQL 18, both Flink statements `RUNNING`. CFK 3.4.1, CMF 2.5.1, Flink operator chart 1.161.2 and the Datagen and Debezium plugins were already the latest. README has a new section "Upgrade order and notes".
* Connect: `podTemplate.probe` with a long liveness delay, because Connect 8.4.1 scans every plugin directory for 15+ minutes at start and the default probe killed it in a loop.
* New `scripts/reset-cdc-demo.sh`: removes the CDC demo data and clears the Debezium connector offsets (needed after PostgreSQL is replaced). Uses fully qualified CFK resource names (`connectors.platform.confluent.io`).

* `install.sh` has a new step `flinksql` (`scripts/flink-sql-setup.sh`) that creates the CMF environment, catalog, database, compute pool, tables and the two streaming statements. Re-runnable. `CREATE TABLE` statements use `IF NOT EXISTS`.
* README: version table for every service and an explicit answer on what CFK manages.

* Flink SQL: Kafka catalog with Schema Registry, Kafka database and compute pool (Flink 2.3 SQL image) in CMF; statements that flatten and classify the CDC order events (`orders_flat`) and join them with customers (`sales_by_country`).

## 2026-12-08 (later)

* PostgreSQL 16 with logical decoding, setup job and a data generator (`manifests/postgres.yaml`), Debezium PostgreSQL connector 3.2.6-4 (`manifests/postgres-cdc.yaml`), topics `pg.public.customers` and `pg.public.orders` as Avro with Schema Registry. Verified: inserts, updates (with before/after) arrive in Kafka.
* Secret `pg-credentials` is created at install time by `scripts/pg-secret.sh` with random passwords; Connect mounts it for the connector.

## 2026-12-08

* First version: CFK 3.4.1 operator, KRaft (1 controller), 2 brokers, 2 Schema Registry, Control Center 2.2.0, Connect with Datagen 0.7.4, Flink operator and CMF 2.5.1 in namespace `confluent`.
* Moved here from the `ibmas-upgrade-watsonx` work. Scripts use `scripts/connect.sh` for login (bastion, kubeconfig, token or password) and read route hosts from the cluster.
