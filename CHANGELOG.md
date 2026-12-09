# Changelog

## 2026-12-09

* `install.sh` has a new step `flinksql` (`scripts/flink-sql-setup.sh`) that creates the CMF environment, catalog, database, compute pool, tables and the two streaming statements. Re-runnable. `CREATE TABLE` statements use `IF NOT EXISTS`.
* README: version table for every service and an explicit answer on what CFK manages.

* Flink SQL: Kafka catalog with Schema Registry, Kafka database and compute pool (Flink 2.3 SQL image) in CMF; statements that flatten and classify the CDC order events (`orders_flat`) and join them with customers (`sales_by_country`).

## 2026-12-08 (later)

* PostgreSQL 16 with logical decoding, setup job and a data generator (`manifests/postgres.yaml`), Debezium PostgreSQL connector 3.2.6-4 (`manifests/postgres-cdc.yaml`), topics `pg.public.customers` and `pg.public.orders` as Avro with Schema Registry. Verified: inserts, updates (with before/after) arrive in Kafka.
* Secret `pg-credentials` is created at install time by `scripts/pg-secret.sh` with random passwords; Connect mounts it for the connector.

## 2026-12-08

* First version: CFK 3.4.1 operator, KRaft (1 controller), 2 brokers, 2 Schema Registry, Control Center 2.2.0, Connect with Datagen 0.7.4, Flink operator and CMF 2.5.1 in namespace `confluent`.
* Moved here from the `ibmas-upgrade-watsonx` work. Scripts use `scripts/connect.sh` for login (bastion, kubeconfig, token or password) and read route hosts from the cluster.
