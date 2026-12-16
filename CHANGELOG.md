# Changelog

## 2026-12-16

- Documentation: **Your settings**, early on the page *What you need* and in the README. The full `env/cluster.env.example`,
  `versions.env` and the generator's ConfigMap, each followed by a table with every setting: required or optional, default and
  what it changes. `scripts/settings-doc.py` writes the section from the real files; `--check` (run by the docs workflow)
  fails when a setting has no description. `env/cluster.env.example` now lists every setting the scripts read.
## 2026-12-15 (evening)

- Insurance generator image `2.0.2`: `check-env` lists misspelled settings and values it cannot read, and which settings the
  Connections page overrides (`oc exec deploy/insurance-datagen -- python -m app.cli check-env`). The generator's
  `.env.example` now lists every setting, with OpenShift examples. `datagen/insurance/openshift/datagen.yaml` uses 2.0.2.

## 2026-12-15 (later)

- Insurance generator image `2.0.1`: now on `python:3.15-slim` (Python 3.15.3, Debian 13) instead of `python:3.13-slim`,
  and it also reads open source Flink (`FLINK_REST_URL`, used by the Docker variant). On OpenShift nothing changes: it
  still reads the statements through CMF (`CMF_URL`). `datagen/insurance/openshift/datagen.yaml` uses it;
  `datagen/insurance/scripts/deploy.sh` (STEP=app) rolls it out.
- Documentation for first-time users: what you need, start in 5 steps, check that it works, data lineage with the real SQL.

## 2026-12-15 (repository split)

* Renamed to `ibmas-confluent-openshift` (was `ibmas-openshift-confluent`), now on github.com. The Docker Compose variant is
  [ibmas-confluent-docker-all-in-one](https://github.com/aseelert/ibmas-confluent-docker-all-in-one).
* The insurance generator moved to [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance): code, tests,
  Avro schemas and the image build. `datagen/insurance/` keeps only the deployment (manifests, Debezium connector, Flink SQL,
  scripts). `deploy.sh` has no `build` step any more; the image is `docker.io/aseelert/insurance-data-generator:2.0.0`
  (linux/amd64 and linux/arm64, same code as the former `CFK-ORA-PG`, which is now an alias of it).
* The pages of the generator link to the solution guide on this repository's site (`explainer.html`) instead of a copy in the image.
* Documentation site with MkDocs Material, published to GitHub Pages by `.github/workflows/docs.yml`.

## 2026-12-09 (passwords)

* All accounts of the lab use the password `confluent` by default (`STACK_PASSWORD` overrides it): Kafka SASL users, Control Center, Kafka UI, PostgreSQL roles, truststore, insurance `datagen` role. Live cluster rotated in place: PostgreSQL, Kafka secrets, rolling restart of the brokers. New `docs/PASSWORDS.md` lists the accounts and the rotation order. The CMF encryption key stays random.

## 2026-12-09 (naming, medallion)

* `cfctl delete`: namespace stuck in Terminating. Cause: Connector CRs carry the CFK finalizer `connector.finalizers.platform.confluent.io`, which needs a running operator and Connect cluster; `delete connect` and `delete operator` ran first, and `insurance-cdc-postgres` (datagen/insurance) was in no delete step. Fix: `del_cdc` now purges all `connectors.platform.confluent.io` (with finalizer fallback) while Connect is up, `del_namespace` strips leftover Connector finalizers, and `kafkaui` is a lifecycle component. Prevention (final design): `delete all` now never removes the operator while a resource still has a finalizer. New step `drain` deletes every operator-owned kind in dependency order (Flink objects, connectors, schemas, topics, then C3, Schema Registry, Connect, Kafka, KRaft) while the operators and clusters still run, then `del_operator` checks `with_finalizers` and refuses (stops, nothing hung yet) if anything is left. Stripping finalizers only happens with `FORCE=1`. Helpers: `strip_finalizers` (the old fallback) removes the finalizers of every `*.confluent.io` and `*.flink.apache.org` resource; `del_namespace` starts the delete without waiting and calls it every 10 seconds until the namespace is gone (operators are already uninstalled at that point); `del_cdc` also purges `KafkaTopic` CRs while the operator runs. New `scripts/unstick-namespace.sh [--fix]` shows or clears what holds a Terminating namespace. Known open: `sr_subjects` uses `curl` inside `schemaregistry-0`, which has none, so subject cleanup is a no-op (harmless for `delete all`, wrong for single-component deletes).

* Renamed everything to `<domain>.<layer>.<entity>` with layers bronze, silver, gold, ops (see `docs/NAMING.md`, `docs/DATA-MODEL.md`): topics and Flink tables (`retail.bronze.*`, `retail.silver.orders_flat`, `retail.gold.sales_by_country`, `insurance.bronze.*`, `insurance.silver.*`, `insurance.gold.quality_by_source`, `insurance.ops.healthcheck`), the direct Kafka feeds (`insurance.bronze.*_direct`), connectors (`cfk-connect-retail-postgres`, `cfk-connect-retail-datagen`, `cfk-connect-insurance-postgres`), Flink statements (`retail-silver-*`, `retail-gold-*`), slot and publication (`debezium_retail`, `dbz_retail`), PostgreSQL database `ibmas` and schema `retail` (was `demo` / `public`).
* Not applied to the cluster and not retested: this needs a full rebuild (`scripts/cfctl delete all`, `create`). The insurance unit tests could not run here (`structlog` is not installed locally).

## 2026-12-09 (kafka-ui)

* Kafbat UI shows the cluster as `ibmas-cfk` and the Connect cluster as `cfk-connect`; topic keys and values default to the Schema Registry serde. Connectors renamed in the manifests: `retail-cdc-postgres` -> `cfk-connect-postgres`, `retail-datagen-users` -> `cfk-connect-datagen` (not yet verified on the cluster; a full retest follows).
* Retention 4 days (`retention.ms=345600000`, broker default `log.retention.hours=96`) for the retail and insurance topics; Datagen connector `cfk-connect-datagen` runs without limit (`iterations: -1`).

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
