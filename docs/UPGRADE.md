# Lifecycle: install, upgrade, rebuild

Checked 2026-12-09 against docs.confluent.io and packages.confluent.io. Rule: everything is installed and upgraded by Helm charts and operators (CFK, Flink operator, CMF) from Confluent's own repo, desired state lives in `manifests/`, chart versions in `versions.env`. Nothing is built by hand.

Tags: **C** = read on a Confluent or Apache docs page, **U** = not confirmed, check before relying on it.

## Where versions live

| What | File |
|---|---|
| Helm chart pins (CFK, Flink operator, CMF) | `versions.env` (exact versions, no ranges) |
| Image tags (CP, Control Center, init container, Postgres) | `manifests/*.yaml` |
| Flink SQL image | `flink-sql/compute-pool.json` |
| Check configured against running | `scripts/cfctl versions` |

## Current versions (all latest on 2026-12-09)

CP 8.4.1 (no 8.5 exists), Control Center next-gen 2.7.1, CFK 3.4.1 (chart 0.2038.24), CMF 2.5.1, Flink operator 1.16.1-cp2 (chart 1.161.2), `cp-flink-sql` 2.3-cmf2.5-cp2, Postgres 18. Optional: the `basic-example` test job still uses `cp-flink` 2.0.2; 2.3.0-cp2 exists (untested). Datagen 0.7.4 and Debezium 3.2.6-4 could not be checked on Confluent Hub (the page did not render).

## Upgrade order (C: co-upgrade-overview)

1. CFK operator
2. KRaft controllers, then brokers, then the metadata version
3. Schema Registry, Connect and the other components
4. Control Center last
5. Flink side separately: Flink operator, then CMF (they must match: CMF 2.5.x needs operator 1.16.x)

Do not change an image and a configuration in the same step (C). Check for under-replicated partitions first (`cfctl health`).

## CFK operator (C: co-upgrade-cfk)

1. Block reconcile: `kubectl confluent block-reconcile --namespace confluent` (or annotate every CR `platform.confluent.io/block-reconcile=true`).
2. `helm repo update`, then pull the new chart.
3. CRDs: from CFK 3.4.0 the operator upgrades its own CRDs (`manageCRDs`, live value is `true`, checked on the cluster). It never deletes or downgrades them. On a restricted RBAC setup apply them yourself: `kubectl apply --server-side -f crds/` (add `--force-conflicts` on a conflict). Event `CRDManagementForbidden` means the operator lacks the cluster RBAC.
4. Change `CFK_CHART` in `versions.env`, then `STEP=operator bash scripts/install.sh` (it runs `helm upgrade --install`).
5. While reconcile is still blocked, set `spec.image.init` to the new init-container tag on every CR. Mandatory: the new exec liveness probe fails otherwise.
6. `kubectl confluent enable-reconcile`, then `cfctl health`.
7. CFK 3.4.0 caps the default JVM heap (brokers 50% of the memory request, controllers 80%). That causes one rolling restart unless `configOverrides.jvm` is set. The manifests set it.
8. The exact init tag for 3.4.1 is the same as the CFK version (verified on Docker Hub: `confluent-init-container:3.4.1` exists).

## Confluent Platform components (C: co-upgrade-cp)

1. Edit `spec.image.application` and `spec.image.init` in the CRs, `oc apply`. The StatefulSet rolls the pods.
2. KRaft first, then Kafka. Check `oc rollout status statefulset/kraftcontroller`, then `statefulset/kafka`.
3. Metadata version after all brokers run the new version: `kafka-features --bootstrap-server kafka:9071 upgrade --metadata <x.y>` (not `--release-version`). The value for CP 8.4 is U: look it up on the upgrade page.
4. Control Center: set the application, `cp-enterprise-prometheus` and `cp-enterprise-alertmanager` tags to the C3 version (it differs from the CP version). A direct 2.2 to 2.7 step has no dedicated doc page (U); we did it and Control Center came up healthy.
5. CP 8.x checks: remove `message.format.version`-style overrides, Log4j2 only. CP 8.0 needed `JmxReporter` in `metric.reporters`; whether 8.4 still does is U.

## Flink operator and CMF (C: platform/current/flink/installation/upgrade-cmf)

1. Scale the CMF deployment to 0 and wait for the pod to go.
2. `helm uninstall cp-flink-kubernetes-operator`.
3. cert-manager must be present, and its webhook Available.
4. Install the new operator (`STEP=flink bash scripts/install.sh` also applies the operator CRDs: Helm never upgrades chart CRDs, the Apache upgrade docs say to replace them first).
5. `helm upgrade --install cmf` with the new version.
6. Downgrades are unsupported. Test on a non-prod cluster first.
7. CMF stores its data in SQLite on a 10Gi volume by default: `helm uninstall` of CMF with the file DB loses it. For production use an external Postgres (`jdbc`) and back it up first. For the trial this does not matter, everything is rebuilt.
8. After the upgrade, take a new savepoint for statements that use `startFromSavepoint`. A new `cp-flink-sql` image needs the compute pool recreated, which stops running statements (`flink-sql-setup.sh` recreates it).

## 30-day rebuild

`cfctl rebuild-if-expired --yes` (or `cfctl recreate all --yes`) deletes and recreates everything: Helm releases, namespace, CRs, Postgres (data is not kept). CRDs stay unless `--crds` is passed. Nothing carries over except `versions.env`, `manifests/` and `flink-sql/`. The trial date is in the git-ignored `env/.trial` only: a rebuild from another laptop starts at "no date recorded".

## What stays imperative, and why

- CMF environment, Kafka catalog, database, compute pool and statements: created through the CMF REST API by `scripts/flink-sql-setup.sh`. CFK 3.3+ has preview CRs for these (`FlinkKafkaCatalog`, `FlinkComputePool`, `FlinkStatement`, ...) but they need `enableFlinkSQL=true` and CMF `encryption.enabled=true` (we run false). Revisit when they leave preview.
- Postgres, its setup job and the data generator are plain manifests (demo source). A production source would be a managed or operator-run database (for example CloudNativePG).

## Known gaps (not done yet)

- No license key: components run on the 30-day trial. Production: `--set licenseKey=` on the CFK chart and `spec.license` in the CRs (C: co-license).
- Connect downloads its plugins from Confluent Hub at every pod start (15+ minutes). A pre-built image is the production way.
- Connect plugin options (C: co-configure-connect). Custom image `FROM cp-server-connect` with plugins baked in, pinned by digest, is the way to remove the download; a `url` plugin needs a sha512 checksum. `plugin.discovery=service_load` (KIP-898) skips the slow classpath scan but only works for plugins with ServiceLoader manifests (U: test with the default `HYBRID_WARN` first).
- Debezium 3.2.6-4 is old: Debezium 3.7.1.Final is the latest upstream (tested against PostgreSQL 14 to 18). U: whether Confluent Hub has a 3.7.x build, check with `confluent-hub install debezium/debezium-connector-postgresql:latest` before bumping. Datagen 0.7.4: latest unconfirmed.
- Iceberg sink 1.12.0 has no prebuilt zip (U, Maven paths returned 404): build from the `apache-iceberg-1.12.0` tag with gradle (Hive client needs `hiveDistZip`) in a multi-stage image build (OpenShift BuildConfig or Shipwright, U) and use it as the Connect image. The sink is append-only; use Flink SQL for upserts.
- Flink output topics are created by the `CREATE TABLE` statements with `DISTRIBUTED INTO 3 BUCKETS` and `kafka.replication-factor=3`. They must NOT be pre-created as `KafkaTopic` resources: a topic without an Avro schema makes Flink read it as raw key/val bytes and the INSERT fails with a column mismatch. They are therefore not declarative in CFK (`fix-topic-replication.sh` is gone).
- Routes are created by script (`oc create route`), the `confluent-registry` pull secret the operator looks for does not exist (harmless warning), and install waits use sleep loops.
- Docker Hub anonymous pulls are rate limited: mirror the images to your own registry for production.
- TLS, authentication, RBAC and the storage class cannot be added to a running CFK cluster (C): decide before the first production deploy.
