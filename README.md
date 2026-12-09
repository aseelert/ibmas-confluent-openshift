# ibmas-openshift-confluent

Small demo install of **Confluent Platform (KRaft)**, **Kafka Connect with the Datagen connector**, **Control Center** and **Flink (Confluent Manager for Apache Flink)** on OpenShift, in its own namespace `confluent`. Built on 2026-12-08 on OpenShift 4.20 with NFS storage (`managed-nfs-storage`), for a lab with little capacity.

Everything is declarative: the Confluent for Kubernetes (CFK) operator watches custom resources (`KRaftController`, `Kafka`, `SchemaRegistry`, `ControlCenter`, `Connect`, `Connector`, `KafkaTopic`) and creates the pods. To change something, edit a manifest and `oc apply` it.

## What gets installed

Versions are what runs on the cluster (read from Helm and the pod images on 2026-12-09).

| Service | Version | Image or chart | Managed by |
|---|---|---|---|
| Confluent for Kubernetes (CFK) operator | 3.4.1 | chart `confluent-for-kubernetes` 0.2038.24, image `confluentinc/confluent-operator:0.2038.24` | Helm |
| KRaft controller | Confluent Platform 8.1.0 | `confluentinc/cp-server:8.1.0` | CFK (`KRaftController`) |
| Kafka brokers | Confluent Platform 8.1.0 | `confluentinc/cp-server:8.1.0` | CFK (`Kafka`) |
| Schema Registry | 8.1.0 | `confluentinc/cp-schema-registry:8.1.0` | CFK (`SchemaRegistry`) |
| Control Center (next gen) | 2.2.0 | `cp-enterprise-control-center-next-gen:2.2.0`, `cp-enterprise-prometheus:2.2.0`, `cp-enterprise-alertmanager:2.2.0` | CFK (`ControlCenter`) |
| Kafka Connect | 8.1.0 | `confluentinc/cp-server-connect:8.1.0` | CFK (`Connect`) |
| Datagen connector | 0.7.4 | Confluent Hub `confluentinc/kafka-connect-datagen`, installed at pod start | CFK (`Connect` plugin, `Connector`) |
| Debezium PostgreSQL connector | 3.2.6-4 | Confluent Hub `debezium/debezium-connector-postgresql`, installed at pod start | CFK (`Connect` plugin, `Connector`) |
| CFK init container | 3.4.1 | `confluentinc/confluent-init-container:3.4.1` (all CFK pods) | CFK |
| Flink Kubernetes Operator | 1.16.1-cp2 | chart `flink-kubernetes-operator` 1.161.2, image `confluentinc/cp-flink-kubernetes-operator:1.16.1-cp2` | Helm |
| Confluent Manager for Apache Flink (CMF) | 2.5.1 | chart `confluent-manager-for-apache-flink` 2.5.1, image `confluentinc/cp-cmf:2.5.1` | Helm |
| Flink for the test job | 2.0.x | `confluentinc/cp-flink:2.0.2-cp5-java17` | CMF (`FlinkApplication`) |
| Flink for SQL statements | 2.3 | `confluentinc/cp-flink-sql:2.3-cmf2.5-cp1` | CMF (compute pool `pool`) |
| PostgreSQL | 16.15 | `quay.io/sclorg/postgresql-16-c9s:latest` (tag not pinned) | plain manifest |
| OpenShift / Kubernetes | 4.20.46 / 1.33.13 | | |
| Storage | | `managed-nfs-storage` | |

**Do we use CFK?** Yes. The CFK operator creates and manages the Confluent Platform parts (KRaft, Kafka, Schema Registry, Control Center, Connect, connectors, topics) from the custom resources in `manifests/`. Flink is not part of CFK: the Flink operator and CMF are installed with Helm, and CMF runs the Flink jobs and SQL statements through its REST API (`flink-sql/`). PostgreSQL and the generator are plain Kubernetes manifests. CFK is `namespaced=true`, so it only manages the project `confluent`.

KRaft controller: 1 replica (the operator rejects 2; the next valid size is 3). Kafka: 2 brokers. Schema Registry: 2 replicas. Connect: 1 worker.

Images come from Docker Hub (anonymous pull limit: 100 per 6 hours per IP). cert-manager must already exist on the cluster (the Flink operator needs its CRDs); it is not installed here.

Two brokers survive the loss of one broker; the single KRaft controller does not. Confluent does not support this size for production.

## Connect to the cluster

Every script starts with `source scripts/connect.sh`. It makes sure `oc` is logged in and stops with a clear message if not. Order it tries: existing `oc` login, then `KUBECONFIG`, then `OCP_API` with a token, then `OCP_API` with user and password. Put settings in `env/cluster.env` (copy from `env/cluster.env.example`; the file is git-ignored).

**A. On the bastion (what was used here)**: log in to the bastion with SSH, `oc` is already logged in (`kubeadmin` or a token). Clone the repo there and run the scripts inside tmux.

```bash
git clone https://github.com/aseelert/ibmas-confluent-openshift.git && cd ibmas-openshift-confluent
```

```bash
tmux new-session -A -s confluent
```

```bash
bash scripts/install.sh
```

**B. From your laptop with a kubeconfig**

```bash
export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig
```

```bash
bash scripts/install.sh
```

**C. From your laptop with the API URL and a token** (web console, user menu, "Copy login command")

```bash
export OCP_API=https://api.<cluster-domain>:6443
```

```bash
read -rs OCP_TOKEN; export OCP_TOKEN
```

```bash
bash scripts/install.sh
```

User and password work too: set `OCP_USER` and `OCP_PASSWORD` instead of `OCP_TOKEN`. Do not put the token or password in a file that is committed.

**D. Push from your laptop to the bastion over SSH** (`BASTION=user@host` in `env/cluster.env`). The script copies the repo (without `env/cluster.env` and `.git`) and runs the script on the bastion inside tmux, so a lost connection does not stop the install. Output is also written to `install.log` there.

```bash
STEP=platform scripts/on-bastion.sh scripts/install.sh
```

The laptop needs `oc` and `helm` only for modes B and C. Mode A and D need them on the bastion.

## Install

`scripts/install.sh` is re-runnable (`helm upgrade --install`, `oc apply`). Run one part with `STEP`:

| STEP | Does |
|---|---|
| `operator` | namespace, CFK operator |
| `platform` | `manifests/confluent-platform.yaml` (KRaft, Kafka, Schema Registry, Control Center), waits for `RUNNING` |
| `connect` | `manifests/connect.yaml` (Connect, topic `datagen-users`, Datagen connector). Takes about 7 minutes: the plugin is installed at start and every plugin directory is scanned |
| `postgres` | Secret `pg-credentials` (random passwords, created by `scripts/pg-secret.sh`, never in git), PostgreSQL, setup job and data generator (`manifests/postgres.yaml`) |
| `cdc` | Debezium connector `postgres-cdc` and the topics `pg.public.customers`, `pg.public.orders` (`manifests/postgres-cdc.yaml`) |
| `flink` | Flink operator and CMF |
| `routes` | edge-TLS routes `controlcenter` and `cmf` |
| `flinksql` | `scripts/flink-sql-setup.sh`: CMF environment `env1`, Kafka catalog, Kafka database, compute pool, the two tables, topic replication 2, and the two streaming statements. Takes about 8 minutes on a fresh cluster. Skips what already exists |
| `all` | all of the above (default) |

```bash
STEP=connect bash scripts/install.sh
```

Check the platform and the connector:

```bash
oc get kraftcontroller,kafka,schemaregistry,controlcenter,connect,connector -n confluent
```

```bash
oc exec -n confluent connect-0 -c connect -- curl -s http://localhost:8083/connectors/datagen-users/status
```

## URLs

The hosts are created by OpenShift. Read them from the routes:

```bash
oc get route -n confluent
```

* Control Center: route `controlcenter` (no login configured in this demo)
* CMF web UI and REST API: route `cmf`
* Inside the cluster: Kafka `kafka.confluent.svc.cluster.local:9071` (plaintext), Schema Registry `http://schemaregistry.confluent.svc.cluster.local:8081`, Connect `http://connect.confluent.svc.cluster.local:8083`

If the `*.apps` names do not resolve from your machine (private DNS), add them to `/etc/hosts` with the router IP. `scripts/flink-test.sh` does this automatically with `curl --resolve`.

## PostgreSQL change data capture (CDC)

```text
generator pod --INSERT/UPDATE/DELETE--> PostgreSQL (WAL, pgoutput) --Debezium--> Connect --Avro--> Kafka topics --> Schema Registry
```

The generator inserts an order every 2 seconds, moves orders through `NEW`, `PAID`, `SHIPPED`, adds a customer every 20 seconds and cancels and deletes some orders. Debezium reads the write-ahead log (logical replication slot `debezium_demo`, publication `dbz_demo`) and writes one event per change into `pg.public.customers` and `pg.public.orders`, with the schema registered in Schema Registry. The first start takes a snapshot of the existing rows.

Look at the events (no password needed, Kafka is plaintext inside the cluster):

```bash
oc exec -n confluent schemaregistry-0 -c schemaregistry -- kafka-avro-console-consumer --bootstrap-server kafka.confluent.svc.cluster.local:9071 --property schema.registry.url=http://localhost:8081 --topic pg.public.orders --max-messages 5 --from-beginning 2>/dev/null
```

The consumer prints a harmless log4j permission error to stderr (hence `2>/dev/null`). Each event has `before`, `after`, `source` and `op` (`c` insert, `u` update, `d` delete, `r` snapshot). Or open Control Center, Topics, `pg.public.orders`, Messages. Change a row by hand to watch it arrive:

```bash
oc exec -n confluent deploy/postgres -- psql -U postgres -d demo -c "update orders set status='SHIPPED' where id=1"
```

## Flink SQL on the CDC topics (split and enrich)

CMF runs Flink SQL against the Kafka topics, with table schemas read from Schema Registry. Setup objects (REST calls through the CMF route, `scripts/cmf-api.sh`):

| Object | File | Value |
|---|---|---|
| Kafka catalog `kafka-cat` | `flink-sql/catalog.json` | Schema Registry `http://schemaregistry.confluent.svc.cluster.local:8081` |
| Kafka database `kafka-db` | `flink-sql/database.json` | brokers `kafka.confluent.svc.cluster.local:9071`, DDL allowed from environment `env1` |
| Compute pool `pool` | `flink-sql/compute-pool.json` | dedicated, Flink 2.3, image `confluentinc/cp-flink-sql:2.3-cmf2.5-cp1`, checkpoint every 10 s, 1 task manager of 1 CPU and 1.5 Gi |

```bash
bash scripts/cmf-api.sh POST /catalogs/kafka flink-sql/catalog.json
```

```bash
bash scripts/cmf-api.sh POST /catalogs/kafka/kafka-cat/databases flink-sql/database.json
```

```bash
bash scripts/cmf-api.sh POST /environments/env1/compute-pools flink-sql/compute-pool.json
```

`STEP=flinksql bash scripts/install.sh` does all of this in order and can be run again; the commands below are the manual way. The Debezium topics show up as tables `pg.public.orders` and `pg.public.customers` (columns `before`, `after`, `source`, `op`, `ts_ms`). `scripts/flink-sql.sh <name> <file.sql>` submits a statement and waits for its phase.

| Statement | What it does | Output topic |
|---|---|---|
| `01-create-tables.sql` | creates the flat table (and its topic and Avro schema) | `orders_flat` |
| `02-orders-flat.sql` | **splits** the change events: unpacks `after`, drops deletes, adds `order_size` (SMALL, MEDIUM, LARGE) and `change_type` | `orders_flat` |
| `03-create-sales-by-country.sql` | creates an upsert table | `sales_by_country` |
| `04-sales-by-country.sql` | **enriches**: joins new orders with customers and counts orders and revenue per country | `sales_by_country` |

```bash
bash scripts/flink-sql.sh orders-flat-job flink-sql/statements/02-orders-flat.sql
```

`sales_by_country` counts every order **created** since the connector started (`op = 'c'`). It does not subtract deleted orders and does not include the 151 rows of the initial snapshot, so it is higher than `select count(*)` in Postgres (checked: 26,549 insert events, 1,763 deletes, 151 snapshot rows, 24,937 rows left). The statements use the default `TopicNameStrategy`, so the schemas are the subjects `orders_flat-value` and `sales_by_country-value`.

A `CREATE TABLE` creates the Kafka topic with replication factor 1, because Flink does not know the cluster default. Raise it right after, before the job starts: `scripts/fix-topic-replication.sh orders_flat`. Stop a statement with `scripts/flink-sql.sh --delete <name>`. A new statement takes about 3 to 4 minutes to reach `RUNNING`: CMF starts one Flink cluster (job manager and task manager) per statement, and the first pull of the SQL image takes about a minute. Each statement needs about 1.5 CPU and 2.5 Gi.

## Flink test job

```bash
bash scripts/flink-test.sh
```

Creates the CMF environment `env1` in namespace `confluent` and the application `basic-example` (StateMachineExample, image `confluentinc/cp-flink:2.0.2-cp5-java17`). It runs without Kafka.

## Things worth knowing

* **Control Center and Connect.** Control Center only shows a Connect cluster that is listed under `dependencies.connect` in the `ControlCenter` resource (already in the manifest). Without it the Connect page says "No Connect Clusters Found". Changing it restarts the Control Center pod (about 3 minutes).
* **Replication factor 2 everywhere.** Brokers get `configOverrides.server` with replication factor 2 for the default, offsets, transactions, license, metadata and Schema Registry topics. Topics created before that override stayed at 1; `scripts/fix-topic-replication.sh <topic>...` raises them to 2. `confluent.metrics.reporter.topic.replicas=2` is in the manifest but was not applied to the running brokers (applying it rolls them).
* **Schema Registry** restarts about 3 times on first start because it comes up before the broker. It settles by itself.
* **Control Center** logs `connection refused localhost:8080` because it looks for a Flink manager it is not linked to. Harmless.
* **CMF route.** It must use the port name `cmf-service-https` (service port 80 maps to pod port 8080), otherwise the router answers 503.
* **Connect memory.** Requests 500m CPU and 1.5 Gi, limit 2.5 Gi. Idle use was about 1.3 Gi.
* **Debezium needs a pre-created publication.** The `debezium` role is not the table owner, so Debezium cannot create the publication itself (`must be owner of table customers`). The setup job creates `dbz_demo` and the connector runs with `publication.autocreate.mode: disabled`.
* **Debezium needs `topic.creation.default.replication.factor` and `topic.creation.default.partitions`** even with topic creation off, otherwise the connector fails on start with "Missing required configuration".
* **Connect restarts take longer with two plugins** (about 5 minutes here): every plugin directory is scanned at about 12 seconds each.
* **Datagen** stops after 100000 records (`iterations`). Raise it or use `-1` for no limit.

## Remove

`scripts/uninstall.sh` removes the Helm releases, all Confluent resources and the project `confluent`. It **destroys the Kafka data** (NFS volumes are deleted with the namespace). The cluster-scoped CRDs stay. `scripts/recreate-platform.sh` deletes the platform resources and their volumes and applies the manifest again (needed when the controller count changes).

## Layout

```text
manifests/confluent-platform.yaml   KRaftController, Kafka, SchemaRegistry, ControlCenter
manifests/connect.yaml              Connect (Datagen + Debezium plugins), KafkaTopic datagen-users, Connector datagen-users
manifests/postgres.yaml             PostgreSQL, setup job, data generator
manifests/postgres-cdc.yaml         Debezium connector postgres-cdc and its topics
scripts/pg-secret.sh                creates Secret pg-credentials with random passwords
scripts/connect.sh                  source it: gets oc logged in (bastion, kubeconfig, token, password)
scripts/install.sh                  install by STEP
scripts/on-bastion.sh               copy to the bastion and run in tmux
scripts/flink-test.sh               Flink example job through the CMF REST API
scripts/cmf-api.sh                  call the CMF REST API through the route
scripts/flink-sql.sh                submit a Flink SQL file as a CMF statement
scripts/flink-sql-setup.sh          the whole Flink SQL setup in order (STEP=flinksql)
flink-sql/                          catalog, database, compute pool JSON and the SQL statements
scripts/fix-topic-replication.sh    raise topics to replication factor 2
scripts/recreate-platform.sh        recreate the platform resources (data lost)
scripts/uninstall.sh                remove everything (data lost)
env/cluster.env.example             access settings template
```
