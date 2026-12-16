# ibmas-confluent-openshift

Documentation: **https://aseelert.github.io/ibmas-confluent-openshift/**

## Related repositories

| Repository | What it is |
|---|---|
| ibmas-confluent-openshift (this one) | Confluent Platform on OpenShift: CFK, CMF and Flink SQL, Debezium CDC, retail and insurance demos |
| [ibmas-confluent-docker-all-in-one](https://github.com/aseelert/ibmas-confluent-docker-all-in-one) ([docs](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/)) | The same demo on a laptop with Docker Compose (OrbStack, Docker Desktop, Linux), based on Confluent's cp-all-in-one |
| [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance) ([docs](https://aseelert.github.io/ibmas-datagen-insurance/)) | The insurance data generator that feeds both: code, tests and image build. Published on Docker Hub as [`aseelert/insurance-data-generator`](https://hub.docker.com/r/aseelert/insurance-data-generator) |

**Test data:** the insurance data for this platform comes from the generator image on Docker Hub; nothing is built here.
`datagen/insurance/` only deploys it (manifests, Debezium connector, Flink SQL). To change the generator or build your own
image, use [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance) and its
[build guide](https://aseelert.github.io/ibmas-datagen-insurance/build/).

## Overview

Small demo install of **Confluent Platform (KRaft)**, **Kafka Connect with the Datagen connector**, **Control Center** and **Flink (Confluent Manager for Apache Flink)** on OpenShift, in its own namespace `confluent`. Built on 2026-12-08 on OpenShift 4.20 with NFS storage (`managed-nfs-storage`), for a lab with little capacity.

Everything is declarative: the Confluent for Kubernetes (CFK) operator watches custom resources (`KRaftController`, `Kafka`, `SchemaRegistry`, `ControlCenter`, `Connect`, `Connector`, `KafkaTopic`) and creates the pods. To change something, edit a manifest and `oc apply` it.

<!-- settings:start (written by scripts/settings-doc.py, do not edit by hand) -->
## Your settings

Everything you can change sits in three files and a few switches. **Only the first file needs your input**, and there only
one way to reach the cluster. Every other value has a default that works.

| File | What it holds | Do you have to edit it? |
|---|---|---|
| `env/cluster.env` | how the scripts reach your cluster, the lab password, the bastion | **yes**: one access mode, unless `oc` is already logged in |
| `versions.env` | the versions of the three Helm charts | no, only for an upgrade |
| `datagen/insurance/openshift/datagen.yaml` | the settings of the insurance data generator | no, only to change the insurance demo |

### env/cluster.env: access and password

Copy the example once. Your copy is ignored by git, so a token or password in it is never committed.

```bash
cp env/cluster.env.example env/cluster.env
```

This is the whole file, with every setting the scripts know. A line that starts with `#` is switched off: remove the `#`
in front of `export` to use it.

```bash title="env/cluster.env.example"
# Copy to env/cluster.env (ignored by git) and fill in ONE access mode.
# Never commit the real file. Every script reads it by itself (scripts/connect.sh).
# A line that starts with # is switched off: remove the # to use it.
# What each setting changes: docs/requirements.md, section "Your settings".

# ---- 1. Access: how the scripts reach your cluster (pick ONE mode) ------------------
# Mode A: `oc` is already logged in on this machine (for example on the bastion).
#         Set nothing.

# Mode B: a kubeconfig file on this machine
# export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig

# Mode C: the address of the cluster API, with a token (preferred) ...
# export OCP_API=https://api.my-cluster.example.com:6443
# export OCP_TOKEN=       # web console, user menu, "Copy login command"
# ... or with a user and a password (used only while OCP_TOKEN is empty)
# export OCP_USER=kubeadmin
# export OCP_PASSWORD=    # or once per shell: read -rs OCP_PASSWORD; export OCP_PASSWORD

# ---- 2. Lab password (optional) ------------------------------------------------------
# One password for every account the install creates (Kafka users, Control Center,
# Kafka UI, PostgreSQL, truststore). Set it BEFORE the first install: an existing
# Secret is never overwritten.
# export STACK_PASSWORD=confluent

# ---- 3. Run on a bastion over SSH (optional, scripts/on-bastion.sh) ------------------
# export BASTION=user@bastion.example.com
# export BASTION_DIR=confluent-openshift   # folder in the home directory of the bastion
# export SSHPASS=                          # for `sshpass -e`; an SSH key is better
```

| Setting | Required? | Default | What it changes |
|---|---|---|---|
| `KUBECONFIG` | one access mode | not set | Path to a kubeconfig file. `oc` uses it for every command. When that file is logged in to the cluster, nothing else is needed. |
| `OCP_API` | with a token or password | not set | Address of the cluster API. The scripts log in there when `oc` is not logged in, or is logged in somewhere else. They stop when the active cluster is not this address, so nothing is installed into the wrong cluster. |
| `OCP_TOKEN` | with `OCP_API` | empty | Login token from the web console (user menu, *Copy login command*). Preferred, used first. A token runs out, usually after 24 hours; then the scripts stop with "oc is not logged in" and you paste a new one. |
| `OCP_USER` | without a token | not set | User for the login with a password, for example `kubeadmin`. `OCP_USERNAME` is read as the same setting. |
| `OCP_PASSWORD` | with `OCP_USER` | empty | Password of that user. Read only while `OCP_TOKEN` is empty. Leave it out of the file and type it once per shell if you prefer: `read -rs OCP_PASSWORD; export OCP_PASSWORD`. |
| `STACK_PASSWORD` | optional | `confluent` | The one password of every account the install creates: the Kafka users, Control Center, Kafka UI, the PostgreSQL roles and the truststore. It is read only when a Secret is created, so **set it before the first install**. On a running cluster a new value changes nothing (see [Passwords](docs/PASSWORDS.md) to rotate). |
| `BASTION` | for the bastion | not set | SSH target `user@host`. `scripts/on-bastion.sh` copies the repository there and runs the script inside tmux, so a lost connection does not stop the install. `env/cluster.env` is not copied: on the bastion `oc` must be logged in. |
| `BASTION_DIR` | optional | `confluent-openshift` | Folder in the home directory of the bastion that receives the copy. |
| `SSHPASS` | optional | empty | SSH password for the bastion, used through `sshpass -e` (which must be installed). Without it SSH uses your key, which is the better way. |

How the scripts pick the access, in this order:

1. `oc` is already logged in to the right cluster: nothing is read (mode A, or mode B through `KUBECONFIG`).
2. `OCP_API` and `OCP_TOKEN` are set: login with the token.
3. `OCP_API`, `OCP_USER` and `OCP_PASSWORD` are set: login with the password.
4. None of these: the script stops with "oc is not logged in" and changes nothing.

The login does not check the certificate of the API (`--insecure-skip-tls-verify`), which is usual for a lab cluster with
its own certificate. If the file `secrets/credentials.env` exists, it is read first and may hold `OCP_USERNAME` and
`OCP_PASSWORD`; a value in `env/cluster.env` wins.

### versions.env: chart versions

Already filled in, with exact versions, so a rebuild gives the same result. Change a value only for an upgrade, and read
[Lifecycle and upgrade](docs/UPGRADE.md) first: the three charts depend on each other.

```bash title="versions.env"
CFK_CHART=0.2038.24
FLINK_OP=1.161.2
CMF=2.5.1
```

| Setting | Required? | Now | What it changes |
|---|---|---|---|
| `CFK_CHART` | yes, already set | `0.2038.24` | Helm chart of **Confluent for Kubernetes**, the operator that creates Kafka, Schema Registry, Connect and Control Center. A new value upgrades the operator at the next `STEP=operator bash scripts/install.sh`. It must support the platform version in `manifests/` and your OpenShift version. |
| `FLINK_OP` | yes, already set | `1.161.2` | Helm chart of the **Confluent Flink Kubernetes Operator**, which starts the Flink clusters. It must match the `CMF` version. |
| `CMF` | yes, already set | `2.5.1` | Helm chart of **Confluent Manager for Apache Flink**, which runs the SQL statements. Changing it means an upgrade of CMF with its own steps. |

`scripts/cfctl versions` compares these values with what runs in the cluster. The image versions are not here: they are in
the files under `manifests/` and in `flink-sql/compute-pool.json`.

### Switches in front of a command

These are not in a file. Write one in front of a command and it counts for that run only:

```bash
STEP=platform bash scripts/install.sh
```

| Switch | Default | What it changes |
|---|---|---|
| `STEP` | `all` | Used by `scripts/install.sh`, `scripts/on-bastion.sh`. Run one part of the install instead of all: `operator`, `prep`, `platform`, `postgres`, `connect`, `cdc`, `kafkaui`, `flink`, `monitoring`, `routes`, `flinksql`. Every part can be run again. The generator has its own: `STEP=secret`, `topics`, `app`, `connector` or `flink` in front of `datagen/insurance/scripts/deploy.sh`. |
| `SERIAL` | `0` | Used by `scripts/cfctl create all`. `1` creates the parts one after the other instead of side by side. Slower, but the log reads top to bottom. |
| `FORCE` | `0` | Used by `scripts/cfctl delete`. `1` removes the finalizers of resources that hang while being deleted. The deletion then finishes, but anything those resources created outside the cluster is not cleaned up. Use it only when a delete is stuck. |
| `TRIAL_DAYS` | `30` | Used by `scripts/cfctl trial`, `rebuild-if-expired`. Length of the Confluent trial the countdown uses. When it is over, `cfctl rebuild-if-expired` builds everything new. |
| `HEALTH_RESTART_WARN` | `3` | Used by `scripts/cfctl health`. A pod with more restarts than this is reported as a warning. |
| `HEALTH_LAG_MB` | `100` | Used by `scripts/cfctl health`. Megabytes the Debezium replication slot may be behind before the check warns. |
| `HEALTH_FRESH_WAIT` | `60` | Used by `scripts/cfctl health`. Seconds the freshness check waits for new records in its topics. |
| `HEALTH_FRESH_TOPICS` | the retail topics | Used by `scripts/cfctl health`. The topics the freshness check watches, separated by spaces. Without it: `retail.bronze.orders` and `retail.silver.orders_flat`. |
| `HEALTH_CMF_ENVS` | all | Used by `scripts/cfctl health`. The Flink environments whose statements are checked. |
| `FLINK_ENVIRONMENT` | `retail-demo` | Used by `scripts/flink-sql.sh`. Flink environment a single SQL file is sent to. |
| `FLINK_CATALOG` | `retail-catalog` | Used by `scripts/flink-sql.sh`. Catalog that statement uses. |
| `FLINK_DATABASE` | `retail` | Used by `scripts/flink-sql.sh`. Database that statement uses. |
| `NS` | `confluent` | Used by `scripts/kafka-admin.sh`, `state-snapshot.sh`, `unstick-namespace.sh`. Namespace these three helpers look at. The install itself always uses `confluent`. |
| `NO_COLOR` | not set | Used by every script. Any value prints plain text without colours, for a log file. |

`scripts/cfctl` has three flags of its own: `--dry-run` prints what it would do and changes nothing, `--yes` answers its
questions with yes, and `--crds` makes `delete all` also remove the cluster-wide definitions of the operators.

### The insurance generator: ConfigMap datagen-config

Needed only for the insurance demo, which `scripts/cfctl create all` installs too. **You do not have to change anything**:
the values fit the platform this repository installs. They are the `data` part of the ConfigMap `datagen-config` in
`datagen/insurance/openshift/datagen.yaml`, here without the comments the file has:

```yaml title="datagen/insurance/openshift/datagen.yaml (ConfigMap datagen-config)"
POSTGRES_ENABLED: "true"
POSTGRES_HOST: postgres.confluent.svc.cluster.local
POSTGRES_PORT: "5432"
POSTGRES_DB: insurance
POSTGRES_USER: datagen
POSTGRES_SCHEMA: insurance
POSTGRES_SSLMODE: disable
OPENSHIFT_CONSOLE_URL: https://console-openshift-console.apps.example.com
KAFKA_ENABLED: "true"
KAFKA_BOOTSTRAP_SERVERS: kafka.confluent.svc.cluster.local:9071
KAFKA_SASL_CREDENTIALS_FILE: /etc/datagen-kafka/plain.txt
KAFKA_SECURITY_PROTOCOL: SASL_SSL
KAFKA_SSL_CA_LOCATION: /etc/datagen-ca/tls.crt
REQUESTS_CA_BUNDLE: /etc/datagen-ca/tls.crt
KAFKA_MESSAGE_FORMAT: avro
KAFKA_SCHEMA_REGISTRY_URL: https://schemaregistry.confluent.svc.cluster.local:8081
KAFKA_PARTITIONS: "3"
KAFKA_REPLICATION_FACTOR: "3"
KAFKA_MIN_ISR: "2"
CONNECT_URL: https://connect.confluent.svc.cluster.local:8083
CMF_URL: http://cmf-service.confluent.svc.cluster.local:80
CMF_ENVIRONMENT: insurance-demo
ORACLE_ENABLED: "false"
STREAM_SINKS: postgres
STREAM_CUSTOMERS: "5"
STREAM_UPDATES: "3"
STREAM_INTERVAL_SECONDS: "10"
STREAM_DURATION_SECONDS: "50"
STREAM_MAX_CUSTOMERS: "20000"
STREAM_LOCALE: en_US
STREAM_MISSING_EMAILS: "5"
STREAM_MALFORMED_EMAILS: "2"
STREAM_MISSING_MARITAL: "3"
STREAM_OUT_OF_RANGE_AGES: "1"
STREAM_SCHEMA_BREAKERS: "0.5"
MCP_WRITE: "true"
REALISTIC_DATA: "true"
```

| Setting | Change it? | Value here | What it changes |
|---|---|---|---|
| `POSTGRES_ENABLED` | no, fits this install | `true` | The generator writes customers and policies to PostgreSQL. With `false` this target is off and Debezium has nothing to read. |
| `POSTGRES_HOST` | no, fits this install | `postgres.confluent.svc.cluster.local` | Service name of the PostgreSQL that `scripts/install.sh` creates. |
| `POSTGRES_PORT` | no, fits this install | `5432` | Its port. |
| `POSTGRES_DB` | no, fits this install | `insurance` | Database the init Job creates for the insurance data. |
| `POSTGRES_USER` | no, fits this install | `datagen` | Role the generator writes with. Its password comes from the Secret `datagen-credentials`. |
| `POSTGRES_SCHEMA` | no, fits this install | `insurance` | Schema of the tables `customers` and `policies`. The Debezium connector reads this schema. |
| `POSTGRES_SSLMODE` | only for a TLS database | `disable` | `disable` because the PostgreSQL pod speaks plain text inside the cluster. Use `require` with a database that has TLS. |
| `OPENSHIFT_CONSOLE_URL` | optional | `https://console-openshift-console.apps.example.com` | Address of your OpenShift web console. With it the pod name in the top bar of the generator is a link to that pod. The example address leads nowhere; the generator works without it. |
| `KAFKA_ENABLED` | no, fits this install | `true` | The generator sends customers and policies straight to Kafka. With `false` only the path through PostgreSQL and Debezium is left. |
| `KAFKA_BOOTSTRAP_SERVERS` | no, fits this install | `kafka.confluent.svc.cluster.local:9071` | The internal listener of the Kafka brokers. |
| `KAFKA_SASL_CREDENTIALS_FILE` | no, fits this install | `/etc/datagen-kafka/plain.txt` | File with the Kafka login, mounted from the Secret `admin-kafka-cred`. |
| `KAFKA_SECURITY_PROTOCOL` | no, fits this install | `SASL_SSL` | `SASL_SSL`: the brokers want a login and TLS. Must match the listener. |
| `KAFKA_SSL_CA_LOCATION` | no, fits this install | `/etc/datagen-ca/tls.crt` | Certificate authority of the brokers, mounted from the Secret `ca-pair-sslcerts`. Without it the TLS connection is refused. |
| `REQUESTS_CA_BUNDLE` | no, fits this install | `/etc/datagen-ca/tls.crt` | The same certificate authority for the HTTPS calls to Schema Registry and Kafka Connect. |
| `KAFKA_MESSAGE_FORMAT` | optional | `avro` | `avro` sends with a schema from Schema Registry, which checks the shape of every message. `json` sends without a check. The Flink statements of this demo read Avro. |
| `KAFKA_SCHEMA_REGISTRY_URL` | no, fits this install | `https://schemaregistry.confluent.svc.cluster.local:8081` | Address of Schema Registry. Needed for `avro`. |
| `KAFKA_PARTITIONS` | optional | `3` | Partitions of a topic the generator creates. Existing topics keep theirs. |
| `KAFKA_REPLICATION_FACTOR` | optional | `3` | Copies of every partition for a topic the generator creates. Not more than the number of brokers (3). |
| `KAFKA_MIN_ISR` | optional | `2` | How many copies must confirm a write. With `2` of 3 one broker may be down. |
| `CONNECT_URL` | no, fits this install | `https://connect.confluent.svc.cluster.local:8083` | Address of Kafka Connect. The generator only reads the state of the Debezium connector there. |
| `CMF_URL` | no, fits this install | `http://cmf-service.confluent.svc.cluster.local:80` | Address of Confluent Manager for Apache Flink. The generator only reads the state of the SQL statements. |
| `CMF_ENVIRONMENT` | no, fits this install | `insurance-demo` | Flink environment whose statements it shows. |
| `ORACLE_ENABLED` | optional | `false` | `true` adds Oracle as a target. It also needs the `ORACLE_*` addresses and the passwords in the Secret `datagen-credentials`. |
| `STREAM_SINKS` | optional | `postgres` | Where the scheduled stream writes: `postgres`, `kafka`, `oracle`, separated by commas. |
| `STREAM_CUSTOMERS` | optional | `5` | New customers per round, each with one policy. |
| `STREAM_UPDATES` | optional | `3` | Existing rows changed per round in PostgreSQL. Each one is an update event of Debezium. |
| `STREAM_INTERVAL_SECONDS` | optional | `10` | Seconds between two rounds. |
| `STREAM_DURATION_SECONDS` | optional | `50` | How long one run of the CronJob keeps making rounds. It starts every minute, so stay below 60. |
| `STREAM_MAX_CUSTOMERS` | optional | `20000` | PostgreSQL keeps the newest customers up to this number; older ones are deleted, and Debezium sends a delete event for each. `0` keeps all. |
| `STREAM_LOCALE` | optional | `en_US` | Language of names, cities and values: `en_US` or `de`. |
| `STREAM_MISSING_EMAILS` | optional | `5` | Share of new customers without an e-mail address, in percent. |
| `STREAM_MALFORMED_EMAILS` | optional | `2` | Share with a malformed e-mail address. |
| `STREAM_MISSING_MARITAL` | optional | `3` | Share without a marital status. |
| `STREAM_OUT_OF_RANGE_AGES` | optional | `1` | Share with an age outside 18 to 90. |
| `STREAM_SCHEMA_BREAKERS` | optional | `0.5` | Share of Kafka customers sent with a text where the schema wants a number. Schema Registry refuses them: that is the demonstration. Only when `STREAM_SINKS` holds `kafka`. |
| `MCP_WRITE` | optional | `true` | `true` lets an AI assistant connected to `/mcp` start a round. `false` makes that interface read only. |
| `REALISTIC_DATA` | optional | `true` | `true` gives age, income, premium and claims realistic shapes. `false` uses evenly spread random values. |

After a change in the file, apply it and restart the pods:

```bash
STEP=app bash datagen/insurance/scripts/deploy.sh
```

Three things to know:

- **Passwords are not in this file.** They come from the Secrets `datagen-credentials` and `pg-credentials`, which the
  deploy script creates from `STACK_PASSWORD`.
- **The web page can change some values while it runs.** The `STREAM_*` values can be edited on the Live stream page,
  which writes them into this ConfigMap. Addresses saved on the Connections page are kept on the generator's volume and
  win over the ConfigMap until you press *Reset* there. `oc exec deploy/insurance-datagen -- python -m app.cli check-env`
  shows which values are in use and reports a misspelled name.
  The page has no login: add `ALLOW_UI_CONNECTIONS: "false"` to the ConfigMap to make it read only when the Route is
  reachable by people who should not change addresses.
- **The generator knows more settings** than this install sets (Oracle, Confluent Cloud, logging). All of them, with
  their defaults: [Configuration of the generator](https://aseelert.github.io/ibmas-datagen-insurance/configuration/).
<!-- settings:end -->

## What gets installed

These are the version pins for this checkout. Run `scripts/cfctl versions` to compare them with the current cluster.

| Service | Version | Image or chart | Managed by |
|---|---|---|---|
| Confluent for Kubernetes (CFK) operator | 3.4.1 | chart `confluent-for-kubernetes` 0.2038.24, image `confluentinc/confluent-operator:0.2038.24` | Helm |
| KRaft controller | Confluent Platform 8.4.1 | `confluentinc/cp-server:8.4.1` | CFK (`KRaftController`) |
| Kafka brokers | Confluent Platform 8.4.1 | `confluentinc/cp-server:8.4.1` | CFK (`Kafka`) |
| Schema Registry | 8.4.1 | `confluentinc/cp-schema-registry:8.4.1` | CFK (`SchemaRegistry`) |
| Control Center (next gen) | 2.7.1 | `cp-enterprise-control-center-next-gen:2.7.1`, `cp-enterprise-prometheus:2.7.1`, `cp-enterprise-alertmanager:2.7.1` | CFK (`ControlCenter`) |
| Kafka Connect | 8.4.1 | `confluentinc/cp-server-connect:8.4.1` | CFK (`Connect`) |
| Datagen connector | 0.7.4 | Confluent Hub `confluentinc/kafka-connect-datagen`, installed at pod start | CFK (`Connect` plugin, `Connector`) |
| Debezium PostgreSQL connector | 3.2.6-4 | Confluent Hub `debezium/debezium-connector-postgresql`, installed at pod start | CFK (`Connect` plugin, `Connector`) |
| CFK init container | 3.4.1 | `confluentinc/confluent-init-container:3.4.1` (all CFK pods) | CFK |
| Flink Kubernetes Operator | 1.16.1-cp2 | chart `flink-kubernetes-operator` 1.161.2, image `confluentinc/cp-flink-kubernetes-operator:1.16.1-cp2` | Helm |
| Confluent Manager for Apache Flink (CMF) | 2.5.1 | chart `confluent-manager-for-apache-flink` 2.5.1, image `confluentinc/cp-cmf:2.5.1` | Helm |
| Flink for the test job | 2.0.x | `confluentinc/cp-flink:2.0.2-cp5-java17` (unchanged; newer tags exist, e.g. `2.3.0-cp2-java17`, not tested) | CMF (`FlinkApplication`) |
| Flink for SQL statements | 2.3 | `confluentinc/cp-flink-sql:2.3-cmf2.5-cp2` | CMF (compute pool `retail-sql-pool`) |
| PostgreSQL | 18 | `quay.io/sclorg/postgresql-18-c9s:20261202` (tag exists on quay.io) | plain manifest |
| OpenShift / Kubernetes | 4.20.46 / 1.33.13 | CFK 3.4.1 supports OpenShift 4.15-4.22 | |
| Storage | | `managed-nfs-storage` | |

**Do we use CFK?** Yes. The CFK operator creates and manages the Confluent Platform parts (KRaft, Kafka, Schema Registry, Control Center, Connect, connectors, topics) from the custom resources in `manifests/`. Flink is not part of CFK: the Flink operator and CMF are installed with Helm, and CMF runs the Flink jobs and SQL statements through its REST API (`flink-sql/`). PostgreSQL and the generator are plain Kubernetes manifests. CFK is `namespaced=true`, so it only manages the project `confluent`.

The trial layout uses 3 KRaft controllers, 3 brokers, 2 Schema Registry replicas and 2 Connect workers. Kafka defaults to replication factor 3 and minimum ISR 2. See [sizing](docs/SIZING.md).

Images come from Docker Hub (anonymous pull limit: 100 per 6 hours per IP). cert-manager must already exist on the cluster (the Flink operator needs its CRDs); it is not installed here.

New CMF installations encrypt the metadata database using the `cmf-encryption-key` Secret. Existing unencrypted installations require a separate migration before switching modes. Chart versions are pinned in `versions.env`; the full lifecycle (CFK, Flink operator, CMF, CRDs) is in [docs/UPGRADE.md](docs/UPGRADE.md) and sizing in [docs/SIZING.md](docs/SIZING.md).

## Upgrade order and notes

Upgrade to CP 8.4.1 (the stack in the table above). Sources: docs.confluent.io versions and interoperability, CFK release notes, Docker Hub, `packages.confluent.io/helm`.

1. **Back up first**: `oc get -n confluent kraftcontroller,kafka,schemaregistry,controlcenter,connect,connectors.platform.confluent.io,kafkatopic -o yaml > backup.yaml`, plus copies of the PVC data if the data matters (NFS snapshot). Note the current Helm values (`helm get values`).
2. **CFK operator**: already the latest, 3.4.1 (chart 0.2038.24), which supports CP 7.6.x to 8.4.x. CFK 3.4.x updates its own CRDs at startup, no manual `kubectl apply` of CRDs. Upgrade the operator before any CP component: `STEP=operator scripts/install.sh`.
3. **KRaft controller** (`kubectl apply`, wait for `RUNNING`), then **Kafka**, **Schema Registry**, **Connect**, **Control Center**. CFK does the rolling restart per resource; wait for each phase to be `RUNNING` before the next. `STEP=platform scripts/install.sh` applies them in this order. Connect: the plugins are installed again at pod start (about 9 minutes).
4. **CMF and the Flink operator** are separate Helm releases and are already on the latest charts (CMF 2.5.1, operator chart 1.161.2). CMF 2.5.x supports CP 7.7.x to 8.4.x and Flink 1.18 to 2.3, so no change is needed for CP 8.4.1. The only change is the SQL image `cp-flink-sql:2.3-cmf2.5-cp2` in the compute pool: delete and recreate the compute pool (and its running statements), `STEP=flinksql scripts/install.sh`.
5. **Rolling concerns**: the manifests have 3 KRaft controllers and 3 brokers, replication factor 3 and `min.insync.replicas=2`. CFK restarts one pod at a time. The quorum keeps 2 of 3 controllers, and producers keep working with `acks=all` while one broker restarts (2 replicas stay in sync). A second broker down at the same time blocks producers; topics with replication 1 are unavailable while their broker restarts.
6. **Known upgrade notes (CFK 3.4.0)**: the default JVM heap is now capped (brokers 50% of `requests.memory`, controllers 80%, max 32 Gi); malformed heap entries in `configOverrides.jvm` (the release notes mention values like `---Xmx3G`) end up as invalid JVM options and the pods fail with `Unrecognized option`; check `configOverrides.jvm` if you set one (this repo sets none that were checked). Control Center 2.2.0 to 2.7.1 is a jump over several minors (2.7.x is the line for CP 8.4); the existing `configOverrides` were not re-tested and Control Center stores its data in its own PVC.
7. **Result of the upgrade on 2026-12-09 (historical: executed on this cluster when it still had 1 controller and 2 brokers; it has 3 and 3 now)**: the KRaft controller, both brokers, both Schema Registry replicas, Connect and Control Center run 8.4.1 / 2.7.1; 0 under-replicated partitions; the metadata version was raised with `kafka-features upgrade --metadata 4.4` (never `--release-version`) and reads `CP-8.4-IV2A`. Debezium 3.2.6-4 and Datagen 0.7.4 load in Connect 8.4.1; Debezium reads PostgreSQL 18.1; `retail-silver-orders-flat` and `retail-gold-sales-by-country` run on `cp-flink-sql:2.3-cmf2.5-cp2` with CMF 2.5.1. The Flink test job (`flink-test.sh`) was not retested with a newer cp-flink image.
8. **Connect takes about 9 minutes to become ready on 8.4.1** (8:39 measured) with the two plugins, because it scans every plugin directory (about 20 s each). The default liveness probe killed the worker during the scan (exit code 143, restart loop). `manifests/connect.yaml` sets `podTemplate.probe` (liveness `initialDelaySeconds: 1200`) so the first start completes, even on a slower node.
9. **A new PostgreSQL needs reset connector offsets.** The Debezium offset (LSN) lives in Connect's offsets topic and survives deleting the `Connector`. After replacing PostgreSQL the task fails with `...no longer available on the server`. Stop the connector, `DELETE /connectors/cfk-connect-retail-postgres/offsets`, then resume (Connect REST API, `PUT /stop`, `DELETE /offsets`, `PUT /resume`). `scripts/reset-cdc-demo.sh` does this first, then removes the retail topics, schemas, Flink statements and PostgreSQL source tables while preserving the shared volume.
10. **Use fully qualified resource names for CFK objects**: `connectors.platform.confluent.io` and `kafkatopics.platform.confluent.io`. `connector` and `kafkatopic` alone are ambiguous on a cluster that has other operators (the Dex `connectors.dex.coreos.com` also matches).

## Connect to the cluster

Every script starts with `source scripts/connect.sh`. It makes sure `oc` is logged in and stops with a clear message if not. Order it tries: existing `oc` login, then `KUBECONFIG`, then `OCP_API` with a token, then `OCP_API` with user and password. Put settings in `env/cluster.env` (copy from `env/cluster.env.example`; the file is git-ignored).

**A. On the bastion (what was used here)**: log in to the bastion with SSH, `oc` is already logged in (`kubeadmin` or a token). Clone the repo there and run the scripts inside tmux.

```bash
git clone https://github.com/aseelert/ibmas-confluent-openshift.git && cd ibmas-confluent-openshift
```

```bash
tmux new-session -A -s confluent
```

```bash
bash scripts/cfctl create all
```

**B. From your laptop with a kubeconfig**

```bash
export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig
```

```bash
bash scripts/cfctl create all
```

**C. From your laptop with the API URL and a token** (web console, user menu, "Copy login command")

```bash
export OCP_API=https://api.<cluster-domain>:6443
```

```bash
read -rs OCP_TOKEN; export OCP_TOKEN
```

```bash
bash scripts/cfctl create all
```

User and password work too: set `OCP_USER` and `OCP_PASSWORD` instead of `OCP_TOKEN`. Do not put the token or password in a file that is committed.

**D. Push from your laptop to the bastion over SSH** (`BASTION=user@host` in `env/cluster.env`). The script copies the repo (without `env/cluster.env` and `.git`) and runs the script on the bastion inside tmux, so a lost connection does not stop the install. Output is also written to `install.log` there.

```bash
scripts/on-bastion.sh scripts/cfctl create all
```

Modes B and C run `oc` and Helm on the laptop. Modes A and D run them on the bastion. The bastion upload selects project source files and excludes local credentials.

## Install

`scripts/cfctl create all` installs the whole demo: the platform, retail, and the insurance generator with its connector and Flink SQL. It is re-runnable (`helm upgrade --install`, `oc apply`). It calls `scripts/install.sh` for the platform parts and `datagen/insurance/scripts/deploy.sh` for the insurance part.

`scripts/install.sh` alone does **not** install the insurance generator. Use it when you only want one platform part. Run one part with `STEP`:

| STEP | Does |
|---|---|
| `operator` | namespace, CFK operator |
| `platform` | `manifests/confluent-platform.yaml` (KRaft, Kafka, Schema Registry, Control Center), waits for `RUNNING` |
| `connect` | `manifests/connect.yaml` (Connect, topic `retail.bronze.users_datagen`, Datagen connector). Takes about 9 minutes (8:39 measured): the plugins are installed at start and every plugin directory is scanned |
| `postgres` | Secret `pg-credentials` (password `confluent` by default, created by `scripts/pg-secret.sh`, see docs/PASSWORDS.md), PostgreSQL, setup job and data generator (`manifests/postgres.yaml`) |
| `cdc` | Debezium connector `cfk-connect-retail-postgres` and the topics `retail.bronze.customers`, `retail.bronze.orders` (`manifests/postgres-cdc.yaml`) |
| `flink` | Flink operator and CMF |
| `kafkaui` | Kafbat UI deployment, config map and service |
| `routes` | routes `controlcenter`, `kafka-ui` and `cmf` |
| `flinksql` | `scripts/flink-sql-setup.sh`: CMF environment `retail-demo`, Kafka catalog, Kafka database, compute pool, the two tables, topic replication 3, and the two streaming statements. Takes about 8 minutes on a fresh cluster. Skips what already exists |
| `all` | all of the above except the insurance generator (default). For that, use `cfctl create insurance` or `cfctl create all` |

```bash
STEP=connect bash scripts/install.sh
```

Check the platform and the connector:

```bash
oc get kraftcontroller,kafka,schemaregistry,controlcenter,connect,connectors.platform.confluent.io -n confluent
```

```bash
scripts/cfctl health --component connect
```

### cfctl

Deleting safely (order, finalizers, what to do when it stops): [docs/DELETE.md](docs/DELETE.md).

If the namespace ever hangs in `Terminating` (CFK resources keep finalizers that only the operator can run), `scripts/unstick-namespace.sh` shows the holders and `--fix` clears them; `cfctl delete all` avoids the hang by deleting everything in dependency order before it removes the operator, and stops with the reason if a resource cannot finish (`FORCE=1` strips the finalizers anyway).

`scripts/cfctl` wraps install, delete and rebuild, so a 30-day trial cluster can be rebuilt from scratch. `create` calls `install.sh` with `STEP`. Components: `operator platform postgres connect cdc kafkaui flink monitoring routes flinksql insurance` (or `all`).

| Command | Does |
|---|---|
| `cfctl create [component\|all]` | install (runs `install.sh`, and for `insurance` and `all` also `datagen/insurance/scripts/deploy.sh`) |
| `cfctl delete [component\|all]` | delete in reverse order, wait for finalizers, remove PVCs. `all` also removes the Helm releases and the namespace; `--crds` also removes the cluster-scoped CRDs |
| `cfctl recreate [component\|all]` | delete, then create. PostgreSQL data is not kept |
| `cfctl status`, `health`, `versions` | overview, checks, versions (`scripts/lib/status.sh`, `health.sh`) |
| `cfctl scale <kafka\|kraftcontroller\|schemaregistry\|connect\|postgres\|generator\|cmf> <n>` | change replicas |
| `cfctl login` | `oc login` from `env/cluster.env`, env vars or `--server --user --password-stdin` |
| `cfctl trial [start]` | days left of 30 (`env/.trial`, git-ignored) |
| `cfctl rebuild-if-expired --yes` | `recreate all` when the trial is over |

Flags: `--dry-run` prints the `oc`/`helm` commands, `--yes` skips the confirmation, `--namespace`. Example: `scripts/cfctl delete all --crds --dry-run`.

## URLs

The hosts are created by OpenShift. Read them from the routes:

```bash
oc get route -n confluent
```

Print the live URLs and available UI logins in your terminal with `bash scripts/ui-access.sh`.

* Control Center: route `controlcenter`, login `admin` / `confluent` (all passwords of this lab are `confluent`, see docs/PASSWORDS.md; `scripts/ui-access.sh` prints them)
* Kafbat UI: read-only topics, messages, schemas, connectors and consumer groups on route `kafka-ui`. Sign in as `admin` / `confluent` (key `ui-password` of the `kafka-ui-credentials` Secret).
* CMF web UI and REST API: route `cmf`
* Inside the cluster: Kafka `kafka.confluent.svc.cluster.local:9071` (SASL/PLAIN over TLS), Schema Registry `https://schemaregistry.confluent.svc.cluster.local:8081`, Connect `https://connect.confluent.svc.cluster.local:8083`

If the `*.apps` names do not resolve from your machine (private DNS), add them to `/etc/hosts` with the router IP. `scripts/flink-test.sh` does this automatically with `curl --resolve`.

## PostgreSQL change data capture (CDC)

```text
generator pod --INSERT/UPDATE/DELETE--> PostgreSQL (WAL, pgoutput) --Debezium--> Connect --Avro--> Kafka topics --> Schema Registry
```

The generator inserts an order every 2 seconds, moves orders through `NEW`, `PAID`, `SHIPPED`, adds a customer every 20 seconds and cancels and deletes some orders. Debezium reads the write-ahead log (logical replication slot `debezium_retail`, publication `dbz_retail`) and writes one event per change into `retail.bronze.customers` and `retail.bronze.orders`, with the schema registered in Schema Registry. The first start takes a snapshot of the existing rows.

Open Control Center or Kafbat, sign in, and select `retail.bronze.orders` to see Avro events. Each event has `before`, `after`, `source`, and `op` (`c` insert, `u` update, `d` delete, `r` snapshot). The generator continuously produces examples.

## Flink SQL on the CDC topics (split and enrich)

CMF runs Flink SQL against the Kafka topics, with table schemas read from Schema Registry. Setup objects (REST calls through the CMF route, `scripts/cmf-api.sh`):

| Object | File | Value |
|---|---|---|
| Kafka catalog `retail-catalog` | `flink-sql/catalog.json` | Schema Registry `https://schemaregistry.confluent.svc.cluster.local:8081` |
| Kafka database `retail` | `flink-sql/database.json` | brokers `kafka.confluent.svc.cluster.local:9071`, DDL allowed from environment `retail-demo` |
| Compute pool `retail-sql-pool` | `flink-sql/compute-pool.json` | dedicated, Flink 2.3, image `confluentinc/cp-flink-sql:2.3-cmf2.5-cp2`, checkpoint every 60 s, 1 task manager of 1 CPU and 1.5 Gi |
| Compute pool `insurance-sql-pool` | `datagen/insurance/flink-sql/compute-pool.json` | dedicated Flink 2.3 pool in `insurance-demo`, created by the insurance setup |

### Why two pools

Retail and insurance appear in separate CMF environments, `retail-demo` and `insurance-demo`, with one dedicated pool each. They can tune their Flink image, CPU, memory, and checkpoint interval independently. For example, insurance's policy join and data-quality aggregate can grow without requiring a pool change for retail orders and sales.

Both pools are dedicated. CMF starts a separate Flink application cluster for each streaming statement even when several statements use one dedicated pool. The second pool adds a configuration to maintain, with no idle session cluster. The environments still share OpenShift workers, Kafka brokers, Schema Registry, and the same underlying Kafka service account. If both domains use identical settings and a single upgrade schedule, one environment and one dedicated pool would give the same per-statement runtime isolation with less configuration. [Confluent compute pool documentation](https://docs.confluent.io/cp-flink/current/configure/compute-pools.html)

```bash
bash scripts/cmf-api.sh POST /catalogs/kafka flink-sql/catalog.json
```

```bash
bash scripts/cmf-api.sh POST /catalogs/kafka/retail-catalog/databases flink-sql/database.json
```

```bash
bash scripts/cmf-api.sh POST /environments/retail-demo/compute-pools flink-sql/compute-pool.json
```

`STEP=flinksql bash scripts/install.sh` creates the CMF resources in order and waits for the statements. The Debezium topics show up as tables `retail.bronze.orders` and `retail.bronze.customers` with `before`, `after`, `source`, `op`, and `ts_ms` columns. `scripts/flink-sql.sh <name> <file.sql>` submits a statement and exits with an error if it fails or times out.

| Statement | What it does | Output topic |
|---|---|---|
| `01-create-tables.sql` | creates the flat table (and its topic and Avro schema) | `retail.silver.orders_flat` |
| `02-orders-flat.sql` | **splits** the change events: unpacks `after`, drops deletes, adds `order_size` (SMALL, MEDIUM, LARGE) and `change_type` | `retail.silver.orders_flat` |
| `03-create-sales-by-country.sql` | creates an upsert table | `retail.gold.sales_by_country` |
| `04-sales-by-country.sql` | **enriches**: joins new orders with customers and counts orders and revenue per country | `retail.gold.sales_by_country` |

```bash
bash scripts/flink-sql.sh retail-silver-orders-flat flink-sql/statements/02-orders-flat.sql
```

`retail.gold.sales_by_country` counts every order **created** since the connector started (`op = 'c'`). It does not subtract deleted orders and does not include the 151 rows of the initial snapshot, so it is higher than `select count(*)` in Postgres (checked: 26,549 insert events, 1,763 deletes, 151 snapshot rows, 24,937 rows left). The statements use the default `TopicNameStrategy`, so the schemas are the subjects `retail.silver.orders_flat-value` and `retail.gold.sales_by_country-value`.

The `CREATE TABLE` statements create the two output topics with `DISTRIBUTED INTO 3 BUCKETS` and `kafka.replication-factor` 3 (do not pre-create them as `KafkaTopic` resources: Flink would then read them as raw bytes). Stop a statement with `scripts/flink-sql.sh --delete <name>`. A new statement takes about 3 to 4 minutes to reach `RUNNING`: CMF starts one Flink cluster (job manager and task manager) per statement, and the first pull of the SQL image takes about a minute. Each statement needs about 1.5 CPU and 2.5 Gi.

## Flink test job

```bash
bash scripts/flink-test.sh
```

Creates the CMF environment `retail-demo` in namespace `confluent` and the application `basic-example` (StateMachineExample, image `confluentinc/cp-flink:2.0.2-cp5-java17`). It runs without Kafka.

## Things worth knowing

* **Control Center and Connect.** Control Center only shows a Connect cluster that is listed under `dependencies.connect` in the `ControlCenter` resource (already in the manifest). Without it the Connect page says "No Connect Clusters Found". Changing it restarts the Control Center pod (about 3 minutes).
* **Replication factor 3 everywhere.** Brokers get `configOverrides.server` with replication factor 3 and `min.insync.replicas=2`. Every topic is a `KafkaTopic` resource with 3 replicas. `confluent.metrics.reporter.topic.replicas=2` is in the manifest but was not applied to the running brokers (applying it rolls them).
* **Schema Registry** restarts about 3 times on first start because it comes up before the broker. It settles by itself.
* **Control Center** logs `connection refused localhost:8080` because it looks for a Flink manager it is not linked to. Harmless.
* **CMF route.** It must use the port name `cmf-service-https` (service port 80 maps to pod port 8080), otherwise the router answers 503.
* **Connect memory.** Requests 500m CPU and 1.5 Gi, limit 2.5 Gi. Idle use was about 1.3 Gi.
* **Debezium needs a pre-created publication.** The `debezium` role is not the table owner, so Debezium cannot create the publication itself (`must be owner of table customers`). The setup job creates `dbz_retail` and the connector runs with `publication.autocreate.mode: disabled`.
* **Debezium needs `topic.creation.default.replication.factor` and `topic.creation.default.partitions`** even with topic creation off, otherwise the connector fails on start with "Missing required configuration".
* **Connect restarts take longer with two plugins** (about 5 minutes here): every plugin directory is scanned at about 12 seconds each.
* **Datagen** stops after 100000 records (`iterations`). Raise it or use `-1` for no limit.

## Getting the Avro schemas into a Schema Registry

The insurance generator's Avro schemas (`customer.avsc`, `policy.avsc`) are in `schemas/` of [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance/tree/main/schemas). The subjects `<topic>-value` are
registered with `python -m app.cli schemas register` (only the missing ones; existing subjects are never changed), with the button on the
Connections page, or by hand with `curl -X POST <registry>/subjects/<subject>/versions -H "Content-Type: application/vnd.schemaregistry.v1+json"`
and the body `{"schemaType":"AVRO","schema":"<escaped avsc>"}`. This works for Confluent Schema Registry (the CFK one in this repo), Karapace and
Apicurio (base path `/apis/ccompat/v7`). Copy-paste commands for each: [Avro schemas](https://aseelert.github.io/ibmas-datagen-insurance/schemas/).
Debezium and Flink register their own subjects (`<topic>-value`) when they first write; nothing to do for those.

## Remove

`scripts/uninstall.sh` removes the Helm releases, all Confluent resources and the project `confluent`. It **destroys the Kafka data** (NFS volumes are deleted with the namespace). The cluster-scoped CRDs stay. `scripts/recreate-platform.sh` deletes the platform resources and their volumes and applies the manifest again (needed when the controller count changes).

## Layout

```text
manifests/confluent-platform.yaml   KRaftController, Kafka, SchemaRegistry, ControlCenter
manifests/connect.yaml              Connect (Datagen + Debezium plugins), KafkaTopic retail.bronze.users_datagen, Connector cfk-connect-retail-datagen
manifests/postgres.yaml             PostgreSQL, setup job, data generator
manifests/postgres-cdc.yaml         Debezium connector postgres-cdc and its topics
scripts/pg-secret.sh                creates Secret pg-credentials (password confluent, see docs/PASSWORDS.md)
scripts/connect.sh                  source it: gets oc logged in (bastion, kubeconfig, token, password)
scripts/install.sh                  install by STEP
scripts/reset-cdc-demo.sh           reset the retail pipeline and source tables without deleting the shared PostgreSQL volume
scripts/on-bastion.sh               copy to the bastion and run in tmux
scripts/flink-test.sh               Flink example job through the CMF REST API
scripts/cmf-api.sh                  call the CMF REST API through the route
scripts/flink-sql.sh                submit a Flink SQL file as a CMF statement
scripts/flink-sql-setup.sh          the whole Flink SQL setup in order (STEP=flinksql)
flink-sql/                          catalog, database, compute pool JSON and the SQL statements

scripts/recreate-platform.sh        recreate the platform resources (data lost)
scripts/uninstall.sh                remove everything (data lost)
env/cluster.env.example             access settings template
datagen/insurance/                  insurance demo: deployment of the generator image, Debezium connector, Flink SQL
docs/                               documentation site (MkDocs), published to GitHub Pages
```

## Data generator

The insurance generator (Insurance Bublex) writes insurance test data into PostgreSQL, Kafka and Oracle, with UI, validation and an MCP server at `/mcp` so Claude can read and run the demo. It is built in [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance) and pulled from Docker Hub (`docker.io/aseelert/insurance-data-generator:2.0.2`). `datagen/insurance/` deploys it here, with its Debezium connector and Flink SQL: see [datagen/insurance/README.md](datagen/insurance/README.md).

## License

The files of this repository are under the [Apache License 2.0](LICENSE). The software it installs keeps its own licenses:
Confluent Platform, Confluent for Kubernetes and Confluent Manager for Apache Flink are under Confluent's licenses
(Control Center and other enterprise features need a Confluent license after the trial period), Debezium and Apache Flink
under the Apache License 2.0. Not affiliated with Confluent.
