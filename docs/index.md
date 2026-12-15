# Confluent Platform on OpenShift

This repository installs a complete streaming demo on an OpenShift cluster: **Kafka** to carry events, **Schema Registry**
for their formats, **Kafka Connect with Debezium** to copy every database change into Kafka, **Flink SQL** to clean the data
and build numbers from it, and **Control Center** to watch it all. A data generator keeps fake insurance customers flowing,
so there is always something to see.

It is a lab, not production: one namespace (`confluent`), small pods, one password for everything. But it is built the way
real installs are: three brokers, three controllers, the Confluent for Kubernetes operator, everything described in files
you can read.

You do not need to know Confluent to start. The next pages take you from an empty cluster to a running demo.

## The flow in one picture

--8<-- "docs/snippets/overview-flow.html"

Bronze means the data as it arrives, silver means checked and cleaned, gold means ready-made numbers. Every step and every
SQL statement is on the [Data lineage](lineage.md) page.

## Your path through this site

1. [What you need](requirements.md): the cluster, the tools and the one setting file.
2. [Start in 5 steps](start.md): from cloning to the web pages, about 30 minutes.
3. [Check that it works](verify.md): what to open and what you should see.
4. Then the deeper pages: [install in detail](install.md), [the demos](lineage.md), [operations](notes.md).

!!! tip "Solution guide"
    How Kafka, Debezium, Schema Registry and Flink work together, with diagrams: [open the solution guide](explainer.html).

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

## What gets installed

For the curious: every part, its version and who manages it. You don't need this to get started.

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

The trial layout uses 3 KRaft controllers, 3 brokers, 2 Schema Registry replicas and 2 Connect workers. Kafka defaults to replication factor 3 and minimum ISR 2. See [sizing](SIZING.md).

Images come from Docker Hub (anonymous pull limit: 100 per 6 hours per IP). cert-manager must already exist on the cluster (the Flink operator needs its CRDs); it is not installed here.

New CMF installations encrypt the metadata database using the `cmf-encryption-key` Secret. Existing unencrypted installations require a separate migration before switching modes. Chart versions are pinned in `versions.env`; the full lifecycle (CFK, Flink operator, CMF, CRDs) is in [docs/UPGRADE.md](UPGRADE.md) and sizing in [docs/SIZING.md](SIZING.md).
