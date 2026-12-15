# Check that it works

Go through these in order. Each one takes a minute and tells you something different. Get the addresses with
`bash scripts/ui-access.sh`.

!!! note "About the screenshots"
    The web pages look the same on OpenShift and on Docker, so the screenshots were taken with the
    [Docker variant](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/). On OpenShift you will see
    **3** brokers and **replication factor 3** where the pictures show 1, and **3** connectors instead of 1 (the retail
    demo adds two).

## 1. The terminal: is every part running?

```bash
scripts/cfctl health
```

This checks the pods, the Confluent resources, the connectors, the topics and the Flink statements, and prints one line
per check. **0 FAIL** is what counts. A few WARN lines on a lab cluster are normal; each one says why.

For a short overview of what is installed:

```bash
scripts/cfctl status
```

## 2. Control Center: the Confluent console

Open the `controlcenter` address and log in with `admin` / `confluent`.

![Control Center, Connect clusters: connect-default with 1 running connector, 0 degraded, 0 failed](assets/screenshots/c3-connect.png)

**What to look at:** *Cluster overview* shows the brokers as healthy. Under *Connect* the connectors are **running**, none
*failed*. Click the connect cluster to see them: `cfk-connect-retail-datagen`, `cfk-connect-retail-postgres` and
`cfk-connect-insurance-postgres`. Under *Topics* the message counts grow while the generators run.

## 3. Kafbat UI: what is inside the topics

Open the `kafka-ui` address and log in with `admin` / `confluent`. Go to *Topics* and type `insurance` in the search box.

![Kafbat UI, topics filtered by "insurance": bronze, silver and gold topics with message counts](assets/screenshots/kafbat-topics.png)

**What this proves:** all three layers have data. *bronze* is written by Debezium and the generator, *silver* and *gold*
by Flink. Click a topic, then *Messages*, to read single customers; Kafbat decodes the Avro with the schema from Schema
Registry. Under *Schema Registry* you find one subject per topic.

## 4. The insurance generator: the whole chain at a glance

Open the `insurance-datagen` address.

![Generator Connections page: 5 ready, the data flow picture with PostgreSQL, Debezium, Kafka, Schema Registry and Flink SQL ready](assets/screenshots/generator-connections.png)

**Connections** checks every service in four steps (*configured → reachable → authenticated → ready*). **Flink SQL** is
green as well: on OpenShift the generator reads the statements from Confluent Manager for Flink (`CMF_URL`), on Docker
the job from open source Flink (`FLINK_REST_URL`). The picture is from the Docker variant; on OpenShift the card lists the
statements instead of the one job.

**Analytics** reads the silver and gold topics that Flink fills:

![Streaming Analytics: thousands of clean customers, charts by age, income and marital status, the newest silver records](assets/screenshots/generator-analytics-full.png)

**Validate pipeline** (switch to *Expert* at the top) runs the deep check, from `wal_level` in PostgreSQL to the Flink
statements. From a terminal:

```bash
bash datagen/insurance/scripts/validate.sh
```

How to read the generator's pages, step by step, is in the
[generator's documentation](https://aseelert.github.io/ibmas-datagen-insurance/verify/).

## 5. Flink: are the SQL statements running?

```bash
scripts/cfctl health --component flink
```

Or open the `cmf` address. Every statement should be `RUNNING`. Which statement reads and writes which topic is on the
[Data lineage](lineage.md) page.

## Something is not right?

| You see | Usually means | Do this |
|---|---|---|
| Pods stay `Pending` | not enough CPU or memory, or fewer than 3 workers | `oc describe pod <name> -n confluent` shows the reason. See [What you need](requirements.md) |
| `ImagePullBackOff` | the Docker Hub pull limit was hit | wait a few hours, or give the cluster a Docker Hub login (a pull secret) |
| Connect takes long to start | it downloads its plugins at every start | normal: about 9 minutes |
| A Flink statement is not `RUNNING` | it waits for its input topic or for a free node | retail statements: `scripts/cfctl create flinksql`; insurance statements: `scripts/cfctl create insurance` (or `STEP=flink bash datagen/insurance/scripts/deploy.sh`). Both only add what is missing |
| The `*.apps` addresses do not open | your DNS does not know the cluster's names | see [Install in detail](install.md#urls) |

More in the [Runbook](RUNBOOK.md).
