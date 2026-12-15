# Insurance demo on OpenShift

This folder deploys the insurance data generator (Insurance Bublex) on the platform of this repository and builds its streaming
pipeline: Debezium connector, input topics and the Flink SQL statements in CMF.

**The generator itself is not here.** Its code, tests and image build are in
[ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance)
([documentation](https://aseelert.github.io/ibmas-datagen-insurance/)). The deployment pulls the published image
[`docker.io/aseelert/insurance-data-generator:2.0.2`](https://hub.docker.com/r/aseelert/insurance-data-generator) (linux/amd64 and
linux/arm64). To run your own build, push it with `scripts/build.sh` of that repository and change the `image:` lines in
`datagen/insurance/openshift/datagen.yaml`.

The same generator also runs on a laptop with Docker Compose:
[ibmas-confluent-docker-all-in-one](https://github.com/aseelert/ibmas-confluent-docker-all-in-one).

--8<-- "docs/snippets/generator-deploy.html"

The web pages and the CronJob both start rounds. A round writes new customers and policies to PostgreSQL and, if switched
on, to Kafka. From there Debezium and Flink take over; every topic and statement is on the [Data lineage](lineage.md) page.

## Deploy

```bash
oc project confluent
datagen/insurance/scripts/deploy.sh            # secret, topics, app, connector, Flink (the image comes from Docker Hub)
datagen/insurance/scripts/validate.sh          # end-to-end check inside the cluster
```

`STEP=secret|topics|app|connector|flink|all` runs one part. `scripts/cfctl create insurance` runs the same steps.

### Check the generator's settings

The settings come from the ConfigMap `datagen-config` and the Secrets in `datagen/insurance/openshift/datagen.yaml`; every
setting the generator knows is listed, with OpenShift examples (`[ocp]`), in
[`.env.example`](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/.env.example) of the generator. A misspelled name
is ignored without a word, so check the running pod:

```bash
oc exec deploy/insurance-datagen -- python -m app.cli check-env
```

```text
OK    <n> known settings set in the environment
OK    no setting was changed on the Connections page (/app/output/connections.json does not exist): the environment is what runs
OK    no unknown settings, every value is valid
```

The ConfigMap gives the start values. A connection changed later on the generator's Connections page is stored in its volume
and wins over the ConfigMap until **Reset** on the page; `check-env` names such overrides. The service variables Kubernetes
adds to every pod (`KAFKA_SERVICE_HOST`, ...) are not reported.

* **2 replicas**: Deployment with pod anti-affinity and a PodDisruptionBudget. Job state lives as files on a shared
  ReadWriteMany PVC (`datagen-output`), so any replica can serve any job. The storage class must support RWX.
* **Every 10 seconds**: a CronJob cannot run more often than once per minute. The CronJob
  `insurance-datagen-stream` therefore starts every minute and runs `stream --loop`, which generates a round every
  `STREAM_INTERVAL_SECONDS` (10) for `STREAM_DURATION_SECONDS` (50 in the manifest), `concurrencyPolicy: Forbid`,
  `activeDeadlineSeconds: 58`. Each round inserts `STREAM_CUSTOMERS` new customers (+ policies) and applies
  `STREAM_UPDATES` updates so CDC shows `c` and `u` events. Sinks: `STREAM_SINKS` (default `postgres`).
* **Init Job** `insurance-datagen-init`: creates the roles (`datagen`, `debezium` with REPLICATION), the database `insurance`
  (own database in the shared PostgreSQL instance, retail uses `retail`), schema `insurance`, tables with `REPLICA IDENTITY FULL`,
  and the publication `dbz_insurance`.
* The container runs with an arbitrary UID (restricted-v2). Oracle uses python-oracledb thin mode, no Instant Client.
* **Image updates**: `imagePullPolicy: Always`. After a new push of the same tag, `STEP=app` restarts the web pods.

## Flink SQL in CMF

Select `insurance-demo` in CMF to find the insurance statements. The setup creates `insurance-sql-pool` and `insurance-catalog`
for that environment. The catalog points to the same Kafka brokers and Schema Registry used by retail. See
[why the demo uses two pools](pipeline.md#why-two-pools).

```bash
STEP=flink bash datagen/insurance/scripts/deploy.sh
datagen/insurance/scripts/flink-setup.sh --recreate --reset-outputs   # after a change of the SQL or the table layout
datagen/insurance/scripts/flink-setup.sh --kafka                      # also merge the direct Kafka feed (Avro)
```

Rules: `missingmail`, `wrongmail`, `missingmarital`, `outofrangeage` (18..90). The generator flags records itself; Flink
recomputes the rules from the CDC data (`21-violations`); only rows that pass all four rules reach silver.
`20-customers-merge` keeps the latest state of every customer that passes the four rules (upsert, silver topic), `21-violations`
writes the rejected ones, `22-policies-enriched` joins policies with customers, and `23-gold-kpis`, `24-gold-segments`,
`25-gold-minute` aggregate silver only. The current-state streams process PostgreSQL deletes; the violations topic remains an
append-only history. The statements use Flink 2.3 changelog conversion and Debezium's full before and after rows. Silver records
use the source row's `updated_at` as `changed_at` and carry `locale` (`en` or `de`).

## Controlling the scheduled stream from the UI (optional)

When the service account has the optional Role at the end of `datagen/insurance/openshift/datagen.yaml`, the Live stream page shows whether the
CronJob runs or is paused, its last five runs, a Pause / Resume button and a form for the `STREAM_*` values in the ConfigMap. A
saved change is used by the next CronJob run, within a minute; the web pods keep the values they started with until they restart.
Applying the manifest again resets the `STREAM_*` values to the ones in the file.

## Layout

| Path | Purpose |
|---|---|
| `datagen/insurance/openshift/datagen.yaml` | ConfigMap, ServiceAccount, PVC (RWX), Deployment (2 replicas), PDB, Service, Route, init Job, CronJob, optional Role and RoleBinding for the control of the scheduled stream |
| `datagen/insurance/openshift/connector.yaml` | Debezium connector `cfk-connect-insurance-postgres` + CDC topics |
| `datagen/insurance/openshift/flink-topics.yaml` | Direct Kafka input and canary topics; Flink SQL creates the typed outputs |
| `datagen/insurance/flink-sql/` | Silver and gold tables, merge (correct rows only), violations (rejected rows), policy enrichment, three gold aggregates from silver |
| `datagen/insurance/flink-sql/compute-pool.json` | Dedicated `insurance-sql-pool` in the `insurance-demo` CMF environment |
| `datagen/insurance/scripts/deploy.sh` | `STEP=secret|topics|app|connector|flink|all` |
| `datagen/insurance/scripts/flink-setup.sh` | Submits the statements to CMF (`--recreate`, `--reset-outputs`, `--kafka`, `--infrastructure-only`) |
| `datagen/insurance/scripts/validate.sh` | Runs `python -m app.cli validate` inside a pod |

Pages, variables, API, MCP server and Avro schemas of the application:
[generator documentation](https://aseelert.github.io/ibmas-datagen-insurance/).
