# Insurance data generator (Kafka, PostgreSQL, Oracle) with validation

Generates fake insurance customers and policies (English and German locales, with deliberate data-quality defects),
writes them to **PostgreSQL**, **Kafka** (Avro + Schema Registry) and **Oracle**, and validates the whole pipeline
(brokers, Schema Registry, Connect/Debezium, Flink, governance). Ported from `ibmas-versicherungsdaten`.

```
                         ┌── CronJob (every minute, loops every 10 s) ─┐
 UI / API (2 replicas) ──┤                                             ├──► PostgreSQL ──Debezium──► insurance.bronze.*
                         └──────────── generator ──────────────────────┤                                  │
                                                                       ├──► Kafka (insurance.bronze.customers_direct/policies)   Flink SQL
                                                                       └──► Oracle (optional)                  │
                                   insurance.silver.* ◄── merge/enrich ◄─────────────────────────────────────┘
                                   insurance.silver.violations, insurance.gold.quality_by_source
```

## Layout

| Path | Purpose |
|---|---|
| `app/` | FastAPI app (`api.py`), generator, sinks (`sinks/postgres|kafka|oracle.py`), `validation.py`, `cli.py` |
| `app/templates`, `app/static` | UI: Generate, Live stream, Validate pipeline, Runs; target status panel |
| `openshift/datagen.yaml` | ConfigMap, PVC (RWX), Deployment (2 replicas), PDB, Service, Route, init Job, CronJob |
| `openshift/connector.yaml` | Debezium connector `cfk-connect-insurance-postgres` + CDC topics |
| `openshift/flink-topics.yaml` | Direct Kafka input and canary topics; Flink SQL creates the typed outputs |
| `flink-sql/` | Curated tables, merge, governance violations, enrichment, quality aggregate |
| `flink-sql/compute-pool.json` | Dedicated `insurance-sql-pool` in the `insurance-demo` CMF environment |
| `scripts/deploy.sh` | `STEP=secret|build|topics|app|connector|flink|all` |
| `scripts/flink-setup.sh` | Submits the statements to CMF (`--recreate`, `--kafka` to read the direct topics) |
| `scripts/validate.sh` | Runs `python -m app.cli validate` inside a pod |
| `tests/` | 21 pytest tests (`pytest`) |

## Deploy on OpenShift

```bash
oc project confluent
datagen/insurance/scripts/deploy.sh            # secret, Docker Hub build and push, topics, app, connector, Flink
datagen/insurance/scripts/validate.sh          # end-to-end check
```

* **2 replicas**: Deployment with pod anti-affinity and a PodDisruptionBudget. Job state lives as files on a shared
  ReadWriteMany PVC (`datagen-output`), so any replica can serve any job. The storage class must support RWX.
* **Every 10 seconds**: a CronJob cannot run more often than once per minute. The CronJob
  `insurance-datagen-stream` therefore starts every minute and runs `stream --loop`, which generates a round every
  `STREAM_INTERVAL_SECONDS` (10) for `STREAM_DURATION_SECONDS` (50), `concurrencyPolicy: Forbid`,
  `activeDeadlineSeconds: 58`. Each round inserts `STREAM_CUSTOMERS` new customers (+ policies) and applies
  `STREAM_UPDATES` updates so CDC shows `c` and `u` events. Sinks: `STREAM_SINKS` (default `postgres`).
* **Init Job** `insurance-datagen-init`: creates the roles (`datagen`, `debezium` with REPLICATION), the database `insurance` (own database in the shared PostgreSQL instance, retail uses `retail`), schema `insurance`,
  tables with `REPLICA IDENTITY FULL`, and the publication `dbz_insurance`.
* The container runs with an arbitrary UID (restricted-v2). Oracle uses python-oracledb thin mode, no Instant Client.

## Configuration (environment, see `.env.example`)

`KAFKA_*`, `KAFKA_SCHEMA_REGISTRY_URL`, `POSTGRES_*` (+ `POSTGRES_ADMIN_*` for init), `ORACLE_*`, `CONNECT_URL`, `CMF_URL`,
`CMF_ENVIRONMENT`, topic names (`CDC_*`, `CURATED_*`, `GOVERNANCE_TOPIC`, `AGGREGATE_TOPIC`), `STREAM_*`.
Empty values count as unset.

## Governance and Flink SQL

Select `insurance-demo` in CMF to find the insurance statements. The setup creates `insurance-sql-pool` and `insurance-catalog` for that environment. The catalog points to the same Kafka brokers and Schema Registry used by retail. See [why the demo uses two pools](../../README.md#why-two-pools).

After the insurance generator and its Debezium connector are running, submit the insurance SQL:

```bash
STEP=flink bash datagen/insurance/scripts/deploy.sh
```

Rules: `missingmail`, `wrongmail`, `missingmarital`, `outofrangeage` (18..90). The generator flags records itself;
Flink recomputes the flags from the CDC data (`21-violations`) and the validation compares both (`governance_match`).
`flink-sql/20-customers-merge` keeps the latest state per customer (upsert, curated topic), `22-policies-enriched`
joins policies with customers, and `23-quality-aggregate` counts violations per source and rule. The current-state streams process PostgreSQL deletes; the violations topic remains an append-only history.
The PostgreSQL current-state statements use Flink 2.3 changelog conversion and Debezium's full before and after rows. Curated records use the source row's `updated_at` as `changed_at`.

## Validation

`python -m app.cli validate` (also the **Validate pipeline** tab and `/api/validate`): Postgres (counts, integrity,
replication slot lag), Kafka (brokers, topics, ISR, canary produce/consume), Schema Registry (subjects, compatibility),
Connect (connector and task state), Flink (CMF statements), and reconciliation (Postgres vs CDC/curated/governance
topics, end-to-end freshness). Exit code 1 if any check fails or no check passes.

## Fixed compared with the original code

Exact ages and `age_ranges` honoured; seeded generator; ASCII e-mail slugs; unique ids across runs (sequences instead
of random ids); Kafka producer idempotent with delivery checking and keyed messages; replication factor capped to the
broker count; Oracle `ORA-00904` in the sequence lookup; identifiers and topic names validated (no SQL injection);
UI without CDN dependencies and with correct button ids; job state shared between replicas.

## Tested and not tested

Tested locally: unit tests, PostgreSQL, Kafka Avro, Oracle Free, Debezium CDC, `validate` (25 pass, 0 fail),
governance SQL in Flink 2.3 batch mode, UI with Playwright. The current streaming SQL requires live CMF verification. Existing insurance output topics created by legacy KafkaTopic manifests need compatible Schema Registry subjects or a planned migration before starting these statements.
