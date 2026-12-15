# CDC and Flink SQL

The retail pipeline: PostgreSQL change data capture with Debezium, and Flink SQL statements in CMF.

## PostgreSQL change data capture (CDC)

--8<-- "docs/snippets/lineage-retail.html"

Debezium reads PostgreSQL's change log (WAL, plugin `pgoutput`) and Connect writes each change as an Avro message into
Kafka; the message format is registered in Schema Registry.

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

## Getting the Avro schemas into a Schema Registry

The insurance generator's Avro schemas (`customer.avsc`, `policy.avsc`) are in `schemas/` of [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance/tree/main/schemas). The subjects `<topic>-value` are
registered with `python -m app.cli schemas register` (only the missing ones; existing subjects are never changed), with the button on the
Connections page, or by hand with `curl -X POST <registry>/subjects/<subject>/versions -H "Content-Type: application/vnd.schemaregistry.v1+json"`
and the body `{"schemaType":"AVRO","schema":"<escaped avsc>"}`. This works for Confluent Schema Registry (the CFK one in this repo), Karapace and
Apicurio (base path `/apis/ccompat/v7`). Copy-paste commands for each: [Avro schemas](https://aseelert.github.io/ibmas-datagen-insurance/schemas/).
Debezium and Flink register their own subjects (`<topic>-value`) when they first write; nothing to do for those.
