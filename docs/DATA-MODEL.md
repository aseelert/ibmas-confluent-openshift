# Data model: tables, topics, SQL and the impact of the data

Naming scheme: `<domain>.<layer>.<entity>` (see NAMING.md). Domains: `retail`, `insurance`. Layers: **bronze** (raw as it arrives), **silver** (cleaned, merged, governed), **gold** (aggregates for consumers), **ops** (technical).

How to read the tables below:

* **Kind** = what it is. `PG table` = PostgreSQL table (database `retail` or `insurance`). `Topic` = Kafka topic (with Avro subjects `<topic>-key` / `<topic>-value` in Schema Registry). `Flink table` = the same topic seen through the Flink Kafka catalog (a Flink table IS a topic, one to one, so creating the table creates the topic).
* **Impact** = what happens to the data when you drop or change it.

## 1. End-to-end flow

```
RETAIL     PG retail.customers, retail.orders
             --Debezium cfk-connect-retail-postgres--> retail.bronze.customers, retail.bronze.orders        (bronze, CDC envelope before/after/op)
             --Flink 02-orders-flat------------------> retail.silver.orders_flat                            (silver, append)
             --Flink 04-sales-by-country (join)------> retail.gold.sales_by_country                         (gold, upsert by country)
           Datagen connector cfk-connect-retail-datagen --> retail.bronze.users_datagen                     (bronze, Avro sample users)

INSURANCE  PG insurance.customers, insurance.policies   (+ insurance.generator_runs, not replicated)
             --Debezium cfk-connect-insurance-postgres-> insurance.bronze.customers, insurance.bronze.policies
           generator Kafka sink -----------------------> insurance.bronze.customers_direct, insurance.bronze.policies_direct   (optional second source)
             --Flink 20-customers-merge (+governance)--> insurance.silver.customers      (upsert by source_system + cust_id)
             --Flink 21-violations--------------------> insurance.silver.violations     (append, audit trail)
             --Flink 22-policies-enriched (left join)-> insurance.silver.policies_enriched (upsert by contract_id)
             --Flink 23-quality-aggregate-------------> insurance.gold.quality_by_source (upsert by source_system)
           generator canary ---------------------------> insurance.ops.healthcheck
```

## 2. PostgreSQL (one instance `postgres`, one database per domain: `retail` and `insurance`)

| Kind | Name | Created by | Replicated by | Impact of dropping or changing |
|---|---|---|---|---|
| PG table | `retail.retail.customers` (database.schema.table) | `manifests/postgres.yaml` setup job | slot `debezium_retail`, publication `dbz_retail` | source of truth for retail; loses all customers, CDC topics stop |
| PG table | `retail.retail.orders` | same | same | source of truth for orders; silver and gold lose their input |
| PG table | `insurance.insurance.customers` (database.schema.table) | `datagen/insurance` (`app.cli init-db`) | slot `debezium_insurance`, publication `dbz_insurance` | source of truth; silver customers and gold quality lose input |
| PG table | `insurance.insurance.policies` | same | same | source of truth; silver policies_enriched loses input |
| PG table | `insurance.insurance.generator_runs` | same | not replicated | only the generator run log |
| Slot / publication | `debezium_retail` / `dbz_retail`, `debezium_insurance` / `dbz_insurance` | setup job / init-db | - | dropping a slot loses the read position: Debezium takes a new snapshot, topics get duplicates (replay) unless they are recreated. An unused slot also makes PostgreSQL keep WAL until the disk is full. |

## 3. Topics and Flink tables

| Kind | Name | Layer | Written by | Content | Cleanup | Impact of dropping |
|---|---|---|---|---|---|---|
| Topic | `retail.bronze.customers` | bronze | Debezium | CDC envelope (`before`, `after`, `op`, `ts_ms`) | delete, 4 days | re-snapshot from PG after the connector restarts; downstream replays |
| Topic | `retail.bronze.orders` | bronze | Debezium | same | delete, 4 days | same |
| Topic | `retail.bronze.users_datagen` | bronze | Datagen connector | sample users, endless stream | delete, 4 days | only sample data, nothing depends on it |
| Flink table + topic | `retail.silver.orders_flat` | silver | Flink `retail-silver-orders-flat` | flat order rows, `order_size`, `change_type` | delete | rebuilt from bronze while it is still inside the 4 days |
| Flink table + topic | `retail.gold.sales_by_country` | gold | Flink `retail-gold-sales-by-country` | orders and revenue per country (upsert, key `country`) | compact | counts restart from what bronze still holds (4 days): **totals shrink** |
| Topic | `insurance.bronze.customers`, `insurance.bronze.policies` | bronze | Debezium | CDC envelope | delete, 4 days | re-snapshot, downstream replays |
| Topic | `insurance.bronze.customers_direct`, `insurance.bronze.policies_direct` | bronze | generator Kafka sink | Avro rows straight to Kafka | delete, 4 days | data is lost for good (no database behind it) |
| Flink table + topic | `insurance.silver.customers` | silver | Flink `insurance-customers-postgres` (and `-kafka`) | governed customer: no name, e-mail or address, only `has_email`, `email_domain`, `age`, compliance flags | compact | rebuilt from bronze (4 days); older changes only survive in compaction |
| Flink table + topic | `insurance.silver.violations` | silver | Flink `insurance-violations-*` | one row per violated rule per change (audit trail) | delete, 4 days | audit history older than the retention is lost, **cannot be rebuilt** |
| Flink table + topic | `insurance.silver.policies_enriched` | silver | Flink `insurance-policies` | policy plus customer age and compliance, `orphan` flag | compact | rebuilt from bronze plus silver customers |
| Flink table + topic | `insurance.gold.quality_by_source` | gold | Flink `insurance-aggregate` | data quality counters per source system | compact | recomputed from silver customers; short gap in the numbers |
| Topic | `insurance.ops.healthcheck` | ops | generator canary | one message per check | delete, 1 hour | none |

Avro subjects in Schema Registry follow the topic name (`<topic>-key`, `<topic>-value`). Dropping a topic does not drop its subjects: delete them as well (`scripts/lib/lifecycle.sh` does this for the retail topics).

## 4. Flink SQL statements (what runs continuously)

| File | Statement name | Kind | Reads | Writes | Impact |
|---|---|---|---|---|---|
| `flink-sql/statements/01-create-tables.sql` | `retail-create-silver-orders-flat` | DDL, runs once | - | creates `retail.silver.orders_flat` (topic + subject) | none after it finished |
| `flink-sql/statements/02-orders-flat.sql` | `retail-silver-orders-flat` | streaming INSERT | `retail.bronze.orders` | `retail.silver.orders_flat` | stopping it stops silver; restart reads from the topic start |
| `flink-sql/statements/03-create-sales-by-country.sql` | `retail-create-gold-sales-by-country` | DDL | - | creates the gold table | none |
| `flink-sql/statements/04-sales-by-country.sql` | `retail-gold-sales-by-country` | streaming INSERT with join and GROUP BY | `retail.bronze.orders`, `retail.bronze.customers` | `retail.gold.sales_by_country` | keeps state in Flink; counts only created orders (`op = 'c'`), deletes are not subtracted |
| `datagen/insurance/flink-sql/10..13-create-*.sql` | `insurance-create-*` | DDL | - | silver customers, silver policies_enriched, silver violations, gold quality_by_source | none |
| `20-customers-merge.sql.tpl` | `insurance-customers-postgres` / `-kafka` | streaming INSERT, one per source | bronze customers (or customers_direct) | `insurance.silver.customers` | evaluates the governance rules itself and compares them with the generator's flag (`governance_match`) |
| `21-violations.sql.tpl` | `insurance-violations-postgres` / `-kafka` | streaming INSERT | same | `insurance.silver.violations` | append only |
| `22-policies-enriched.sql` | `insurance-policies` | streaming INSERT, left join | bronze policies, silver customers | `insurance.silver.policies_enriched` | tracks active policy and customer state by key; PostgreSQL deletes retract the corresponding current-state rows |
| `23-quality-aggregate.sql` | `insurance-aggregate` | streaming INSERT, GROUP BY | silver customers | `insurance.gold.quality_by_source` | upsert, one row per source system |

## 5. Impact of the data, read this before changing something

* **Direction of dependency:** PG tables -> bronze -> silver -> gold. A change flows downstream only. Dropping a lower layer does not delete the upper one, but the upper one stops updating.
* **What can be rebuilt:** everything fed by PostgreSQL (re-snapshot) and everything derived by Flink from topics that still hold the data. Retention is 4 days, so a silver or gold layer can only be rebuilt from what bronze still has (compacted topics keep the latest value per key).
* **What cannot be rebuilt:** `insurance.bronze.*_direct` (no database behind it) and `insurance.silver.violations` (audit trail, append only, deleted after 4 days).
* **Personal data:** names, e-mail, phone and address exist only in PostgreSQL and in the bronze topics. Silver and gold carry derived, non-identifying fields only (`has_email`, `email_domain`, `age`).
* **Renaming:** topic, schema, slot and publication names cannot be changed in place. Rename in the manifests and rebuild the platform (`scripts/cfctl delete all`, then `create`), which also re-snapshots PostgreSQL.
