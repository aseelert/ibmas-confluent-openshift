# Data model: tables, topics, SQL and the impact of the data

Naming scheme: `<domain>.<layer>.<entity>` (see NAMING.md). Domains: `retail`, `insurance`. Layers: **bronze** (raw as it arrives), **silver** (correct rows only, merged; rejected rows go to the violations topic), **gold** (aggregates for consumers), **ops** (technical).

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
             --Flink 20-customers-merge (4 rules, WHERE passes)--> insurance.silver.customers (correct rows only, upsert by source_system + cust_id)
             --Flink 21-violations (same 4 rules, fails)------> insurance.silver.violations (rejected rows with rule and detail, append)
             --Flink 22-policies-enriched (left join)---------> insurance.silver.policies_enriched (upsert by contract_id)
             --Flink 23-gold-kpis (from silver)---------------> insurance.gold.customer_kpis (upsert by source_system)
             --Flink 24-gold-segments (from silver)-----------> insurance.gold.income_by_segment (upsert by segment_type + segment)
             --Flink 25-gold-minute (from silver)-------------> insurance.gold.customers_per_minute (upsert by source_system + window_start)
           generator canary ---------------------------> insurance.ops.healthcheck
```

## 2. PostgreSQL (one instance `postgres`, one database per domain: `retail` and `insurance`)

| Kind | Name | Created by | Replicated by | Impact of dropping or changing |
|---|---|---|---|---|
| PG table | `retail.retail.customers` (database.schema.table) | `manifests/postgres.yaml` setup job | slot `debezium_retail`, publication `dbz_retail` | source of truth for retail; loses all customers, CDC topics stop |
| PG table | `retail.retail.orders` | same | same | source of truth for orders; silver and gold lose their input |
| PG table | `insurance.insurance.customers` (database.schema.table) | `datagen/insurance` (`app.cli init-db`) | slot `debezium_insurance`, publication `dbz_insurance` | source of truth; silver customers, violations and gold lose input |
| PG table | `insurance.insurance.policies` | same | same | source of truth; silver policies_enriched loses input |
| PG table | `insurance.insurance.generator_runs` | same | not replicated | only the generator run log |
| Slot / publication | `debezium_retail` / `dbz_retail`, `debezium_insurance` / `dbz_insurance` | setup job / init-db | - | dropping a slot loses the read position: Debezium takes a new snapshot, topics get duplicates (replay) unless they are recreated. An unused slot also makes PostgreSQL keep WAL until the disk is full. |

### What `dbz_insurance` and `debezium_insurance` are

They are **not tables with data**. They are the two internal PostgreSQL objects that change data capture (CDC) with Debezium needs, created next to the tables:

| Object | Name | What it is | Created by | What happens without it |
|---|---|---|---|---|
| Publication | `dbz_insurance` (retail: `dbz_retail`) | the list of tables whose changes PostgreSQL announces: `insurance.customers` and `insurance.policies` | the app (`python -m app.cli init-db`) | the `pgoutput` plugin has nothing to stream, the connector fails |
| Replication slot | `debezium_insurance` (retail: `debezium_retail`) | PostgreSQL's bookmark of how far Debezium has read the write-ahead log (WAL); PostgreSQL keeps all WAL after it | the connector, on its first start | without a slot the connector takes a new snapshot and topics get duplicates |

Read them in PostgreSQL with `SELECT * FROM pg_publication_tables;` and `SELECT slot_name, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS wal_behind FROM pg_replication_slots;`. The insurance app shows both as tables: click **Debezium** in the flow picture (or `GET /api/cdc`). A slot that nobody reads keeps WAL until the disk is full, so drop the slot when the connector is removed for good (`SELECT pg_drop_replication_slot('debezium_insurance')`). `cfctl delete insurance` removes the connector; the slot goes with the PostgreSQL volume on a full reset.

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
| Flink table + topic | `insurance.silver.customers` | silver | Flink `insurance-customers-postgres` (and `-kafka`) | only customers that pass the four rules (e-mail present and valid, marital status present, age 18..90); no name, e-mail or address, only `email_domain`, `age`, `marital_status`, `annual_income`, plus `locale` (`en_US` or `de`) | compact | rebuilt from bronze (4 days); older changes only survive in compaction |
| Flink table + topic | `insurance.silver.violations` | silver | Flink `insurance-violations-*` | the rejected customers: one row per violated rule per change, with the rule and a detail text (audit trail) | delete, 4 days | audit history older than the retention is lost, **cannot be rebuilt** |
| Flink table + topic | `insurance.silver.policies_enriched` | silver | Flink `insurance-policies` | policy plus customer age and `customer_clean` (false while the customer is rejected or not seen yet) | compact | rebuilt from bronze plus silver customers |
| Flink table + topic | `insurance.gold.customer_kpis` | gold | Flink `insurance-gold-kpis` | customers, average age and income, total income per source system, from silver only | compact | recomputed from silver; short gap in the numbers |
| Flink table + topic | `insurance.gold.income_by_segment` | gold | Flink `insurance-gold-segments` | customers and average income per marital status and per age group, from silver only | compact | same |
| Flink table + topic | `insurance.gold.customers_per_minute` | gold | Flink `insurance-gold-minute` | new customers, average age and income per source system and minute | delete, 4 days | history older than the retention is lost |
| Topic | `insurance.ops.healthcheck` | ops | generator canary | one message per check | delete, 1 hour | none |

Avro subjects in Schema Registry follow the topic name (`<topic>-key`, `<topic>-value`). Dropping a topic does not drop its subjects: delete them as well (`scripts/lib/lifecycle.sh` does this for the retail topics).

## 4. Flink SQL statements (what runs continuously)

| File | Statement name | Kind | Reads | Writes | Impact |
|---|---|---|---|---|---|
| `flink-sql/statements/01-create-tables.sql` | `retail-create-silver-orders-flat` | DDL, runs once | - | creates `retail.silver.orders_flat` (topic + subject) | none after it finished |
| `flink-sql/statements/02-orders-flat.sql` | `retail-silver-orders-flat` | streaming INSERT | `retail.bronze.orders` | `retail.silver.orders_flat` | stopping it stops silver; restart reads from the topic start |
| `flink-sql/statements/03-create-sales-by-country.sql` | `retail-create-gold-sales-by-country` | DDL | - | creates the gold table | none |
| `flink-sql/statements/04-sales-by-country.sql` | `retail-gold-sales-by-country` | streaming INSERT with join and GROUP BY | `retail.bronze.orders`, `retail.bronze.customers` | `retail.gold.sales_by_country` | keeps state in Flink; counts only created orders (`op = 'c'`), deletes are not subtracted |
| `datagen/insurance/flink-sql/10..15-create-*.sql` | `insurance-create-*` | DDL | - | silver customers, policies_enriched, violations and the three gold tables | none |
| `20-customers-merge.sql.tpl` | `insurance-customers-postgres` / `-kafka` | streaming INSERT, one per source | bronze customers (or customers_direct) | `insurance.silver.customers` | computes the four rules from the real columns (never the generator's `governance` column) and keeps only rows that pass |
| `21-violations.sql.tpl` | `insurance-violations-postgres` / `-kafka` | streaming INSERT | same | `insurance.silver.violations` | append only |
| `22-policies-enriched.sql` | `insurance-policies` | streaming INSERT, left join | bronze policies, silver customers | `insurance.silver.policies_enriched` | tracks active policy and customer state by key; PostgreSQL deletes retract the corresponding current-state rows |
| `23-gold-kpis.sql` | `insurance-gold-kpis` | streaming INSERT, GROUP BY | silver customers | `insurance.gold.customer_kpis` | upsert, one row per source system |
| `24-gold-segments.sql` | `insurance-gold-segments` | streaming INSERT, GROUP BY | silver customers | `insurance.gold.income_by_segment` | upsert per segment |
| `25-gold-minute.sql` | `insurance-gold-minute` | streaming INSERT, tumbling window | silver customers | `insurance.gold.customers_per_minute` | upsert per source and minute |

## 5. Impact of the data, read this before changing something

* **Direction of dependency:** PG tables -> bronze -> silver -> gold. A change flows downstream only. Dropping a lower layer does not delete the upper one, but the upper one stops updating.
* **What can be rebuilt:** everything fed by PostgreSQL (re-snapshot) and everything derived by Flink from topics that still hold the data. Retention is 4 days, so a silver or gold layer can only be rebuilt from what bronze still has (compacted topics keep the latest value per key).
* **What cannot be rebuilt:** `insurance.bronze.*_direct` (no database behind it) and `insurance.silver.violations` (audit trail, append only, deleted after 4 days).
* **Personal data:** names, e-mail, phone and address exist only in PostgreSQL and in the bronze topics. Silver and gold carry derived, non-identifying fields only (`email_domain`, `age`, `marital_status`, `annual_income`).
* **Renaming:** topic, schema, slot and publication names cannot be changed in place. Rename in the manifests and rebuild the platform (`scripts/cfctl delete all`, then `create`), which also re-snapshots PostgreSQL.
