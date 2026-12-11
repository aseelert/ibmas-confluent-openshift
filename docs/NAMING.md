# Naming: what exists today and the proposed medallion scheme

Checked 2026-12-09 against the repo and the live cluster (topics, PostgreSQL). Layers follow the streamhouse idea:
**bronze** = raw as it arrives (CDC, direct feeds), **silver** = cleaned, merged, governed, **gold** = aggregates for consumers.

> Status: recommendations 1 to 10 are applied in the repo (2026-12-09), not on the cluster. Details of every object: DATA-MODEL.md.

## 1. PostgreSQL (one instance, `postgres`, one database per domain: `retail`, `insurance`)

| Domain | Schema | Tables | Debezium slot / publication | Connector |
|---|---|---|---|---|
| retail | `public` | `customers`, `orders` | `debezium_demo` / `dbz_demo` | `cfk-connect-postgres` |
| insurance | `insurance` | `customers`, `policies`, `generator_runs` | `debezium_insurance` / `dbz_insurance` | `insurance-cdc-postgres` |

Both domains share the instance (and its WAL, `wal_level` and `max_replication_slots`) but each has its own database, schema, slot, publication and connector. A slot belongs to one database. The `debezium` role is cluster-wide and shared, so both connectors use the same login.

## 2. Kafka topics (= Flink tables, the Kafka catalog maps one to one)

| Today | Layer | Domain | Comment |
|---|---|---|---|
| `retail.cdc.customers`, `retail.cdc.orders` | bronze | retail | OK prefix, layer word is `cdc` |
| `retail.demo.users` | bronze | retail | Datagen sample, layer unclear |
| `retail.curated.orders-flat` | silver | retail | renamed to `retail.silver.orders_flat` |
| `retail.agg.sales-by-country` | gold | retail | OK |
| `insurance.cdc.customers`, `insurance.cdc.policies` | bronze | insurance | OK |
| `ibmas_customers`, `ibmas_policies` | bronze | insurance | **no domain prefix**, underscore style |
| `insurance.curated.customers`, `insurance.curated.policies-enriched` | silver | insurance | renamed to `insurance.silver.customers` (correct rows only) and `insurance.silver.policies_enriched` |
| `insurance.governance.violations` | silver | insurance | layer word is `governance` |
| `insurance.agg.quality-by-source` | gold | insurance | OK |
| `datagen.healthcheck` | ops | insurance | **no domain prefix** |
| `confluent.connect-*` | platform | - | internal Connect topics, leave |

## 3. Recommendations

| # | Today | Better | Why |
|---|---|---|---|
| 1 | layers `cdc` / `curated` / `agg` / `governance` | `bronze` / `silver` / `gold` | one vocabulary for every domain, obvious in any tool |
| 2 | `ibmas_customers`, `ibmas_policies` | `insurance.bronze.customers-direct`, `insurance.bronze.policies-direct` | domain prefix, same separator style, says it is the direct Kafka feed |
| 3 | `datagen.healthcheck` | `insurance.ops.healthcheck` | domain prefix; `ops` for non-data topics |
| 4 | `retail.demo.users` | `retail.bronze.users-datagen` | not a demo layer, it is raw generated data |
| 5 | `insurance.governance.violations` | `insurance.silver.violations` | it is a derived, cleaned stream |
| 6 | hyphens in names (`sales-by-country`, `quality-by-source`) | underscores (`sales_by_country`) | hyphens force backticks in every Flink SQL; underscore inside a name, dot between domain/layer/entity |
| 7 | connectors `cfk-connect-postgres`, `cfk-connect-datagen`, `insurance-cdc-postgres` | `cfk-connect-retail-postgres`, `cfk-connect-retail-datagen`, `cfk-connect-insurance-postgres` | `cfk-connect-postgres` is ambiguous now that two domains use PostgreSQL |
| 8 | retail in schema `public`, slot `debezium_demo`, publication `dbz_demo` | schema `retail`, slot `debezium_retail`, publication `dbz_retail` | same pattern as insurance; `public` is a shared default |
| 9 | database `demo` | `retail` and `insurance` | not a demo name; one database per domain in one instance, schema = domain name |
| 10 | Flink statements `retail-orders-flat`, `retail-sales-by-country` | `retail-silver-orders-flat`, `retail-gold-sales-by-country` | statement name shows layer and domain |
| 11 | retention: 4 days everywhere | bronze 4 days, silver 4 days compacted where keyed, gold compacted (`cleanup.policy=compact`) | gold is upsert state, retention would drop current values |

Rule: `<domain>.<layer>.<entity>` for topics and Flink tables, `<domain>` = schema name in PostgreSQL, `cfk-connect-<domain>-<source>` for connectors.

## 4. Impact of applying it

Topic, slot, publication and schema renames cannot be done in place: new topics, new Schema Registry subjects, new Debezium snapshot, new Flink statements.
Recommended path: change the manifests, `scripts/cfctl delete all` and a full `create`, then the retest. Do not apply piecemeal to the running cluster.
