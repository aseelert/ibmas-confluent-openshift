# Data lineage

This page shows where every row of the demo comes from and where it goes: from the PostgreSQL tables and the generator,
through the Kafka topics, through each Flink SQL statement, to the silver and gold topics a dashboard would read. The SQL
below is included from the files in this repository, so it is always the code that runs.

## Insurance: the whole path in one picture

--8<-- "docs/snippets/lineage-insurance.html"

All topic names start with `insurance.`. Each purple number is a Flink SQL statement: the file with that number is explained below.
The arrows without a number are the generator and Debezium.

The direct Kafka path (`insurance.bronze.customers_direct`) is only merged when `datagen/insurance/scripts/flink-setup.sh --kafka` was used, because
then the generator also sends to Kafka as Avro. Without it, only the PostgreSQL path runs.

## Topics at a glance

| Topic | Written by | Read by | Key |
|---|---|---|---|
| `bronze.customers` | Debezium | 20, 21 | customer id |
| `bronze.policies` | Debezium | 22 | policy id |
| `bronze.customers_direct` | generator | 20, 21 (with `--kafka`) | customer id |
| `silver.customers` | 20 | 22, 23, 24, 25 | customer id |
| `silver.violations` | 21 | generator pages | none |
| `silver.policies_enriched` | 22 | dashboards | policy id |
| `gold.customer_kpis` | 23 | generator pages | source |
| `gold.income_by_segment` | 24 | dashboards | segment |
| `gold.customers_per_minute` | 25 | dashboards | source, minute |

All names start with `insurance.`, all values are Avro with the schema in Schema Registry. Bronze topics hold Debezium
change events. Silver and gold topics keep one current row per key (upsert); `silver.violations` only adds rows.
"Generator pages" means the Analytics and Validate pages of the insurance generator.

## The four rules

A customer is clean when all four hold. Statement 20 keeps the clean ones, statement 21 writes one violation row per broken rule.

| Rule | Broken when |
|---|---|
| `missingmail` | the e-mail is empty |
| `wrongmail` | the e-mail does not look like `name@domain.tld` |
| `missingmarital` | the marital status is empty |
| `outofrangeage` | the age is below 18 or above 90 |

## The statements, one by one

`datagen/insurance/scripts/flink-setup.sh` creates the tables first (files `10` to `15` in `datagen/insurance/flink-sql/`), then starts the streaming statements. Statements 20
and 21 are templates: the script puts the source query (from `flink-sql/sources/`) where the template says `__SRC__` or
`__BASE__`, and the source name where it says `__SOURCE__`.

### Where customers come from (source queries)

For the PostgreSQL path, statement 20 reads the **current state** of each customer from the change events (inserts,
updates and deletes are turned back into a changelog), so a customer who later breaks a rule leaves silver again.

```sql title="flink-sql/sources/customers-postgres-current.sql"
--8<-- "datagen/insurance/flink-sql/sources/customers-postgres-current.sql"
```

Statement 21 only needs the stream of changes, without deletes:

```sql title="flink-sql/sources/customers-postgres-cdc.sql"
--8<-- "datagen/insurance/flink-sql/sources/customers-postgres-cdc.sql"
```

The direct Kafka path reads the generator's own topic:

```sql title="flink-sql/sources/customers-kafka-direct.sql"
--8<-- "datagen/insurance/flink-sql/sources/customers-kafka-direct.sql"
```

### 20: clean customers into silver

Reads the customers of one source, checks the four rules on the real columns and writes only the customers that pass to
`insurance.silver.customers`.

```sql title="flink-sql/20-customers-merge.sql.tpl"
--8<-- "datagen/insurance/flink-sql/20-customers-merge.sql.tpl"
```

### 21: rule violations

The same check the other way round: one row per broken rule, with a readable reason, into `insurance.silver.violations`.

```sql title="flink-sql/21-violations.sql.tpl"
--8<-- "datagen/insurance/flink-sql/21-violations.sql.tpl"
```

### 22: policies with their customer

Turns the policy change events into a current state and joins each policy with its clean customer.

```sql title="flink-sql/22-policies-enriched.sql"
--8<-- "datagen/insurance/flink-sql/22-policies-enriched.sql"
```

### 23, 24, 25: gold numbers from silver

Three small aggregates. They read silver only, so a customer with a defect is never counted.

```sql title="flink-sql/23-gold-kpis.sql"
--8<-- "datagen/insurance/flink-sql/23-gold-kpis.sql"
```

```sql title="flink-sql/24-gold-segments.sql"
--8<-- "datagen/insurance/flink-sql/24-gold-segments.sql"
```

```sql title="flink-sql/25-gold-minute.sql"
--8<-- "datagen/insurance/flink-sql/25-gold-minute.sql"
```

### The tables they write to

??? note "Table definitions (files 10 to 15)"

    ```sql title="10-create-silver-customers.sql"
    --8<-- "datagen/insurance/flink-sql/10-create-silver-customers.sql"
    ```

    ```sql title="11-create-silver-policies.sql"
    --8<-- "datagen/insurance/flink-sql/11-create-silver-policies.sql"
    ```

    ```sql title="12-create-silver-violations.sql"
    --8<-- "datagen/insurance/flink-sql/12-create-silver-violations.sql"
    ```

    ```sql title="13-create-gold-kpis.sql"
    --8<-- "datagen/insurance/flink-sql/13-create-gold-kpis.sql"
    ```

    ```sql title="14-create-gold-segments.sql"
    --8<-- "datagen/insurance/flink-sql/14-create-gold-segments.sql"
    ```

    ```sql title="15-create-gold-minute.sql"
    --8<-- "datagen/insurance/flink-sql/15-create-gold-minute.sql"
    ```

## Retail: the smaller second demo

--8<-- "docs/snippets/lineage-retail.html"

```sql title="flink-sql/statements/02-orders-flat.sql"
--8<-- "flink-sql/statements/02-orders-flat.sql"
```

```sql title="flink-sql/statements/04-sales-by-country.sql"
--8<-- "flink-sql/statements/04-sales-by-country.sql"
```
