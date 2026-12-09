# Retail demo generator (existing)

The retail generator (customers and orders into PostgreSQL schema `public`, CDC to `retail.bronze.*`) is part of the platform install
and stays where it is, so `scripts/install.sh` keeps working:

* `manifests/postgres.yaml`: PostgreSQL, setup job and the `postgres-generator` Deployment (SQL loop, ConfigMap `postgres-demo-sql`)
* `manifests/postgres-cdc.yaml`: Debezium connector (slot `debezium_retail`, publication `dbz_retail`)
* `flink-sql/`: `orders_flat` and `sales_by_country`

The insurance generator is in `../insurance/` (separate schema, publication, slot, connector and topics).
