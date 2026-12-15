# Things worth knowing



## Things worth knowing

* **Control Center and Connect.** Control Center only shows a Connect cluster that is listed under `dependencies.connect` in the `ControlCenter` resource (already in the manifest). Without it the Connect page says "No Connect Clusters Found". Changing it restarts the Control Center pod (about 3 minutes).
* **Replication factor 3 everywhere.** Brokers get `configOverrides.server` with replication factor 3 and `min.insync.replicas=2`. Every topic is a `KafkaTopic` resource with 3 replicas. `confluent.metrics.reporter.topic.replicas=2` is in the manifest but was not applied to the running brokers (applying it rolls them).
* **Schema Registry** restarts about 3 times on first start because it comes up before the broker. It settles by itself.
* **Control Center** logs `connection refused localhost:8080` because it looks for a Flink manager it is not linked to. Harmless.
* **CMF route.** It must use the port name `cmf-service-https` (service port 80 maps to pod port 8080), otherwise the router answers 503.
* **Connect memory.** Requests 500m CPU and 1.5 Gi, limit 2.5 Gi. Idle use was about 1.3 Gi.
* **Debezium needs a pre-created publication.** The `debezium` role is not the table owner, so Debezium cannot create the publication itself (`must be owner of table customers`). The setup job creates `dbz_retail` and the connector runs with `publication.autocreate.mode: disabled`.
* **Debezium needs `topic.creation.default.replication.factor` and `topic.creation.default.partitions`** even with topic creation off, otherwise the connector fails on start with "Missing required configuration".
* **Connect restarts take longer with two plugins** (about 5 minutes here): every plugin directory is scanned at about 12 seconds each.
* **Datagen** stops after 100000 records (`iterations`). Raise it or use `-1` for no limit.

## Layout

```text
manifests/confluent-platform.yaml   KRaftController, Kafka, SchemaRegistry, ControlCenter
manifests/connect.yaml              Connect (Datagen + Debezium plugins), KafkaTopic retail.bronze.users_datagen, Connector cfk-connect-retail-datagen
manifests/postgres.yaml             PostgreSQL, setup job, data generator
manifests/postgres-cdc.yaml         Debezium connector postgres-cdc and its topics
scripts/pg-secret.sh                creates Secret pg-credentials (password confluent, see [PASSWORDS](PASSWORDS.md))
scripts/connect.sh                  source it: gets oc logged in (bastion, kubeconfig, token, password)
scripts/install.sh                  install by STEP
scripts/reset-cdc-demo.sh           reset the retail pipeline and source tables without deleting the shared PostgreSQL volume
scripts/on-bastion.sh               copy to the bastion and run in tmux
scripts/flink-test.sh               Flink example job through the CMF REST API
scripts/cmf-api.sh                  call the CMF REST API through the route
scripts/flink-sql.sh                submit a Flink SQL file as a CMF statement
scripts/flink-sql-setup.sh          the whole Flink SQL setup in order (STEP=flinksql)
flink-sql/                          catalog, database, compute pool JSON and the SQL statements

scripts/recreate-platform.sh        recreate the platform resources (data lost)
scripts/uninstall.sh                remove everything (data lost)
env/cluster.env.example             access settings template
datagen/insurance/                  insurance demo: deployment of the generator image, Debezium connector, Flink SQL
docs/                               documentation site (MkDocs), published to GitHub Pages
```
