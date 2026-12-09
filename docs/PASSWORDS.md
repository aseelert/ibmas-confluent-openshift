# Passwords

**Every account of this lab uses the password `confluent`.** It is a lab convention, not a secret: the routes (Control Center, Kafka UI, CMF) are reachable from outside the cluster, so do not keep data you care about here. To use another value, set `STACK_PASSWORD` in `env/cluster.env` before the first install (`scripts/connect.sh` exports it, default `confluent`).

## Which accounts

| Account | Where it lives | Created by |
|---|---|---|
| Kafka SASL users `kafka` (inter-broker), `admin`, `sr`, `connect`, `c3`, `flink` | Secret `kafka-users` (`plain-users.json`, `plain-interbroker.txt`) and one `<user>-kafka-cred` Secret per component (`plain.txt`) | `scripts/auth-secrets.sh` |
| Control Center UI `admin` | Secret `basic-c3` (`basic.txt`), also `env/auth-admin.txt` (git-ignored) | `scripts/auth-secrets.sh` |
| Kafka UI `admin` (UI login) and its Kafka login | Secret `kafka-ui-credentials` (`ui-password`, `sasl-jaas-config`) | `scripts/install.sh` step kafkaui |
| PostgreSQL `postgres`, `debezium`, `app` | Secret `pg-credentials` (`admin-password`, `debezium-password`, `pg.properties`) | `scripts/pg-secret.sh` |
| PostgreSQL role `datagen` (insurance generator) | Secret `datagen-credentials` (`app-password`) | `datagen/insurance/scripts/deploy.sh` |
| Truststore | Secret `retail-truststore` (`truststore.properties`) | `scripts/tls-ca.sh` |
| CMF encryption key | random 32 bytes, not a login | `scripts/install.sh` (stays random on purpose) |
| OpenShift login | `env/cluster.env` / `secrets/credentials.env`, never `confluent` | you |

## New installs

Nothing to do: every script above uses `${STACK_PASSWORD:-confluent}`. The scripts never overwrite an existing Secret, so an existing cluster keeps its old values until you rotate (below).

## Rotating a running cluster

Changing only the Secret is not enough, the other side keeps the old password. Order that worked (2026-12-09), data stays:

1. **PostgreSQL** (database first, then Secret, so a failure leaves the old pair intact):
   `ALTER ROLE postgres|debezium|app PASSWORD '...'` via `oc exec deploy/postgres`, patch `pg-credentials` (note `pg.properties` is `username=debezium` and `password=...` with no extra whitespace), restart `deploy/postgres` and `deploy/postgres-generator`. The Debezium connectors read `pg.properties` through a file mount, new values arrive after the Connect pods restart. The insurance `init-db` role `datagen` is re-set by the init Job.
2. **Kafka secrets**: patch `kafka-users` (all six users and `plain-interbroker.txt`), the five `<user>-kafka-cred` Secrets, `basic-c3`, `kafka-ui-credentials`. Keep a backup first: `oc get secret <name> -n confluent -o yaml > /tmp/backup-<name>.yaml`.
3. **Brokers**: delete `kafka-0`, `kafka-1`, `kafka-2` one at a time and wait for `1/1` before the next one. They read the user list at start.
4. **Clients**: restart Schema Registry, Connect, Control Center, Kafka UI and the Flink statements that use the `flink` login (CMF secret `retail-ca-secret` embeds the JAAS string and must be re-created: `scripts/flink-sql-setup.sh`).
5. **Insurance app**: it reads `datagen-credentials` and `pg-credentials` as environment variables, which are fixed when a pod starts. Delete the Secret, run `STEP=secret datagen/insurance/scripts/deploy.sh`, re-run the init Job (`STEP=app`), then `oc rollout restart deploy/insurance-datagen -n confluent`. Pods that are not restarted keep the old password and fail with `password authentication failed`.
6. **Check**: `scripts/ui-access.sh`, the Kafka UI sign in, `datagen/insurance/scripts/validate.sh`, `oc get connectors.platform.confluent.io`.

A Kafka user password changed on the broker side only makes every client fail with `SaslAuthenticationException`; changed on the client side only it fails the same way. Both always change together.

`scripts/ui-access.sh` prints the UI routes and logins from the live Secrets.
