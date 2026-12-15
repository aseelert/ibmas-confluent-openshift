# Install

Connect to the cluster, install by step, and find the URLs.

## Connect to the cluster

Every script starts with `source scripts/connect.sh`. It makes sure `oc` is logged in and stops with a clear message if not. Order it tries: existing `oc` login, then `KUBECONFIG`, then `OCP_API` with a token, then `OCP_API` with user and password. Put settings in `env/cluster.env` (copy from `env/cluster.env.example`; the file is git-ignored).

**A. On the bastion (what was used here)**: log in to the bastion with SSH, `oc` is already logged in (`kubeadmin` or a token). Clone the repo there and run the scripts inside tmux.

```bash
git clone https://github.com/aseelert/ibmas-confluent-openshift.git && cd ibmas-confluent-openshift
```

```bash
tmux new-session -A -s confluent
```

```bash
bash scripts/cfctl create all
```

**B. From your laptop with a kubeconfig**

```bash
export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig
```

```bash
bash scripts/cfctl create all
```

**C. From your laptop with the API URL and a token** (web console, user menu, "Copy login command")

```bash
export OCP_API=https://api.<cluster-domain>:6443
```

```bash
read -rs OCP_TOKEN; export OCP_TOKEN
```

```bash
bash scripts/cfctl create all
```

User and password work too: set `OCP_USER` and `OCP_PASSWORD` instead of `OCP_TOKEN`. Do not put the token or password in a file that is committed.

**D. Push from your laptop to the bastion over SSH** (`BASTION=user@host` in `env/cluster.env`). The script copies the repo (without `env/cluster.env` and `.git`) and runs the script on the bastion inside tmux, so a lost connection does not stop the install. Output is also written to `install.log` there.

```bash
scripts/on-bastion.sh scripts/cfctl create all
```

Modes B and C run `oc` and Helm on the laptop. Modes A and D run them on the bastion. The bastion upload selects project source files and excludes local credentials.

## Install

`scripts/cfctl create all` installs the whole demo: the platform, retail, and the insurance generator with its connector and Flink SQL. It is re-runnable (`helm upgrade --install`, `oc apply`). It calls `scripts/install.sh` for the platform parts and `datagen/insurance/scripts/deploy.sh` for the insurance part.

`scripts/install.sh` alone does **not** install the insurance generator. Use it when you only want one platform part. Run one part with `STEP`:

| STEP | Does |
|---|---|
| `operator` | namespace, CFK operator |
| `platform` | `manifests/confluent-platform.yaml` (KRaft, Kafka, Schema Registry, Control Center), waits for `RUNNING` |
| `connect` | `manifests/connect.yaml` (Connect, topic `retail.bronze.users_datagen`, Datagen connector). Takes about 9 minutes (8:39 measured): the plugins are installed at start and every plugin directory is scanned |
| `postgres` | Secret `pg-credentials` (password `confluent` by default, created by `scripts/pg-secret.sh`, see [PASSWORDS](PASSWORDS.md)), PostgreSQL, setup job and data generator (`manifests/postgres.yaml`) |
| `cdc` | Debezium connector `cfk-connect-retail-postgres` and the topics `retail.bronze.customers`, `retail.bronze.orders` (`manifests/postgres-cdc.yaml`) |
| `flink` | Flink operator and CMF |
| `kafkaui` | Kafbat UI deployment, config map and service |
| `routes` | routes `controlcenter`, `kafka-ui` and `cmf` |
| `flinksql` | `scripts/flink-sql-setup.sh`: CMF environment `retail-demo`, Kafka catalog, Kafka database, compute pool, the two tables, topic replication 3, and the two streaming statements. Takes about 8 minutes on a fresh cluster. Skips what already exists |
| `all` | all of the above except the insurance generator (default). For that, use `cfctl create insurance` or `cfctl create all` |

```bash
STEP=connect bash scripts/install.sh
```

Check the platform and the connector:

```bash
oc get kraftcontroller,kafka,schemaregistry,controlcenter,connect,connectors.platform.confluent.io -n confluent
```

```bash
scripts/cfctl health --component connect
```

### cfctl

Deleting safely (order, finalizers, what to do when it stops): [docs/DELETE.md](DELETE.md).

If the namespace ever hangs in `Terminating` (CFK resources keep finalizers that only the operator can run), `scripts/unstick-namespace.sh` shows the holders and `--fix` clears them; `cfctl delete all` avoids the hang by deleting everything in dependency order before it removes the operator, and stops with the reason if a resource cannot finish (`FORCE=1` strips the finalizers anyway).

`scripts/cfctl` wraps install, delete and rebuild, so a 30-day trial cluster can be rebuilt from scratch. `create` calls `install.sh` with `STEP`. Components: `operator platform postgres connect cdc kafkaui flink monitoring routes flinksql insurance` (or `all`).

| Command | Does |
|---|---|
| `cfctl create [component\|all]` | install (runs `install.sh`, and for `insurance` and `all` also `datagen/insurance/scripts/deploy.sh`) |
| `cfctl delete [component\|all]` | delete in reverse order, wait for finalizers, remove PVCs. `all` also removes the Helm releases and the namespace; `--crds` also removes the cluster-scoped CRDs |
| `cfctl recreate [component\|all]` | delete, then create. PostgreSQL data is not kept |
| `cfctl status`, `health`, `versions` | overview, checks, versions (`scripts/lib/status.sh`, `health.sh`) |
| `cfctl scale <kafka\|kraftcontroller\|schemaregistry\|connect\|postgres\|generator\|cmf> <n>` | change replicas |
| `cfctl login` | `oc login` from `env/cluster.env`, env vars or `--server --user --password-stdin` |
| `cfctl trial [start]` | days left of 30 (`env/.trial`, git-ignored) |
| `cfctl rebuild-if-expired --yes` | `recreate all` when the trial is over |

Flags: `--dry-run` prints the `oc`/`helm` commands, `--yes` skips the confirmation, `--namespace`. Example: `scripts/cfctl delete all --crds --dry-run`.

## URLs

The hosts are created by OpenShift. Read them from the routes:

```bash
oc get route -n confluent
```

Print the live URLs and available UI logins in your terminal with `bash scripts/ui-access.sh`.

* Control Center: route `controlcenter`, login `admin` / `confluent` (all passwords of this lab are `confluent`, see [PASSWORDS](PASSWORDS.md); `scripts/ui-access.sh` prints them)
* Kafbat UI: read-only topics, messages, schemas, connectors and consumer groups on route `kafka-ui`. Sign in as `admin` / `confluent` (key `ui-password` of the `kafka-ui-credentials` Secret).
* CMF web UI and REST API: route `cmf`
* Inside the cluster: Kafka `kafka.confluent.svc.cluster.local:9071` (SASL/PLAIN over TLS), Schema Registry `https://schemaregistry.confluent.svc.cluster.local:8081`, Connect `https://connect.confluent.svc.cluster.local:8083`

If the `*.apps` names do not resolve from your machine (private DNS), add them to `/etc/hosts` with the router IP. `scripts/flink-test.sh` does this automatically with `curl --resolve`.

## Remove

`scripts/uninstall.sh` removes the Helm releases, all Confluent resources and the project `confluent`. It **destroys the Kafka data** (NFS volumes are deleted with the namespace). The cluster-scoped CRDs stay. `scripts/recreate-platform.sh` deletes the platform resources and their volumes and applies the manifest again (needed when the controller count changes).
