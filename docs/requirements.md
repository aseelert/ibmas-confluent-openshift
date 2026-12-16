# What you need

This demo installs a real, multi-node Confluent Platform. It needs an OpenShift cluster with some room, and a computer
from which you run the install scripts. If you only want to try the demo on your laptop, use the
[Docker variant](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) instead.

<!-- settings:start (written by scripts/settings-doc.py, do not edit by hand) -->
## Your settings

Everything you can change sits in three files and a few switches. **Only the first file needs your input**, and there only
one way to reach the cluster. Every other value has a default that works.

| File | What it holds | Do you have to edit it? |
|---|---|---|
| `env/cluster.env` | how the scripts reach your cluster, the lab password, the bastion | **yes**: one access mode, unless `oc` is already logged in |
| `versions.env` | the versions of the three Helm charts | no, only for an upgrade |
| `datagen/insurance/openshift/datagen.yaml` | the settings of the insurance data generator | no, only to change the insurance demo |

### env/cluster.env: access and password

Copy the example once. Your copy is ignored by git, so a token or password in it is never committed.

```bash
cp env/cluster.env.example env/cluster.env
```

This is the whole file, with every setting the scripts know. A line that starts with `#` is switched off: remove the `#`
in front of `export` to use it.

```bash title="env/cluster.env.example"
# Copy to env/cluster.env (ignored by git) and fill in ONE access mode.
# Never commit the real file. Every script reads it by itself (scripts/connect.sh).
# A line that starts with # is switched off: remove the # to use it.
# What each setting changes: docs/requirements.md, section "Your settings".

# ---- 1. Access: how the scripts reach your cluster (pick ONE mode) ------------------
# Mode A: `oc` is already logged in on this machine (for example on the bastion).
#         Set nothing.

# Mode B: a kubeconfig file on this machine
# export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig

# Mode C: the address of the cluster API, with a token (preferred) ...
# export OCP_API=https://api.my-cluster.example.com:6443
# export OCP_TOKEN=       # web console, user menu, "Copy login command"
# ... or with a user and a password (used only while OCP_TOKEN is empty)
# export OCP_USER=kubeadmin
# export OCP_PASSWORD=    # or once per shell: read -rs OCP_PASSWORD; export OCP_PASSWORD

# ---- 2. Lab password (optional) ------------------------------------------------------
# One password for every account the install creates (Kafka users, Control Center,
# Kafka UI, PostgreSQL, truststore). Set it BEFORE the first install: an existing
# Secret is never overwritten.
# export STACK_PASSWORD=confluent

# ---- 3. Run on a bastion over SSH (optional, scripts/on-bastion.sh) ------------------
# export BASTION=user@bastion.example.com
# export BASTION_DIR=confluent-openshift   # folder in the home directory of the bastion
# export SSHPASS=                          # for `sshpass -e`; an SSH key is better
```

| Setting | Required? | Default | What it changes |
|---|---|---|---|
| `KUBECONFIG` | one access mode | not set | Path to a kubeconfig file. `oc` uses it for every command. When that file is logged in to the cluster, nothing else is needed. |
| `OCP_API` | with a token or password | not set | Address of the cluster API. The scripts log in there when `oc` is not logged in, or is logged in somewhere else. They stop when the active cluster is not this address, so nothing is installed into the wrong cluster. |
| `OCP_TOKEN` | with `OCP_API` | empty | Login token from the web console (user menu, *Copy login command*). Preferred, used first. A token runs out, usually after 24 hours; then the scripts stop with "oc is not logged in" and you paste a new one. |
| `OCP_USER` | without a token | not set | User for the login with a password, for example `kubeadmin`. `OCP_USERNAME` is read as the same setting. |
| `OCP_PASSWORD` | with `OCP_USER` | empty | Password of that user. Read only while `OCP_TOKEN` is empty. Leave it out of the file and type it once per shell if you prefer: `read -rs OCP_PASSWORD; export OCP_PASSWORD`. |
| `STACK_PASSWORD` | optional | `confluent` | The one password of every account the install creates: the Kafka users, Control Center, Kafka UI, the PostgreSQL roles and the truststore. It is read only when a Secret is created, so **set it before the first install**. On a running cluster a new value changes nothing (see [Passwords](PASSWORDS.md) to rotate). |
| `BASTION` | for the bastion | not set | SSH target `user@host`. `scripts/on-bastion.sh` copies the repository there and runs the script inside tmux, so a lost connection does not stop the install. `env/cluster.env` is not copied: on the bastion `oc` must be logged in. |
| `BASTION_DIR` | optional | `confluent-openshift` | Folder in the home directory of the bastion that receives the copy. |
| `SSHPASS` | optional | empty | SSH password for the bastion, used through `sshpass -e` (which must be installed). Without it SSH uses your key, which is the better way. |

How the scripts pick the access, in this order:

1. `oc` is already logged in to the right cluster: nothing is read (mode A, or mode B through `KUBECONFIG`).
2. `OCP_API` and `OCP_TOKEN` are set: login with the token.
3. `OCP_API`, `OCP_USER` and `OCP_PASSWORD` are set: login with the password.
4. None of these: the script stops with "oc is not logged in" and changes nothing.

The login does not check the certificate of the API (`--insecure-skip-tls-verify`), which is usual for a lab cluster with
its own certificate. If the file `secrets/credentials.env` exists, it is read first and may hold `OCP_USERNAME` and
`OCP_PASSWORD`; a value in `env/cluster.env` wins.

### versions.env: chart versions

Already filled in, with exact versions, so a rebuild gives the same result. Change a value only for an upgrade, and read
[Lifecycle and upgrade](UPGRADE.md) first: the three charts depend on each other.

```bash title="versions.env"
CFK_CHART=0.2038.24
FLINK_OP=1.161.2
CMF=2.5.1
```

| Setting | Required? | Now | What it changes |
|---|---|---|---|
| `CFK_CHART` | yes, already set | `0.2038.24` | Helm chart of **Confluent for Kubernetes**, the operator that creates Kafka, Schema Registry, Connect and Control Center. A new value upgrades the operator at the next `STEP=operator bash scripts/install.sh`. It must support the platform version in `manifests/` and your OpenShift version. |
| `FLINK_OP` | yes, already set | `1.161.2` | Helm chart of the **Confluent Flink Kubernetes Operator**, which starts the Flink clusters. It must match the `CMF` version. |
| `CMF` | yes, already set | `2.5.1` | Helm chart of **Confluent Manager for Apache Flink**, which runs the SQL statements. Changing it means an upgrade of CMF with its own steps. |

`scripts/cfctl versions` compares these values with what runs in the cluster. The image versions are not here: they are in
the files under `manifests/` and in `flink-sql/compute-pool.json`.

### Switches in front of a command

These are not in a file. Write one in front of a command and it counts for that run only:

```bash
STEP=platform bash scripts/install.sh
```

| Switch | Default | What it changes |
|---|---|---|
| `STEP` | `all` | Used by `scripts/install.sh`, `scripts/on-bastion.sh`. Run one part of the install instead of all: `operator`, `prep`, `platform`, `postgres`, `connect`, `cdc`, `kafkaui`, `flink`, `monitoring`, `routes`, `flinksql`. Every part can be run again. The generator has its own: `STEP=secret`, `topics`, `app`, `connector` or `flink` in front of `datagen/insurance/scripts/deploy.sh`. |
| `SERIAL` | `0` | Used by `scripts/cfctl create all`. `1` creates the parts one after the other instead of side by side. Slower, but the log reads top to bottom. |
| `FORCE` | `0` | Used by `scripts/cfctl delete`. `1` removes the finalizers of resources that hang while being deleted. The deletion then finishes, but anything those resources created outside the cluster is not cleaned up. Use it only when a delete is stuck. |
| `TRIAL_DAYS` | `30` | Used by `scripts/cfctl trial`, `rebuild-if-expired`. Length of the Confluent trial the countdown uses. When it is over, `cfctl rebuild-if-expired` builds everything new. |
| `HEALTH_RESTART_WARN` | `3` | Used by `scripts/cfctl health`. A pod with more restarts than this is reported as a warning. |
| `HEALTH_LAG_MB` | `100` | Used by `scripts/cfctl health`. Megabytes the Debezium replication slot may be behind before the check warns. |
| `HEALTH_FRESH_WAIT` | `60` | Used by `scripts/cfctl health`. Seconds the freshness check waits for new records in its topics. |
| `HEALTH_FRESH_TOPICS` | the retail topics | Used by `scripts/cfctl health`. The topics the freshness check watches, separated by spaces. Without it: `retail.bronze.orders` and `retail.silver.orders_flat`. |
| `HEALTH_CMF_ENVS` | all | Used by `scripts/cfctl health`. The Flink environments whose statements are checked. |
| `FLINK_ENVIRONMENT` | `retail-demo` | Used by `scripts/flink-sql.sh`. Flink environment a single SQL file is sent to. |
| `FLINK_CATALOG` | `retail-catalog` | Used by `scripts/flink-sql.sh`. Catalog that statement uses. |
| `FLINK_DATABASE` | `retail` | Used by `scripts/flink-sql.sh`. Database that statement uses. |
| `NS` | `confluent` | Used by `scripts/kafka-admin.sh`, `state-snapshot.sh`, `unstick-namespace.sh`. Namespace these three helpers look at. The install itself always uses `confluent`. |
| `NO_COLOR` | not set | Used by every script. Any value prints plain text without colours, for a log file. |

`scripts/cfctl` has three flags of its own: `--dry-run` prints what it would do and changes nothing, `--yes` answers its
questions with yes, and `--crds` makes `delete all` also remove the cluster-wide definitions of the operators.

### The insurance generator: ConfigMap datagen-config

Needed only for the insurance demo, which `scripts/cfctl create all` installs too. **You do not have to change anything**:
the values fit the platform this repository installs. They are the `data` part of the ConfigMap `datagen-config` in
`datagen/insurance/openshift/datagen.yaml`, here without the comments the file has:

```yaml title="datagen/insurance/openshift/datagen.yaml (ConfigMap datagen-config)"
POSTGRES_ENABLED: "true"
POSTGRES_HOST: postgres.confluent.svc.cluster.local
POSTGRES_PORT: "5432"
POSTGRES_DB: insurance
POSTGRES_USER: datagen
POSTGRES_SCHEMA: insurance
POSTGRES_SSLMODE: disable
OPENSHIFT_CONSOLE_URL: https://console-openshift-console.apps.example.com
KAFKA_ENABLED: "true"
KAFKA_BOOTSTRAP_SERVERS: kafka.confluent.svc.cluster.local:9071
KAFKA_SASL_CREDENTIALS_FILE: /etc/datagen-kafka/plain.txt
KAFKA_SECURITY_PROTOCOL: SASL_SSL
KAFKA_SSL_CA_LOCATION: /etc/datagen-ca/tls.crt
REQUESTS_CA_BUNDLE: /etc/datagen-ca/tls.crt
KAFKA_MESSAGE_FORMAT: avro
KAFKA_SCHEMA_REGISTRY_URL: https://schemaregistry.confluent.svc.cluster.local:8081
KAFKA_PARTITIONS: "3"
KAFKA_REPLICATION_FACTOR: "3"
KAFKA_MIN_ISR: "2"
CONNECT_URL: https://connect.confluent.svc.cluster.local:8083
CMF_URL: http://cmf-service.confluent.svc.cluster.local:80
CMF_ENVIRONMENT: insurance-demo
ORACLE_ENABLED: "false"
STREAM_SINKS: postgres
STREAM_CUSTOMERS: "5"
STREAM_UPDATES: "3"
STREAM_INTERVAL_SECONDS: "10"
STREAM_DURATION_SECONDS: "50"
STREAM_MAX_CUSTOMERS: "20000"
STREAM_LOCALE: en_US
STREAM_MISSING_EMAILS: "5"
STREAM_MALFORMED_EMAILS: "2"
STREAM_MISSING_MARITAL: "3"
STREAM_OUT_OF_RANGE_AGES: "1"
STREAM_SCHEMA_BREAKERS: "0.5"
MCP_WRITE: "true"
REALISTIC_DATA: "true"
```

| Setting | Change it? | Value here | What it changes |
|---|---|---|---|
| `POSTGRES_ENABLED` | no, fits this install | `true` | The generator writes customers and policies to PostgreSQL. With `false` this target is off and Debezium has nothing to read. |
| `POSTGRES_HOST` | no, fits this install | `postgres.confluent.svc.cluster.local` | Service name of the PostgreSQL that `scripts/install.sh` creates. |
| `POSTGRES_PORT` | no, fits this install | `5432` | Its port. |
| `POSTGRES_DB` | no, fits this install | `insurance` | Database the init Job creates for the insurance data. |
| `POSTGRES_USER` | no, fits this install | `datagen` | Role the generator writes with. Its password comes from the Secret `datagen-credentials`. |
| `POSTGRES_SCHEMA` | no, fits this install | `insurance` | Schema of the tables `customers` and `policies`. The Debezium connector reads this schema. |
| `POSTGRES_SSLMODE` | only for a TLS database | `disable` | `disable` because the PostgreSQL pod speaks plain text inside the cluster. Use `require` with a database that has TLS. |
| `OPENSHIFT_CONSOLE_URL` | optional | `https://console-openshift-console.apps.example.com` | Address of your OpenShift web console. With it the pod name in the top bar of the generator is a link to that pod. The example address leads nowhere; the generator works without it. |
| `KAFKA_ENABLED` | no, fits this install | `true` | The generator sends customers and policies straight to Kafka. With `false` only the path through PostgreSQL and Debezium is left. |
| `KAFKA_BOOTSTRAP_SERVERS` | no, fits this install | `kafka.confluent.svc.cluster.local:9071` | The internal listener of the Kafka brokers. |
| `KAFKA_SASL_CREDENTIALS_FILE` | no, fits this install | `/etc/datagen-kafka/plain.txt` | File with the Kafka login, mounted from the Secret `admin-kafka-cred`. |
| `KAFKA_SECURITY_PROTOCOL` | no, fits this install | `SASL_SSL` | `SASL_SSL`: the brokers want a login and TLS. Must match the listener. |
| `KAFKA_SSL_CA_LOCATION` | no, fits this install | `/etc/datagen-ca/tls.crt` | Certificate authority of the brokers, mounted from the Secret `ca-pair-sslcerts`. Without it the TLS connection is refused. |
| `REQUESTS_CA_BUNDLE` | no, fits this install | `/etc/datagen-ca/tls.crt` | The same certificate authority for the HTTPS calls to Schema Registry and Kafka Connect. |
| `KAFKA_MESSAGE_FORMAT` | optional | `avro` | `avro` sends with a schema from Schema Registry, which checks the shape of every message. `json` sends without a check. The Flink statements of this demo read Avro. |
| `KAFKA_SCHEMA_REGISTRY_URL` | no, fits this install | `https://schemaregistry.confluent.svc.cluster.local:8081` | Address of Schema Registry. Needed for `avro`. |
| `KAFKA_PARTITIONS` | optional | `3` | Partitions of a topic the generator creates. Existing topics keep theirs. |
| `KAFKA_REPLICATION_FACTOR` | optional | `3` | Copies of every partition for a topic the generator creates. Not more than the number of brokers (3). |
| `KAFKA_MIN_ISR` | optional | `2` | How many copies must confirm a write. With `2` of 3 one broker may be down. |
| `CONNECT_URL` | no, fits this install | `https://connect.confluent.svc.cluster.local:8083` | Address of Kafka Connect. The generator only reads the state of the Debezium connector there. |
| `CMF_URL` | no, fits this install | `http://cmf-service.confluent.svc.cluster.local:80` | Address of Confluent Manager for Apache Flink. The generator only reads the state of the SQL statements. |
| `CMF_ENVIRONMENT` | no, fits this install | `insurance-demo` | Flink environment whose statements it shows. |
| `ORACLE_ENABLED` | optional | `false` | `true` adds Oracle as a target. It also needs the `ORACLE_*` addresses and the passwords in the Secret `datagen-credentials`. |
| `STREAM_SINKS` | optional | `postgres` | Where the scheduled stream writes: `postgres`, `kafka`, `oracle`, separated by commas. |
| `STREAM_CUSTOMERS` | optional | `5` | New customers per round, each with one policy. |
| `STREAM_UPDATES` | optional | `3` | Existing rows changed per round in PostgreSQL. Each one is an update event of Debezium. |
| `STREAM_INTERVAL_SECONDS` | optional | `10` | Seconds between two rounds. |
| `STREAM_DURATION_SECONDS` | optional | `50` | How long one run of the CronJob keeps making rounds. It starts every minute, so stay below 60. |
| `STREAM_MAX_CUSTOMERS` | optional | `20000` | PostgreSQL keeps the newest customers up to this number; older ones are deleted, and Debezium sends a delete event for each. `0` keeps all. |
| `STREAM_LOCALE` | optional | `en_US` | Language of names, cities and values: `en_US` or `de`. |
| `STREAM_MISSING_EMAILS` | optional | `5` | Share of new customers without an e-mail address, in percent. |
| `STREAM_MALFORMED_EMAILS` | optional | `2` | Share with a malformed e-mail address. |
| `STREAM_MISSING_MARITAL` | optional | `3` | Share without a marital status. |
| `STREAM_OUT_OF_RANGE_AGES` | optional | `1` | Share with an age outside 18 to 90. |
| `STREAM_SCHEMA_BREAKERS` | optional | `0.5` | Share of Kafka customers sent with a text where the schema wants a number. Schema Registry refuses them: that is the demonstration. Only when `STREAM_SINKS` holds `kafka`. |
| `MCP_WRITE` | optional | `true` | `true` lets an AI assistant connected to `/mcp` start a round. `false` makes that interface read only. |
| `REALISTIC_DATA` | optional | `true` | `true` gives age, income, premium and claims realistic shapes. `false` uses evenly spread random values. |

After a change in the file, apply it and restart the pods:

```bash
STEP=app bash datagen/insurance/scripts/deploy.sh
```

Three things to know:

- **Passwords are not in this file.** They come from the Secrets `datagen-credentials` and `pg-credentials`, which the
  deploy script creates from `STACK_PASSWORD`.
- **The web page can change some values while it runs.** The `STREAM_*` values can be edited on the Live stream page,
  which writes them into this ConfigMap. Addresses saved on the Connections page are kept on the generator's volume and
  win over the ConfigMap until you press *Reset* there. `oc exec deploy/insurance-datagen -- python -m app.cli check-env`
  shows which values are in use and reports a misspelled name.
  The page has no login: add `ALLOW_UI_CONNECTIONS: "false"` to the ConfigMap to make it read only when the Route is
  reachable by people who should not change addresses.
- **The generator knows more settings** than this install sets (Oracle, Confluent Cloud, logging). All of them, with
  their defaults: [Configuration of the generator](https://aseelert.github.io/ibmas-datagen-insurance/configuration/).
<!-- settings:end -->

## The cluster

| | Needed | Why |
|---|---|---|
| **OpenShift** | 4.15 to 4.22 (Confluent for Kubernetes 3.4.1 supports these). Built and tested on 4.20 | the operators and their custom resources |
| **Worker nodes** | at least **3** schedulable workers | Kafka, the KRaft controllers and Connect put one pod per node, for safety |
| **CPU and memory** | about **20 CPU and 47 GiB** free across the workers (see below) | sum of the requests of all pods |
| **Storage** | a default storage class with about **110 GiB**, and **ReadWriteMany** for one small volume | Kafka keeps its data on volumes; the generator's 2 replicas share one 2 GiB volume |
| **cert-manager** | already installed | the Flink operator needs its certificates. It is not installed by this repository |
| **Your account** | cluster-admin | the install adds operators and their CRDs (cluster-wide) |
| **Internet from the cluster** | Docker Hub and Confluent Hub | images come from Docker Hub (anonymous limit: 100 pulls per 6 hours). Connect downloads its plugins from Confluent Hub at every start |

Check the version and the nodes:

```bash
oc version
oc get nodes -l node-role.kubernetes.io/worker
oc get storageclass                         # one should say (default)
oc get crd certificates.cert-manager.io     # cert-manager is there
oc auth can-i '*' '*' --all-namespaces      # "yes" = cluster-admin
```

### Where the CPU and memory go

The numbers are the *requests* from the manifests, so what the scheduler reserves. Real use is usually lower.

| Part | Pods | CPU | Memory |
|---|---|---|---|
| Kafka brokers | 3 | 3 | 9 GiB |
| KRaft controllers | 3 | 1.5 | 4.5 GiB |
| Schema Registry | 2 | 0.4 | 1 GiB |
| Connect (Debezium, Datagen) | 2 | 1 | 3 GiB |
| Control Center | 1 | 0.5 | 2 GiB |
| Confluent Manager for Flink, PostgreSQL, generator, Kafbat UI | about 6 | 1 | 3 GiB |
| **Flink SQL statements** | 8 streaming statements (2 retail, 6 insurance), 2 pods each | 12 | 24 GiB |
| **Total** | | **about 20** | **about 47 GiB** |

Flink is the largest part: every SQL statement gets its own small Flink cluster (a job manager and a task manager). The
lab where this was built has 4 workers with 37 CPU and 125 GiB each, so it had plenty of room. To go smaller, run fewer
statements: the retail demo alone needs 2. The optional `--kafka` feed of the insurance Flink setup adds 2 more.

## Your computer (or the bastion host)

You run the scripts from a Mac or Linux machine that can reach the cluster's API, or directly on the cluster's bastion
host.

| Tool | Version | Check it with |
|---|---|---|
| `oc` (OpenShift CLI) | matching your cluster | `oc version --client` |
| `helm` | 3.x | `helm version` |
| `bash`, `curl`, `git` | any current | already on macOS and Linux |
| `jq` | any current | `jq --version` |
| `python3` | any current (only the standard library is used) | `python3 --version` |
| `tmux` | optional, recommended on a bastion | a lost SSH connection does not stop the install |

Docker is **not** needed: the images are pulled by the cluster.

Next: [Start in 5 steps](start.md).
