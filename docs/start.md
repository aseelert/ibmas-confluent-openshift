# Start in 5 steps

Check first that you have [what you need](requirements.md): a cluster with room, cluster-admin, and `oc` and `helm` on
your computer or bastion. Everything below runs from a terminal.

## 1. Get the code

```bash
git clone https://github.com/aseelert/ibmas-confluent-openshift.git
cd ibmas-confluent-openshift
```

On a bastion host, start a `tmux` session first (`tmux new-session -A -s confluent`), so a lost SSH connection does not
stop the install.

## 2. Tell the scripts how to reach the cluster

```bash
cp env/cluster.env.example env/cluster.env
```

Open `env/cluster.env` and set **one** of the access modes, for example the API address and a token:

```bash title="env/cluster.env"
export OCP_API=https://api.my-cluster.example.com:6443
export OCP_TOKEN=sha256~your-token-from-the-web-console
```

On a bastion where `oc` is already logged in, you can skip this step. All the access modes are explained in
[What you need](requirements.md#access-one-setting-file).

**The insurance data generator needs no settings.** Its image comes ready-made from Docker Hub, and the deploy script
fills in the addresses of Kafka, Schema Registry, PostgreSQL, Connect and Flink for you.

## 3. Check the connection

```bash
source scripts/connect.sh && oc whoami && oc get nodes
```

You should see your user and the list of nodes. If not, the script tells you which setting is missing.

## 4. Install everything

```bash
scripts/cfctl create all
```

This installs the operators, Kafka, Schema Registry, Control Center, Connect with Debezium, PostgreSQL, Flink with
Confluent Manager for Flink, the Kafbat UI, the two demos and their Flink SQL. It starts the independent parts at the
same time and takes about **30 minutes**. Most of the waiting is Connect downloading its plugins and Flink starting one
small cluster per SQL statement.

You can run it again at any time: what already exists is kept. To install one part only, name it, for example
`scripts/cfctl create platform`. See [Install in detail](install.md) for every part.

## 5. Open the web pages

```bash
bash scripts/ui-access.sh
```

This prints the addresses and logins. The addresses end in your cluster's domain, for example
`https://controlcenter-confluent.apps.my-cluster.example.com`.

| What | OpenShift route | Login | What it is for |
|---|---|---|---|
| Control Center | `controlcenter` | `admin` / `confluent` | the Confluent web console: cluster, topics, connectors |
| Kafbat UI | `kafka-ui` | `admin` / `confluent` | look into topics, messages and schemas (read only) |
| Insurance generator | `insurance-datagen` | none | create customers, watch them travel, validate the pipeline |
| CMF | `cmf` | none | Confluent Manager for Flink: the Flink SQL statements |

All passwords of the lab are `confluent` unless you set `STACK_PASSWORD` before the install
([Passwords](PASSWORDS.md)).

If the `*.apps` addresses do not open from your computer, your DNS does not know them. Ask for the router address, or
add the names to `/etc/hosts` (see [Install in detail](install.md#urls)).

Continue with [Check that it works](verify.md).

## When you are done

```bash
scripts/cfctl delete all
```

This removes everything in the right order, including the data. Read [Deleting safely](DELETE.md) first if the cluster is
shared.
