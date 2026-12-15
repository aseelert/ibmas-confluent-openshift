# What you need

This demo installs a real, multi-node Confluent Platform. It needs an OpenShift cluster with some room, and a computer
from which you run the install scripts. If you only want to try the demo on your laptop, use the
[Docker variant](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) instead.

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

## Access: one setting file

The scripts log in by themselves. Copy the example and fill in **one** way to reach the cluster:

```bash
cp env/cluster.env.example env/cluster.env
```

| Your situation | Set in `env/cluster.env` | Example |
|---|---|---|
| On the bastion, `oc` is already logged in | nothing | |
| You have a kubeconfig file | `KUBECONFIG` | `export KUBECONFIG=$HOME/.kube/my-cluster.kubeconfig` |
| You have the API address and a token | `OCP_API`, `OCP_TOKEN` | `export OCP_API=https://api.my-cluster.example.com:6443` |
| … or a user and password | `OCP_API`, `OCP_USER`, `OCP_PASSWORD` | `export OCP_USER=kubeadmin` |
| Optional: one password for every account of the demo | `STACK_PASSWORD` | `export STACK_PASSWORD=confluent` (the default) |

`env/cluster.env` is ignored by git, so your token never gets committed. Get a token in the web console: user menu →
*Copy login command*.

Next: [Start in 5 steps](start.md).
