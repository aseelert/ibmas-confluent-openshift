# Sizing: trial layout, bare minimum and real production

Written 2026-12-09. Purpose: remember how this demo is sized, how far it is from a supported size, and how to do a real per-node sizing for production.

Tags: **C** = confirmed on a docs page (URL in the sources list), **R** = rule of thumb or my own arithmetic, not stated by Confluent. Several docs pages were read only in part (about 100k of 140k characters), so check the page itself before you commit a budget.

## 1. Layout for the 30-day trial (production node counts, smaller pods)

Idea: keep the **number of replicas** at the production rule of thumb, shrink CPU, memory and disk. The trial is deleted and rebuilt every 30 days, so data is not kept (Postgres included). The sizes below are my proposal (R). They are applied in `manifests/` (committed layout); the live cluster still runs the old 1-controller / 2-broker layout until `recreate-platform.sh` is run.

| Component | Today | Trial layout | Requests (CPU / memory) | Limits (CPU / memory) | Data disk |
|---|---|---|---|---|---|
| KRaft controller | 1 | **3** (C: 3 to 5) | 0.5 / 1.5Gi | 1 / 2Gi | 5Gi |
| Kafka broker | 2 | **3** (C: 2 or fewer unsupported) | 1 / 3Gi | 2 / 4Gi | 20Gi |
| Schema Registry | 2 | 2 | as now | as now | none |
| Connect | 1 | **2** (C: 2) | 0.5 / 1.5Gi | 2 / 2.5Gi | none (plugin download) |
| Control Center | 1 | 1 | 0.5 / 2Gi | 2 / 3Gi | 10Gi + 10Gi Prometheus |
| CMF | 1 | 1 | 0.5 / 1Gi | 1 / 2Gi | 5Gi |
| Flink statement (per statement) | 1 JM + 1 TM | same | 1.5 CPU / 2.5Gi in total | | emptyDir |
| PostgreSQL | 1 | 1 | 0.5 / 1Gi | 1 / 2Gi | 5Gi |

Replication with 3 brokers: default RF 3, `min.insync.replicas` 2, unclean leader election off (R). Set the same RF on the Connect internal topics, the Iceberg control topic and the Flink output topics, so `fix-topic-replication.sh` is no longer needed.

Placement: `spec.oneReplicaPerNode: true` (anti-affinity, C), so you need **at least 3 schedulable worker nodes**. The requests above add up to about 20Gi of memory before Flink statements (R). Check the free allocatable memory with `cfctl status` before you create.

Going from 1 to 3 controllers needs a rebuild (`recreate-platform.sh` deletes the Kafka data).

## 2. Bare minimum versus production (CFK sizing table)

Source: CFK sizing page (C). "Minimum" is the smallest size the page gives for a production cluster, not a trial size. Our trial layout is below even that minimum.

| Component | Pods | CPU min / prod | Memory min / prod | Disk min / prod | Disk type |
|---|---|---|---|---|---|
| Broker | 3 | 4 / 24 | 16 / 64 GB | 1 TB / 12 TB | block SSD, XFS or ext4 |
| KRaft controller | 3 to 5 | 3 / 5 | 4 / 4 GB | 64 GB / 64 GB | SSD |
| Connect | 2 | 4 / 12 | 16 / 24 GB | 50 GB (plugins) | any |
| Schema Registry | 2 | 2 / 2 | 4 / 4 GB | none | none |
| Control Center | 1 | 4 / 8 (over 100k replicas) | 8 / 16 GB | 200 / 300 GB, 15 days retention | SSD |
| CMF | 1 | 3 | 4 GB | 10 GB (for up to 150 applications) | any |

Defaults to override: CFK pods get limits of 500m CPU and 512Mi memory if you set nothing (C). Always set `spec.podTemplate.resources`.

## 3. What the numbers really mean

**CPU, vCPU and SMT**
- Confluent's tables say "cores" (C). The pages never mention vCPU, hyper-threading, SMT, NUMA or clock speed (C). "CPU requirements are the same across platforms, so 12 CPUs on non-Kubernetes means 12 CPU units on Kubernetes" (C).
- A Kubernetes CPU is "1 physical core or 1 virtual core" (C). On x86 cloud and VMware nodes a virtual core is one hyperthread (R). So 24 "cores" can mean about 48 vCPU if you read the table as physical cores (R). Decide this once, write it down, and apply it the same way to every node. On IBM Power and s390x, SMT differs (R, unverified).
- More cores beat a faster clock; TLS raises CPU use a lot; Connect and Schema Registry are usually not CPU-bound (C).
- Avoid burstable instance types (AWS T2, T3, T3a, T4g) for sustained load because CPU credits run out (C).
- All nodes of a role should have identical hardware (C).

**Memory**
- Broker heap does not need more than 6 GB. The rest of RAM is file system cache (C). Confluent recommends 64 GB per broker; under 32 GB tends to hurt (C).
- CFK default heap is 50% of `requests.memory` for brokers (cap 32Gi), 80% for controllers, 100% for Connect, Schema Registry and Control Center (C). A 24Gi broker would get a 12 GB heap. Set `-Xms6g -Xmx6g` explicitly through `configOverrides.jvm` and leave the rest to page cache (C).
- Page cache counts toward the container memory cgroup but is reclaimable (R). Set memory request close to the limit so it is protected (R).

**Disk**
- XFS or ext4, mounted `noatime` (C). Do not share data disks with the OS or logs (C).
- SSD for KRaft controllers and Control Center (C). RAID 10 or JBOD are both allowed; RAID 5 is not recommended (C). Tiered Storage needs a single mount, so not JBOD (C).
- **NFS and other file-based NAS are to be avoided** (slower, variable latency, single point of failure). Block SAN is acceptable if you test it (C). The trial runs on `managed-nfs-storage`, which is therefore a lab-only choice. For production use block RWO storage such as Ceph RBD (ODF), LVM or local SSD, or a cloud disk (C: Confluent lists EBS, Azure Disk, GCE Disk, Ceph RBD, Portworx).
- StorageClass: `WaitForFirstConsumer`, `reclaimPolicy: Retain`, `allowVolumeExpansion: true` (C). Changing the class later is not automated, and volumes can grow but not shrink (C).
- OS: file descriptors at least 100,000, `vm.max_map_count` at least 262144, a 2 to 10 GB `/tmp` per pod (C).
- Not found in the docs: NVMe or IOPS figures, a KRaft metadata size beyond 64 GB SSD, a per-broker partition limit.

**Network:** 1 or 10 GbE is enough for most clusters, latency under 30 ms, NTP required (C). No bandwidth formula given (R below).

## 4. Real production sizing, step by step (R)

Inputs: ingest X MB/s, replication factor RF (3), retention R days, brokers N (at least 3), consumer groups C, TLS yes or no.

1. **Disk per broker** = X x 86400 x R x RF / N / 0.65 (about 35% headroom).
2. **Memory per broker** = 6 GB heap + page cache + about 2 GB overhead. Page cache at least X x 30 s / N (C: the 30 s rule), more for lagging or replaying consumers. Floor 32 GB, 64 GB is Confluent's standard.
3. **Network per broker**: in = X/N, replication out = X x (RF-1) / N, consumer out = C x X / N. Add them, apply 2x headroom.
4. **CPU per broker**: start at 8 (small, no TLS) to 24 (C: documented). Raise with TLS, many partitions or many connections.
5. **Node** = pod requests + reserve for kubelet, system and eviction (about 2 CPU and 4 to 8 GB, R). Example: broker pod 8 CPU / 24Gi means a node of 16 vCPU / 64 GB.
6. **Pod settings**: requests = limits with integer CPUs for brokers and controllers (Guaranteed QoS; avoids CFS throttling). With the static CPU Manager the CPUs become exclusive, which needs a node drain to enable (C).
7. **Node count**: hard anti-affinity for brokers and controllers, soft for Schema Registry, Connect and Control Center. Minimum 3 workers. Recommended 6: 3 tainted broker nodes in 3 zones plus 3 shared nodes. With exactly 3 broker nodes, draining one leaves its broker Pending (the other two keep `min.insync.replicas` 2), so add a fourth for maintenance (R).
8. **Load test**, then watch p99 request latency, disk IO and consumer lag. Adjust.

**Worked examples**

| Example | Disk / broker | RAM / broker | CPU / broker | Network / broker | Node |
|---|---|---|---|---|---|
| Small: 10 MB/s, 7 d, RF 3, N=3 | about 9.3 TB | 32 to 64 GB | 8 to 24 | 1 GbE is enough | 16 vCPU, 64 GB |
| Medium: 100 MB/s, 7 d, RF 3, N=6, 3 consumer groups | about 46 TB (12 disks of 4 TB, or more brokers) | 64 GB | 24 | about 100 MB/s, so 10 GbE | 32 vCPU, 128 GB |
| 20 MB/s, 7 d, RF 3, N=3, 5 groups | 18 to 20 TB | 24Gi pod (6 GB heap, 16 GB cache) | 8 | under 1 GbE | 16 vCPU, 64 GB |

## 5. Other components (R unless tagged)

| Component | Lab | Small prod | Medium prod | Grows with |
|---|---|---|---|---|
| Connect | 1 pod, 2 CPU, 4 GB, heap 1 to 2 GB | 2 pods, 4 CPU, 16 GB (C), heap 4 GB | 2 to 3 pods, 12 CPU, 24 GB (C), heap 4 to 8 GB | Debezium: one task per connector, row and transaction size. Iceberg sink: tasks up to topic partitions, buffer about rate x commit interval (default 5 min, C) per task |
| Schema Registry | 1 pod, 1 CPU, 1 to 2 GB | 2 pods, 2 CPU, 4 GB, heap 1 GB (C) | 2 to 3 pods, 2 to 4 CPU, 4 to 8 GB | number of schemas |
| Control Center | 2 CPU, 4 to 6 GB, 20 to 50 GB | 4 CPU, 8 GB, 200 GB SSD (C) | 8 CPU, 16 GB, 300 GB SSD (C) | replicas, retention (30 days doubles the disk, C) |
| CMF | 1 CPU, 2 GB, 5 GB | 3 CPU, 4 GB, 10 GB (C) | scale with applications | managed applications and statements |
| Flink SQL | JM 1 CPU 2 GB, TM 1 to 2 CPU 2 to 4 GB | JM 1 CPU 2 to 4 GB, 2 TM x 2 CPU 4 to 8 GB, SSD 20 to 50 GB | JM + standby, 4 to 8 TM x 4 CPU 16 GB, SSD 100+ GB | state size (regular joins and aggregates without TTL grow without bound), parallelism = Kafka partitions |
| PostgreSQL | 2 CPU, 4 GB, 20 GB | 4 CPU, 16 GB, SSD, separate WAL volume 50 to 100 GB | 8+ CPU, 32 GB, WAL 200+ GB | write rate, long transactions, a stopped connector |

Flink rule: about 1 CPU and 2 to 4 GB of process memory per slot. Checkpoints go to S3 or MinIO, not to pod storage. A 10 s checkpoint interval is too short for production and makes many small Iceberg files; 60 s or more.
Postgres: set `max_slot_wal_keep_size` as a hard cap, `max_replication_slots` above the number of connectors, and alert on slot lag (a stalled slot fills the WAL disk).

## 6. Pitfalls

- CPU limits on a JVM cause CFS throttling and GC stalls. Prefer request = limit with integer CPUs for brokers.
- Default heap is a percentage of the memory request, so a big request gives a big heap and little cache.
- Do not overcommit nodes that run brokers; taint them so Connect and Flink do not share them.
- A tmpfs `emptyDir` counts toward pod memory and is not reclaimed (C).
- Turning on `oneReplicaPerNode` on a live cluster rolls it (C).
- TLS, listener authentication, RBAC and the storage class cannot be added or changed on a running CFK cluster (C). Decide before the first production deploy, so the first build is also the last.

## 7. Open points

- Red Hat OpenShift pages on CPU Manager, Topology Manager and Performance Profile were not readable (403). Treat NUMA tuning as optional until you read them.
- Rack awareness, PodDisruptionBudgets and multi-AZ were not fetched: read the CFK pages `co-configure-rack-awareness` and `co-multi-az`.
- Connect, Flink and Postgres numbers above are mostly R. Validate with a load test.

## Sources

- https://docs.confluent.io/operator/current/co-plan-sizing.html
- https://docs.confluent.io/operator/current/co-plan-availability.html
- https://docs.confluent.io/operator/current/co-resources.html
- https://docs.confluent.io/operator/current/co-schedule-workloads.html
- https://docs.confluent.io/operator/current/co-storage.html
- https://docs.confluent.io/operator/current/co-scale-storage.html
- https://docs.confluent.io/platform/current/installation/system-requirements.html
- https://docs.confluent.io/platform/current/kafka/deployment.html
- https://docs.confluent.io/platform/current/kafka-metadata/kraft.html
- https://docs.confluent.io/control-center/current/installation/system-requirements.html
- https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/memory/mem_setup_tm/
- https://iceberg.apache.org/docs/latest/kafka-connect/
- https://kubernetes.io/docs/tasks/administer-cluster/reserve-compute-resources/
