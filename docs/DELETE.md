# Deleting the platform safely

## The problem

CFK resources (Connector, KafkaTopic, Schema, Kafka, Connect, ...) have a **finalizer**. The operator uses it to clean up the real object (connector in Connect, topic in Kafka) before the resource goes away.

If the operator or the cluster it talks to is deleted first, nobody can finish the finalizer. The namespace then stays in `Terminating` for ever.

## The rule

**Delete in this order, and never remove the operator while a resource still has a finalizer.**

1. Flink SQL, routes, Flink, Kafka UI
2. Connectors, KafkaTopics, Schemas (the operator, Connect and Kafka are still running)
3. Control Center, Schema Registry, Connect, Kafka, KRaft
4. Check: are any finalizers left? **No:** continue. **Yes:** stop and show the list
5. The operator
6. The namespace

`scripts/cfctl delete all` does exactly this. Steps 2 to 4 are in `scripts/lib/lifecycle.sh` (`drain`, `with_finalizers`, `del_operator`).

## If it stops at step 4

Nothing is hung yet, the operator still runs. Find out why:

```bash
scripts/unstick-namespace.sh            # list what has a finalizer (changes nothing)
oc describe <resource> -n confluent
oc logs deploy/confluent-operator -n confluent
```

Fix the cause and run the delete again.

## Last resort

```bash
FORCE=1 scripts/cfctl delete all        # strips the finalizers, external objects are NOT cleaned up
scripts/unstick-namespace.sh --fix      # same, for a namespace that is already Terminating
```

## Component cleanup

- `cfctl delete cdc` targets the retail Debezium connector, its two bronze topics and their schemas.
- `cfctl delete flinksql` targets the retail Flink statements and their output topics and schemas. The insurance statements use `insurance-sql-pool` in the separate `insurance-demo` environment.
- `scripts/reset-cdc-demo.sh` clears the retail connector offsets and resets its source tables. It leaves the PostgreSQL deployment, PVC and insurance database in place.
- A deletion timeout reports failure and keeps finalizers by default. `FORCE=1` explicitly allows finalizer removal during shared component or full teardown.
