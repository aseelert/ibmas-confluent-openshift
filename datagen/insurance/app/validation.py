"""End-to-end validation of the pipeline PostgreSQL -> Debezium (Connect) -> Kafka + Schema Registry -> Flink SQL (CMF) -> governance topics.

Every check returns {name, status: pass|warn|fail|skip, detail, ...}; the API and the CLI show them, the CLI exits non-zero on a fail.
Checks never raise: an unreachable component is a failed check, not a crashed validation.
"""
import json
import time
from typing import Any, Callable

import requests
import structlog

from . import tls
from .config import settings
from .sinks.kafka import KafkaSink, client_config
from .sinks.postgres import PostgresSink, connect as pg_connect

log = structlog.get_logger()
Check = dict[str, Any]


def _c(name: str, status: str, detail: str = "", **extra) -> Check:
    return {"name": name, "status": status, "detail": detail, **extra}


def guarded(name: str, fn: Callable[[], list[Check]]) -> list[Check]:
    try:
        return fn()
    except Exception as e:
        return [_c(name, "fail", f"{type(e).__name__}: {e}")]


# ---- what every check means (shown in the UI before and after a run, and returned by the API) ---------------------------
# (name or name prefix ending in ".", short title, what it proves and why it matters). The first match wins.
AREAS: list[dict[str, Any]] = [
    {"id": "postgres", "label": "PostgreSQL", "needs": "POSTGRES_ENABLED",
     "about": "Is the database ready to be the source of the change stream?"},
    {"id": "kafka", "label": "Kafka", "needs": "KAFKA_ENABLED",
     "about": "Are the brokers healthy, do the topics exist, and does a message really get through?"},
    {"id": "schema_registry", "label": "Schema Registry", "needs": "KAFKA_SCHEMA_REGISTRY_URL",
     "about": "Are the schemas of the topics registered and protected against breaking changes?"},
    {"id": "connect", "label": "Kafka Connect", "needs": "CONNECT_URL",
     "about": "Is the Debezium connector running that copies the changes from PostgreSQL into Kafka?"},
    {"id": "flink", "label": "Flink SQL", "needs": "CMF_URL",
     "about": "Are the statements running that merge, check and aggregate the data?"},
    {"id": "reconcile", "label": "Numbers across the stages", "needs": "PostgreSQL and Kafka",
     "about": "Did every row arrive? Counts in the database are compared with the events in each topic."},
]
CATALOG: list[tuple[str, str, str, str]] = [
    ("postgres", "postgres.connect", "Login", "The generator can log in with the configured user."),
    ("postgres", "postgres.wal_level", "Logical decoding",
     "wal_level must be logical. Otherwise PostgreSQL does not write the row changes that Debezium reads."),
    ("postgres", "postgres.replica_identity", "Old row in updates",
     "REPLICA IDENTITY FULL puts the row as it was before the change into every update and delete event. "
     "Without it a consumer sees the new values but not what changed."),
    ("postgres", "postgres.publication", "Publication", "The publication lists the tables Debezium is allowed to read."),
    ("postgres", "postgres.slot", "Replication slot",
     "The slot remembers how far Debezium has read. An inactive slot makes PostgreSQL keep its log on disk until the disk is full."),
    ("postgres", "postgres.counts", "Rows", "How many customers and policies are in the tables right now."),
    ("postgres", "postgres.integrity", "Every policy has a customer", "A policy without its customer would break every join."),
    ("postgres", "generator.last_run", "Last streaming round",
     "A successful round less than two minutes ago means the CronJob is alive."),
    ("kafka", "kafka.connect", "Login", "The producer can reach the brokers and log in."),
    ("kafka", "kafka.brokers", "Brokers", "There are enough brokers for the configured replication factor."),
    ("kafka", "topic.", "Topic health", "The topic exists, has its replicas, and no partition is under-replicated."),
    ("kafka", "kafka.canary", "Round-trip message",
     "Writes one small test message to the health-check topic and reads it back with a new consumer group. This proves "
     "producing, the listener address the brokers hand out, the access rules and fetching in one go. "
     "It is the only check that writes something; switch it off for a strictly read-only validation."),
    ("schema_registry", "schema_registry.reachable", "Reachable", "The registry answers and lists its subjects."),
    ("schema_registry", "schema_registry.compatibility", "Compatibility mode",
     "With NONE a producer could register any schema and break every reader. BACKWARD is the usual protection."),
    ("schema_registry", "schema.", "Registered schema", "The value schema of the topic, with its version and id."),
    ("connect", "connect.connector", "Debezium connector", "The connector and all of its tasks are RUNNING."),
    ("flink", "flink.", "Statement", "Table definitions must be COMPLETED, the continuous INSERT statements RUNNING."),
    ("reconcile", "reconcile.cdc.", "Database rows and change topic",
     "The change topic must hold at least as many events as the table has rows: the first snapshot, every insert and every "
     "update is one event. Fewer events means Debezium is behind or lost data."),
    ("reconcile", "reconcile.curated.", "Database rows and curated topic",
     "The merged topic that Flink writes should hold about as many events as there are rows."),
    ("reconcile", "reconcile.governance", "Planted defects and found violations",
     "The generator knows how many customers it planted a defect in. Flink finds violations with its own rules on the real "
     "fields. The two counts are compared here: the answer key against the result."),
    ("reconcile", "reconcile.freshness", "End-to-end delay",
     "How many seconds the newest change in PostgreSQL is ahead of the newest event in Kafka."),
]


def explain(name: str) -> tuple[str, str]:
    for _, key, title, why in CATALOG:
        if name == key or (key.endswith(".") and name.startswith(key)):
            return title, why
    return name, ""


def catalog() -> list[dict[str, Any]]:
    """The areas with their checks, for the page before a validation has run."""
    return [{**a, "checks": [{"name": key, "title": title, "why": why} for area, key, title, why in CATALOG if area == a["id"]]}
            for a in AREAS]


# ---- PostgreSQL ------------------------------------------------------------------------------------------------------
def check_postgres() -> list[Check]:
    pg = PostgresSink()
    if not pg.enabled:
        return [_c("postgres", "skip", "POSTGRES_ENABLED=false")]
    ok, msg = pg.test_connection()
    out = [_c("postgres.connect", "pass" if ok else "fail", msg)]
    if not ok:
        return out
    s = settings.POSTGRES_SCHEMA
    with pg_connect() as conn:
        wal = conn.execute("SHOW wal_level").fetchone()[0]
        out.append(_c("postgres.wal_level", "pass" if wal == "logical" else "fail",
                      f"wal_level={wal}" + ("" if wal == "logical" else " (Debezium needs logical)")))
        ri = dict(conn.execute("""SELECT c.relname, c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                                  WHERE n.nspname=%s AND c.relname IN ('customers','policies')""", (s,)).fetchall())
        bad = [t for t, r in ri.items() if r != "f"]
        out.append(_c("postgres.replica_identity", "pass" if ri and not bad else "warn",
                      "REPLICA IDENTITY FULL on customers and policies" if not bad else f"not FULL on {bad}: update/delete events lack the old row"))
        pub = conn.execute("SELECT puballtables FROM pg_publication WHERE pubname=%s", (settings.PUBLICATION_NAME,)).fetchone()
        tabs = [r[0] for r in conn.execute("SELECT tablename FROM pg_publication_tables WHERE pubname=%s", (settings.PUBLICATION_NAME,))]
        out.append(_c("postgres.publication", "pass" if pub and {"customers", "policies"} <= set(tabs) else "fail",
                      f"{settings.PUBLICATION_NAME} covers {tabs}" if pub else f"publication {settings.PUBLICATION_NAME} missing (run init-db)"))
        slot = conn.execute("SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name=%s",
                            (settings.SLOT_NAME,)).fetchone()
        if slot is None:
            out.append(_c("postgres.slot", "warn", f"slot {settings.SLOT_NAME} does not exist yet (the connector creates it)"))
        else:
            lag_mb = round((slot[1] or 0) / 1048576, 2)
            out.append(_c("postgres.slot", "pass" if slot[0] and lag_mb < 100 else "warn",
                          f"slot active={slot[0]}, unconsumed WAL {lag_mb} MB" + ("" if slot[0] else " (inactive slot keeps WAL on disk!)")))
        cnt = conn.execute(f"SELECT (SELECT count(*) FROM {s}.customers), (SELECT count(*) FROM {s}.policies)").fetchone()
        orphans = conn.execute(f"SELECT count(*) FROM {s}.policies p LEFT JOIN {s}.customers c USING (cust_id) WHERE c.cust_id IS NULL").fetchone()[0]
        out.append(_c("postgres.counts", "pass" if cnt[0] else "warn", f"customers={cnt[0]}, policies={cnt[1]}", customers=cnt[0], policies=cnt[1]))
        out.append(_c("postgres.integrity", "pass" if orphans == 0 else "fail", f"{orphans} policies without a customer"))
        last = conn.execute(f"SELECT started_at, ok, pod, error, extract(epoch from now()-started_at) FROM {s}.generator_runs ORDER BY run_id DESC LIMIT 1").fetchone()
        if last:
            age = round(last[4])
            out.append(_c("generator.last_run", "pass" if last[1] and age < 120 else "warn",
                          f"{age} s ago on {last[2]}, ok={last[1]}" + (f", error: {last[3]}" if last[3] else "")))
        else:
            out.append(_c("generator.last_run", "warn", "no generator run recorded yet"))
    return out


# ---- Kafka and Schema Registry ---------------------------------------------------------------------------------------------
def check_kafka(kafka: KafkaSink | None = None, canary: bool = True) -> list[Check]:
    kafka = kafka or KafkaSink()
    if not kafka.enabled:
        return [_c("kafka", "skip", "KAFKA_ENABLED=false")]
    ok, msg = kafka.test_connection()
    out = [_c("kafka.connect", "pass" if ok else "fail", msg)]
    if not ok:
        return out
    nb = kafka.broker_count()
    out.append(_c("kafka.brokers", "pass" if nb >= settings.KAFKA_REPLICATION_FACTOR else "warn",
                  f"{nb} broker(s), configured replication factor {settings.KAFKA_REPLICATION_FACTOR}"))
    topics = [settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC, settings.CDC_CUSTOMER_TOPIC, settings.CDC_POLICY_TOPIC,
              settings.CURATED_CUSTOMER_TOPIC, settings.CURATED_POLICY_TOPIC, settings.GOVERNANCE_TOPIC, settings.AGGREGATE_TOPIC]
    for t, d in kafka.describe_topics(topics).items():
        if not d["exists"]:
            out.append(_c(f"topic.{t}", "warn", "does not exist"))
            continue
        healthy = d["under_replicated"] == 0
        rf_ok = d["replication_factor"] >= min(3, nb)
        out.append(_c(f"topic.{t}", "pass" if healthy and rf_ok else "warn",
                      f"{d['partitions']} partitions, RF {d['replication_factor']}, min.isr {d['min_isr']}, under-replicated {d['under_replicated']}"))
    if canary:
        ok, msg, ms = kafka.canary_roundtrip()
        out.append(_c("kafka.canary", "pass" if ok else "fail", msg + (f" in {ms:.0f} ms" if ok else "")))
    return out


def check_schema_registry() -> list[Check]:
    url = settings.KAFKA_SCHEMA_REGISTRY_URL
    if not url:
        return [_c("schema_registry", "skip", "KAFKA_SCHEMA_REGISTRY_URL not set")]
    auth = tuple(settings.schema_registry_auth.split(":", 1)) if settings.schema_registry_auth else None
    r = tls.session().get(f"{url}/subjects", timeout=8, auth=auth)
    r.raise_for_status()
    subjects = r.json()
    out = [_c("schema_registry.reachable", "pass", f"{len(subjects)} subject(s)")]
    mode = tls.session().get(f"{url}/config", timeout=8, auth=auth).json().get("compatibilityLevel", "?")
    out.append(_c("schema_registry.compatibility", "pass" if mode != "NONE" else "warn", f"global compatibility {mode}"))
    for topic in (settings.CDC_CUSTOMER_TOPIC, settings.CDC_POLICY_TOPIC, settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC):
        subj = f"{topic}-value"
        if subj in subjects:
            v = tls.session().get(f"{url}/subjects/{subj}/versions/latest", timeout=8, auth=auth).json()
            out.append(_c(f"schema.{subj}", "pass", f"version {v['version']}, id {v['id']}, {v.get('schemaType', 'AVRO')}"))
        else:
            out.append(_c(f"schema.{subj}", "skip", "not registered (topic unused or JSON)"))
    return out


# ---- Connect and Flink -----------------------------------------------------------------------------------------------------
def check_connect() -> list[Check]:
    if not settings.CONNECT_URL:
        return [_c("connect", "skip", "CONNECT_URL not set")]
    r = tls.session().get(f"{settings.CONNECT_URL}/connectors/{settings.CONNECTOR_NAME}/status", timeout=10)
    if r.status_code == 404:
        return [_c("connect.connector", "fail", f"connector {settings.CONNECTOR_NAME} not found (oc apply -f openshift/connector.yaml)")]
    r.raise_for_status()
    st = r.json()
    tasks = [t["state"] for t in st.get("tasks", [])]
    ok = st["connector"]["state"] == "RUNNING" and tasks and all(t == "RUNNING" for t in tasks)
    detail = f"connector {st['connector']['state']}, tasks {tasks}"
    failed = [t.get("trace", "")[:200] for t in st.get("tasks", []) if t["state"] == "FAILED"]
    return [_c("connect.connector", "pass" if ok else "fail", detail + (f" - {failed[0]}" if failed else ""))]


def check_flink() -> list[Check]:
    if not settings.CMF_URL:
        return [_c("flink", "skip", "CMF_URL not set")]
    r = tls.session().get(f"{settings.CMF_URL}/cmf/api/v1/environments/{settings.CMF_ENVIRONMENT}/statements", timeout=15, verify=False)
    r.raise_for_status()
    items = [s for s in r.json().get("items", []) if s["metadata"]["name"].startswith(settings.FLINK_STATEMENT_PREFIX)]
    if not items:
        return [_c("flink.statements", "fail", f"no statements with prefix {settings.FLINK_STATEMENT_PREFIX!r} in {settings.CMF_ENVIRONMENT} (run scripts/flink-setup.sh)")]
    out = []
    for s in items:
        phase = s.get("status", {}).get("phase", "?")
        streaming = s["metadata"]["name"].count("create") == 0
        good = phase == "RUNNING" if streaming else phase in ("COMPLETED", "RUNNING")
        out.append(_c(f"flink.{s['metadata']['name']}", "pass" if good else "fail", f"phase {phase} - {s.get('status', {}).get('detail') or ''}".strip(" -")))
    return out


# ---- Reconciliation: do the numbers match across the stages? ---------------------------------------------------------------------
def _topic_count(kafka: KafkaSink, topic: str) -> int | None:
    st = kafka.topic_stats(topic)
    return st.get("messages") if st.get("exists") else None


def reconcile(kafka: KafkaSink | None = None) -> list[Check]:
    """Postgres rows vs CDC topic vs curated topic; governance flags vs governance topic. Topics are append-only change logs
    (inserts + updates + the initial snapshot), so we compare with >= and report the ratio instead of demanding equality."""
    kafka = kafka or KafkaSink()
    pg = PostgresSink()
    if not (kafka.enabled and pg.enabled):
        return [_c("reconcile", "skip", "needs both KAFKA_ENABLED and POSTGRES_ENABLED")]
    s = settings.POSTGRES_SCHEMA
    with pg_connect() as conn:
        n_c = conn.execute(f"SELECT count(*) FROM {s}.customers").fetchone()[0]
        n_p = conn.execute(f"SELECT count(*) FROM {s}.policies").fetchone()[0]
        gov_rows = conn.execute(f"SELECT count(*) FROM {s}.customers WHERE governance <> ''").fetchone()[0]
        newest = conn.execute(f"SELECT max(updated_at) FROM {s}.customers").fetchone()[0]
    out: list[Check] = []
    for label, db_n, topic in (("customers", n_c, settings.CDC_CUSTOMER_TOPIC), ("policies", n_p, settings.CDC_POLICY_TOPIC)):
        k = _topic_count(kafka, topic)
        if k is None:
            out.append(_c(f"reconcile.cdc.{label}", "fail", f"topic {topic} does not exist - Debezium has not produced anything"))
        elif k >= db_n:
            out.append(_c(f"reconcile.cdc.{label}", "pass", f"PostgreSQL {db_n} rows, CDC topic {topic} holds {k} events", db=db_n, topic=k))
        else:
            out.append(_c(f"reconcile.cdc.{label}", "fail", f"PostgreSQL has {db_n} rows but topic {topic} only {k} events: CDC is behind or lost data", db=db_n, topic=k))
    for label, db_n, topic in (("customers", n_c, settings.CURATED_CUSTOMER_TOPIC), ("policies", n_p, settings.CURATED_POLICY_TOPIC)):
        k = _topic_count(kafka, topic)
        out.append(_c(f"reconcile.curated.{label}", "skip" if k is None else ("pass" if k >= db_n * 0.9 else "warn"),
                      f"topic {topic} does not exist (Flink merge not running)" if k is None else f"{k} events vs {db_n} rows in PostgreSQL"))
    g = _topic_count(kafka, settings.GOVERNANCE_TOPIC)
    out.append(_c("reconcile.governance", "skip" if g is None else ("pass" if g >= gov_rows else "warn"),
                  f"topic {settings.GOVERNANCE_TOPIC} does not exist (Flink governance statement not running)" if g is None
                  else f"{gov_rows} customers flagged in PostgreSQL, {g} violation events in Kafka (one event per violation per change)"))
    if newest is not None:
        st = kafka.topic_stats(settings.CDC_CUSTOMER_TOPIC)
        if st.get("newest_ms"):
            lag = round(newest.timestamp() - st["newest_ms"] / 1000, 1)
            out.append(_c("reconcile.freshness", "pass" if lag < 60 else "warn",
                          f"newest PostgreSQL change is {lag} s ahead of the newest CDC event (end-to-end latency)", lag_seconds=lag))
    return out


def run_all(canary: bool = True, scope: set[str] | None = None) -> dict[str, Any]:
    kafka = KafkaSink()
    steps = {"postgres": check_postgres, "kafka": lambda: check_kafka(kafka, canary), "schema_registry": check_schema_registry,
             "connect": check_connect, "flink": check_flink, "reconcile": lambda: reconcile(kafka)}
    if scope is None:
        scope = set(steps)
    elif not scope or scope - steps.keys():
        raise ValueError(f"Unknown validation scope. Choose from {', '.join(steps)}.")
    checks: list[Check] = []
    t0 = time.time()
    for name, fn in steps.items():
        if name in scope:
            for c in guarded(name, fn):
                c["group"] = name
                c["title"], c["why"] = explain(c["name"])
                checks.append(c)
    counts = {k: sum(1 for c in checks if c["status"] == k) for k in ("pass", "warn", "fail", "skip")}
    return {"ok": counts["pass"] > 0 and counts["fail"] == 0, "counts": counts, "checks": checks, "canary": canary,
            "canary_topic": settings.KAFKA_CANARY_TOPIC,
            "duration_ms": int((time.time() - t0) * 1000), "pod": settings.POD_NAME}
