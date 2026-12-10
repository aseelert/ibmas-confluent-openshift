"""Kafka sink (JSON or Avro with Schema Registry) plus cluster validation helpers.

Fixes against the original producer:
  * delivery failures are counted (the original returned success after flush() even when every message failed);
  * message.timeout.ms 5 s -> 30 s, idempotent producer, acks=all, a full local queue is drained instead of failing the record;
  * topics are created with the configured partitions / replication factor / min.insync.replicas (original: always RF 1, 1 partition);
  * the connectivity probe uses the client metadata instead of a raw socket to the first broker (broke with SASL/TLS, IPv6, routes);
  * German CSV dates (dd.mm.yyyy) are no longer sent to Kafka: records are canonical (ISO dates, English field names);
  * the message key is the customer id (partitioning per customer, compaction possible), the original sent no key.
"""
import json
import threading
import time
import uuid
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from .. import tls
from ..config import settings
from .base import WriteResult

log = structlog.get_logger()

CUSTOMER_SCHEMA = {"type": "record", "name": "Customer", "namespace": "com.ibm.insurance", "fields": [
    {"name": "CustID", "type": "int"}, {"name": "FirstName", "type": "string"}, {"name": "LastName", "type": "string"},
    {"name": "Gender", "type": "string"}, {"name": "DateOfBirth", "type": "string"}, {"name": "StreetAddress", "type": "string"},
    {"name": "City", "type": "string"}, {"name": "PhoneNumber", "type": "string"},
    {"name": "EmailAddress", "type": ["null", "string"], "default": None},
    {"name": "MaritalStatus", "type": ["null", "string"], "default": None}, {"name": "Occupation", "type": "string"},
    {"name": "DateJoined", "type": "string"}, {"name": "AnnualIncome", "type": "double"}, {"name": "HealthStatus", "type": "string"},
    {"name": "PreferredContact", "type": "string"}, {"name": "Governance", "type": ["null", "string"], "default": None}]}
POLICY_SCHEMA = {"type": "record", "name": "Policy", "namespace": "com.ibm.insurance", "fields": [
    {"name": "ContractID", "type": "int"}, {"name": "CustID", "type": "int"}, {"name": "PolicyType", "type": "string"},
    {"name": "PolicyStartDate", "type": "string"}, {"name": "PolicyEndDate", "type": "string"},
    {"name": "PremiumAmount", "type": "double"}, {"name": "CoverageAmount", "type": "double"}, {"name": "Deductible", "type": "double"},
    {"name": "PolicyStatus", "type": "string"}, {"name": "ClaimCount", "type": "int"}, {"name": "LastPaymentDate", "type": "string"},
    {"name": "InsurerName", "type": "string"}, {"name": "PaymentFrequency", "type": "string"}, {"name": "SpecialBenefits", "type": "string"}]}
STR_FIELDS = {"FirstName", "LastName", "Gender", "DateOfBirth", "StreetAddress", "City", "PhoneNumber", "Occupation", "DateJoined",
              "HealthStatus", "PreferredContact", "PolicyType", "PolicyStartDate", "PolicyEndDate", "PolicyStatus",
              "LastPaymentDate", "InsurerName", "PaymentFrequency", "SpecialBenefits"}
OPT_FIELDS = {"EmailAddress", "MaritalStatus", "Governance"}


def client_config(client_id: str, s=None) -> dict[str, Any]:
    """librdkafka configuration from the settings. `s` is only passed by the connection probe (a candidate that is not saved yet)."""
    s = s or settings
    cfg: dict[str, Any] = {"bootstrap.servers": s.KAFKA_BOOTSTRAP_SERVERS, "client.id": client_id,
                           "security.protocol": s.KAFKA_SECURITY_PROTOCOL, "socket.timeout.ms": 10000}
    if s.KAFKA_SASL_USERNAME and s.KAFKA_SASL_PASSWORD:
        cfg.update({"sasl.mechanism": s.KAFKA_SASL_MECHANISM or "PLAIN", "sasl.username": s.KAFKA_SASL_USERNAME,
                    "sasl.password": s.KAFKA_SASL_PASSWORD})
    if s.KAFKA_SSL_CA_LOCATION:
        cfg["ssl.ca.location"] = s.KAFKA_SSL_CA_LOCATION
    return cfg


def schema_registry_client(s=None):
    s = s or settings
    tls.install()
    from confluent_kafka.schema_registry import SchemaRegistryClient
    conf = {"url": s.KAFKA_SCHEMA_REGISTRY_URL}
    if s.KAFKA_SSL_CA_LOCATION:
        conf["ssl.ca.location"] = s.KAFKA_SSL_CA_LOCATION
    if s.schema_registry_auth:
        conf["basic.auth.user.info"] = s.schema_registry_auth
    return SchemaRegistryClient(conf)


def avro_record(record: dict[str, Any], fields: list[dict]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for f in fields:
        n, v = f["name"], record.get(f["name"])
        if n in OPT_FIELDS:
            out[n] = None if v in (None, "") else str(v)
        elif n in STR_FIELDS:
            out[n] = "" if v is None else str(v)
        elif f["type"] == "int":
            if v in (None, ""):
                raise ValueError(f"field {n} is required")
            out[n] = int(v)
        else:
            if v in (None, ""):
                raise ValueError(f"field {n} is required")
            out[n] = float(v)
    return out


class KafkaSink:
    name = "kafka"

    def __init__(self, message_format: str | None = None):
        self.enabled = settings.KAFKA_ENABLED
        self.message_format = (message_format or settings.KAFKA_MESSAGE_FORMAT).lower()
        self.error: str | None = None
        self._producer: Producer | None = None
        self._admin: AdminClient | None = None
        self._ser: dict[str, Any] = {}
        if self.message_format not in {"json", "avro"}:
            self.error = "message format must be json or avro"

    # ---- clients -------------------------------------------------------------------------------------------------
    @property
    def admin(self) -> AdminClient:
        if self._admin is None:
            self._admin = AdminClient(client_config("datagen-admin"))
        return self._admin

    def _get_producer(self) -> Producer:
        if self._producer is None:
            cfg = client_config(f"datagen-{settings.POD_NAME}")
            cfg.update({"enable.idempotence": True, "acks": "all", "linger.ms": 20, "compression.type": "lz4",
                        "message.timeout.ms": 30000, "queue.buffering.max.messages": 200000})
            self._producer = Producer(cfg)
        return self._producer

    def _serializer(self, kind: str):
        if kind not in self._ser:
            from confluent_kafka.schema_registry.avro import AvroSerializer
            schema = CUSTOMER_SCHEMA if kind == "customers" else POLICY_SCHEMA
            self._ser[kind] = AvroSerializer(schema_registry_client(), json.dumps(schema))
        return self._ser[kind]

    # ---- connectivity and topics ---------------------------------------------------------------------------------
    def broker_count(self) -> int:
        return len(self.admin.list_topics(timeout=8).brokers)

    def test_connection(self) -> tuple[bool, str]:
        if not self.enabled:
            return False, "Kafka is not enabled (KAFKA_ENABLED=false)"
        if self.error:
            return False, self.error
        try:
            md = self.admin.list_topics(timeout=8)
            return True, f"Connected to Kafka, cluster {md.cluster_id}, {len(md.brokers)} broker(s)"
        except Exception as e:
            return False, f"Kafka connection failed: {e}"

    def ensure_topics(self, topics: list[str]) -> tuple[bool, str]:
        if not settings.KAFKA_AUTO_CREATE_TOPICS:
            return True, "topic auto-creation disabled"
        md = self.admin.list_topics(timeout=8)
        missing = [t for t in topics if t not in md.topics]
        if not missing:
            return True, "topics exist"
        rf = max(1, min(settings.KAFKA_REPLICATION_FACTOR, len(md.brokers)))
        isr = max(1, min(settings.KAFKA_MIN_ISR, rf))
        futures = self.admin.create_topics([NewTopic(t, settings.KAFKA_PARTITIONS, rf, config={"min.insync.replicas": str(isr)})
                                            for t in missing])
        errs = []
        for t, f in futures.items():
            try:
                f.result(timeout=20)
            except KafkaException as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    errs.append(f"{t}: {e}")
        return (not errs), ("; ".join(errs) if errs else f"created {missing} (partitions={settings.KAFKA_PARTITIONS}, rf={rf}, min.isr={isr})")

    # ---- writing -------------------------------------------------------------------------------------------------
    def _send(self, topic: str, kind: str, records: list[dict], id_field: str, fields: list[dict]) -> tuple[int, list[str]]:
        prod = self._get_producer()
        lock = threading.Lock()
        state = {"ok": 0, "errors": []}

        def on_delivery(err, msg):
            with lock:
                if err is not None:
                    state["errors"].append(f"{msg.topic()}[{msg.partition()}]: {err}")
                else:
                    state["ok"] += 1

        from confluent_kafka.serialization import MessageField, SerializationContext
        for r in records:
            try:
                value = (self._serializer(kind)(avro_record(r, fields), SerializationContext(topic, MessageField.VALUE))
                         if self.message_format == "avro" else json.dumps(r, ensure_ascii=False).encode())
            except Exception as e:
                state["errors"].append(f"serialize {id_field}={r.get(id_field)}: {e}")
                continue
            while True:
                try:
                    prod.produce(topic, value=value, key=str(r[id_field]).encode(), on_delivery=on_delivery)
                    break
                except BufferError:
                    prod.poll(0.5)          # local queue full: let delivery reports drain it
            prod.poll(0)
        remaining = prod.flush(60)
        if remaining:
            state["errors"].append(f"{remaining} message(s) not delivered after 60 s")
        return state["ok"], state["errors"]

    def write(self, customers: list[dict], policies: list[dict], locale: str = "en_US") -> WriteResult:
        if not self.enabled:
            return WriteResult(self.name, False, message="Kafka is not enabled (KAFKA_ENABLED=false)")
        if self.error:
            return WriteResult(self.name, False, message=self.error)
        try:
            ok, msg = self.ensure_topics([settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC])
            if not ok:
                return WriteResult(self.name, False, message=f"Topic setup failed: {msg}")
            c_ok, c_err = self._send(settings.KAFKA_CUSTOMER_TOPIC, "customers", customers, "CustID", CUSTOMER_SCHEMA["fields"])
            p_ok, p_err = self._send(settings.KAFKA_POLICY_TOPIC, "policies", policies, "ContractID", POLICY_SCHEMA["fields"])
            errors = c_err + p_err
            return WriteResult(self.name, not errors and c_ok == len(customers) and p_ok == len(policies), c_ok, p_ok,
                               f"{c_ok}/{len(customers)} customers and {p_ok}/{len(policies)} policies delivered as {self.message_format.upper()}",
                               errors)
        except Exception as e:
            log.error("kafka_write_failed", error=str(e))
            return WriteResult(self.name, False, message=f"Kafka write failed: {e}", errors=[str(e)])

    # ---- validation helpers --------------------------------------------------------------------------------------
    def canary_roundtrip(self, timeout: float = 20.0) -> tuple[bool, str, float]:
        """Produce one message to the canary topic and read it back with a fresh consumer group: proves produce, fetch, ACLs, listeners."""
        topic, token = settings.KAFKA_CANARY_TOPIC, uuid.uuid4().hex
        ok, msg = self.ensure_topics([topic])
        if not ok:
            return False, f"cannot create canary topic: {msg}", 0.0
        cfg = client_config("datagen-canary")
        cfg.update({"group.id": f"datagen-canary-{token[:8]}", "auto.offset.reset": "latest", "enable.auto.commit": False})
        consumer = Consumer(cfg)
        try:
            ready = threading.Event()
            consumer.subscribe([topic], on_assign=lambda c, p: ready.set())
            end = time.time() + timeout
            while not ready.is_set() and time.time() < end:
                consumer.poll(0.2)
            if not ready.is_set():
                return False, "consumer did not get partitions assigned in time", 0.0
            t0 = time.time()
            prod = self._get_producer()
            prod.produce(topic, value=json.dumps({"token": token, "ts": t0}).encode(), key=b"canary")
            if prod.flush(15):
                return False, "canary message was not acknowledged by the brokers", 0.0
            while time.time() < end:
                m = consumer.poll(0.5)
                if m is None or m.error():
                    continue
                try:
                    if json.loads(m.value()).get("token") == token:
                        return True, "message produced, acknowledged and consumed", (time.time() - t0) * 1000
                except Exception:
                    continue
            return False, "canary message was produced but not consumed in time", 0.0
        finally:
            consumer.close()

    def describe_topics(self, topics: list[str]) -> dict[str, dict]:
        md = self.admin.list_topics(timeout=8)
        out: dict[str, dict] = {}
        res = {t: ConfigResource(ConfigResource.Type.TOPIC, t) for t in topics if t in md.topics}
        cfgs = {}
        if res:
            for r, f in self.admin.describe_configs(list(res.values())).items():
                try:
                    cfgs[r.name] = {k: v.value for k, v in f.result(timeout=10).items()}
                except Exception:
                    cfgs[r.name] = {}
        for t in topics:
            if t not in md.topics:
                out[t] = {"exists": False}
                continue
            parts = md.topics[t].partitions
            out[t] = {"exists": True, "partitions": len(parts),
                      "replication_factor": min((len(p.replicas) for p in parts.values()), default=0),
                      "min_isr": cfgs.get(t, {}).get("min.insync.replicas"),
                      "under_replicated": sum(1 for p in parts.values() if len(p.isrs) < len(p.replicas))}
        return out

    def topic_stats(self, topic: str) -> dict[str, Any]:
        """Message count (high - low watermark per partition) and the timestamp of the newest message."""
        cfg = client_config("datagen-stats")
        cfg.update({"group.id": f"datagen-stats-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
        c = Consumer(cfg)
        try:
            md = c.list_topics(topic, timeout=8)
            if topic not in md.topics or md.topics[topic].error:
                return {"exists": False}
            from confluent_kafka import TopicPartition
            count, newest_parts = 0, []
            for p in md.topics[topic].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=8)
                count += hi - lo
                if hi > lo:
                    newest_parts.append(TopicPartition(topic, p, hi - 1))
            newest = None
            for tp in newest_parts:
                c.assign([tp])
                m = c.poll(3)
                if m and not m.error() and m.timestamp()[1] > 0:
                    newest = max(newest or 0, m.timestamp()[1])
            return {"exists": True, "messages": count, "newest_ms": newest,
                    "age_seconds": round(time.time() - newest / 1000, 1) if newest else None}
        finally:
            c.close()
