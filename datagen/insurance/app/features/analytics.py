"""Streaming Analytics: a live look at the Kafka topics. It reads Kafka only, PostgreSQL is not needed.

GET /api/analytics/overview?minutes=15   events per second per topic over time, KPIs with the change since the last look,
                                         customers vs defective per source system (gold) and violations per rule (silver)
GET /api/analytics/topic/{key}?limit=15  the newest records of one topic, newest first

The rates come from a small sampler in this pod: a background thread reads the end offsets of the topics every few seconds
(metadata only, nothing is consumed) into a ring buffer in memory. It starts with the first request and stops when nobody asks
for a while. Every pod has its own buffer, a restart empties it. The gold topic and the tail of the violations topic are read
with a throwaway consumer group that never commits, each read is limited to a few seconds. An unreachable Kafka or a topic that
does not exist is an answer ({available: false, reason}), never an error.
"""
from __future__ import annotations

import datetime as dt
import decimal
import json
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import structlog
from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from .. import kube
from ..config import settings
from ..redact import scrub
from ..sinks.kafka import client_config, schema_registry_client
from .history import LABELS as RULE_LABELS, RULES

router = APIRouter()
log = structlog.get_logger()

SAMPLE_SECONDS = 5
MAX_MINUTES = 24 * 60
BUFFER_MAX = MAX_MINUTES * 60 // SAMPLE_SECONDS + 64      # 24 hours of samples
IDLE_STOP_SECONDS = 30 * 60                               # the sampler stops when nobody asked for this long
GAP_SECONDS = 60                                          # two samples further apart than this say nothing about the time between
READ_TIMEOUT = 3.0                                        # seconds for one read of one topic
CACHE_SECONDS = 3.0
POINTS = 90                                               # about this many points per chart
TAIL_VIOLATIONS = 1500
MAX_LIMIT = 50

# key -> (settings attribute, label, who writes it). Only these keys can be asked for.
TOPICS: dict[str, tuple[str, str, str]] = {
    "bronze_customers": ("CDC_CUSTOMER_TOPIC", "Bronze customers (CDC)", "Debezium, from PostgreSQL"),
    "bronze_policies": ("CDC_POLICY_TOPIC", "Bronze policies (CDC)", "Debezium, from PostgreSQL"),
    "direct_customers": ("KAFKA_CUSTOMER_TOPIC", "Direct customers", "the generator, straight to Kafka"),
    "direct_policies": ("KAFKA_POLICY_TOPIC", "Direct policies", "the generator, straight to Kafka"),
    "silver_customers": ("CURATED_CUSTOMER_TOPIC", "Silver customers", "Flink SQL, merge of CDC and direct"),
    "silver_policies": ("CURATED_POLICY_TOPIC", "Silver policies enriched", "Flink SQL, policy joined with customer"),
    "silver_violations": ("GOVERNANCE_TOPIC", "Silver violations", "Flink SQL, one record per broken rule"),
    "gold_quality": ("AGGREGATE_TOPIC", "Gold quality by source", "Flink SQL, one row per source system"),
}
_SECRET_FIELDS = ("password", "passwd", "secret", "token", "apikey", "api_key", "credential")


class Unavailable(Exception):
    """A read that cannot be done, with the sentence for the reader."""


def topic_name(key: str) -> str:
    return getattr(settings, TOPICS[key][0])


def _short(e: BaseException) -> str:
    return scrub((str(e).strip().splitlines() or [type(e).__name__])[0])[:200]


# =============================================================================================================================
# Reading Kafka. These three functions are the only ones that talk to the brokers; the tests replace them.
# =============================================================================================================================
def read_end_offsets(topics: list[str], timeout: float = READ_TIMEOUT) -> dict[str, int | None]:
    """Sum of the end offsets of all partitions per topic, None for a topic that does not exist. One metadata call, one offsets call."""
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import OffsetSpec
    admin = _admin()
    md = admin.list_topics(timeout=timeout)
    out: dict[str, int | None] = {}
    tps = []
    for t in topics:
        meta = md.topics.get(t)
        if meta is None or meta.error is not None:
            out[t] = None
        else:
            out[t] = 0
            tps += [TopicPartition(t, p) for p in meta.partitions]
    if tps:
        res = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=timeout)
        for tp, fut in res.items():
            out[tp.topic] = (out[tp.topic] or 0) + fut.result(timeout=timeout).offset
    return out


_admin_lock = threading.Lock()
_admin_client: Any = None


def _admin():
    global _admin_client
    with _admin_lock:
        if _admin_client is None:
            from confluent_kafka.admin import AdminClient
            _admin_client = AdminClient(client_config("datagen-analytics-admin"))
        return _admin_client


def _consume(topic: str, start: Callable[[int, int], int], timeout: float, cap: int) -> tuple[list[tuple], bool]:
    """Read from `start(low, high)` of every partition up to the end offsets of this moment, at most `cap` messages and `timeout` seconds.
    Returns ([(partition, offset, timestamp_ms, key_bytes, value_bytes)], complete). A throwaway group that never commits."""
    from confluent_kafka import Consumer, TopicPartition
    cfg = client_config("datagen-analytics")
    cfg.update({"group.id": f"datagen-analytics-{uuid.uuid4().hex[:10]}", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c = Consumer(cfg)
    try:
        md = c.list_topics(topic, timeout=timeout)
        meta = md.topics.get(topic)
        if meta is None or meta.error is not None:
            raise Unavailable(f"The topic {topic} does not exist yet.")
        end: dict[int, int] = {}
        tps = []
        for p in meta.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout, cached=False)
            if hi > lo:
                end[p] = hi
                tps.append(TopicPartition(topic, p, max(lo, start(lo, hi))))
        if not tps:
            return [], True
        c.assign(tps)
        out: list[tuple] = []
        deadline = time.time() + timeout
        while end and len(out) < cap and time.time() < deadline:
            m = c.poll(0.3)
            if m is None or m.error():
                continue
            out.append((m.partition(), m.offset(), max(m.timestamp()[1], 0), m.key(), m.value()))
            if m.offset() >= end.get(m.partition(), 0) - 1:
                end.pop(m.partition(), None)
        return out, not end
    finally:
        try:
            c.close()
        except Exception:
            pass


_deser: Any = None
_deser_lock = threading.Lock()


def _deserializer():
    global _deser
    with _deser_lock:
        if _deser is None:
            if not settings.KAFKA_SCHEMA_REGISTRY_URL:
                return None
            from confluent_kafka.schema_registry.avro import AvroDeserializer
            _deser = AvroDeserializer(schema_registry_client())
        return _deser


def plain(v: Any) -> Any:
    """Make a decoded value JSON safe: dates as text, decimals as numbers, bytes as a size, secrets as ***."""
    if isinstance(v, dict):
        return {str(k): "***" if any(s in str(k).lower() for s in _SECRET_FIELDS) and val else plain(val) for k, val in v.items()}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (bytes, bytearray)):
        return f"<{len(v)} bytes>"
    if isinstance(v, float) and v != v:
        return None
    return v


def decode(topic: str, data: bytes | None, is_key: bool = False) -> Any:
    """Avro (magic byte 0, Schema Registry) or JSON; anything else as text. None stays None (a tombstone)."""
    if data is None:
        return None
    if len(data) > 5 and data[0] == 0:
        des = _deserializer()
        if des is None:
            return {"_raw": f"Avro message, {len(data)} bytes (no Schema Registry configured)"}
        from confluent_kafka.serialization import MessageField, SerializationContext
        try:
            return plain(des(data, SerializationContext(topic, MessageField.KEY if is_key else MessageField.VALUE)))
        except Exception as e:
            return {"_raw": f"Avro message, {len(data)} bytes, not decoded: {_short(e)}"}
    try:
        return plain(json.loads(data))
    except Exception:
        return data.decode("utf-8", errors="replace")[:200]


def read_tail(topic: str, limit: int, timeout: float = READ_TIMEOUT) -> list[dict]:
    """The newest `limit` records (newest first): [{partition, offset, ts, key, value}]. Missing topic: Unavailable. Empty topic: []."""
    msgs, _ = _consume(topic, lambda lo, hi: hi - limit, timeout, limit * 8)
    msgs.sort(key=lambda m: (m[2], m[1]), reverse=True)
    return [{"partition": p, "offset": o, "ts": ts, "key": decode(topic, k, True), "value": decode(topic, v)} for p, o, ts, k, v in msgs[:limit]]


def read_latest_by_key(topic: str, timeout: float = READ_TIMEOUT) -> tuple[dict[str, Any], bool]:
    """A compacted topic from the beginning: the last value of every key (a tombstone removes the key). Returns (values, complete)."""
    msgs, complete = _consume(topic, lambda lo, hi: lo, timeout, 100000)
    msgs.sort(key=lambda m: (m[2], m[1]))
    out: dict[str, Any] = {}
    for _, _, _, k, v in msgs:
        key = decode(topic, k, True)
        key = json.dumps(key, sort_keys=True) if isinstance(key, (dict, list)) else str(key)
        val = decode(topic, v)
        if val is None:
            out.pop(key, None)
        else:
            out[key] = val
    return out, complete


# =============================================================================================================================
# The sampler: end offsets over time, in memory
# =============================================================================================================================
class Sampler:
    def __init__(self, maxlen: int = BUFFER_MAX):
        self.samples: deque[tuple[float, dict[str, int | None]]] = deque(maxlen=maxlen)
        self.lock = threading.Lock()
        self.thread: threading.Thread | None = None
        self.last_request = 0.0
        self.error: str | None = None
        self.last_values_request = 0.0

    def sample_once(self, now: float | None = None) -> None:
        names = {k: topic_name(k) for k in TOPICS}
        try:
            ends = read_end_offsets(sorted(set(names.values())))
            row = {k: ends.get(t) for k, t in names.items()}
            with self.lock:
                self.samples.append((now if now is not None else time.time(), row))
            self.error = None
        except Exception as e:
            self.error = _short(e)
            log.warning("analytics_sample_failed", error=self.error)

    def snapshot(self) -> list[tuple[float, dict[str, int | None]]]:
        with self.lock:
            return list(self.samples)

    def touch(self) -> None:
        """A request came in: make sure the thread runs and there is at least one sample."""
        self.last_request = time.time()
        if not self.samples:
            self.sample_once()
        if self.thread is None or not self.thread.is_alive():
            self.thread = threading.Thread(target=self._run, name="analytics-sampler", daemon=True)
            self.thread.start()

    def _run(self) -> None:
        while time.time() - self.last_request < IDLE_STOP_SECONDS:
            time.sleep(SAMPLE_SECONDS)
            if not settings.KAFKA_ENABLED:
                continue
            self.sample_once()
            if time.time() - self.last_values_request < VALUES_ACTIVE_SECONDS:      # the page with the values was open lately
                try:
                    build_values(5)
                except Exception as e:
                    log.warning("analytics_values_sample_failed", error=_short(e))


sampler = Sampler()


def step_for(minutes: int) -> int:
    """Seconds per point: about POINTS points over the window, a multiple of the sampling interval."""
    return max(SAMPLE_SECONDS, -(-minutes * 60 // POINTS // SAMPLE_SECONDS) * SAMPLE_SECONDS)


def build_series(samples: list[tuple[float, dict[str, int | None]]], minutes: int, now: float) -> list[dict]:
    """Events per second per topic key, one point per bucket of step_for(minutes). The offsets of two neighbouring samples give the
    events between them, which count for the bucket of the later sample. A drop of the offset (topic recreated) and a long gap count as 0 s."""
    step = step_for(minutes)
    first = now - minutes * 60
    events: dict[int, dict[str, float]] = {}
    seconds: dict[int, float] = {}
    prev = None
    for ts, row in samples:
        if prev is not None and ts >= first:
            dt_s = ts - prev[0]
            if 0 < dt_s <= GAP_SECONDS:
                b = int(ts // step)
                seconds[b] = seconds.get(b, 0.0) + dt_s
                acc = events.setdefault(b, {})
                for k, v in row.items():
                    p = prev[1].get(k)
                    if v is not None and p is not None:
                        acc[k] = acc.get(k, 0.0) + max(0, v - p)
        prev = (ts, row)
    out = []
    for b in range(int(first // step), int(now // step) + 1):
        s = seconds.get(b)
        out.append({"t": b * step, "rates": {k: (round(events[b].get(k, 0.0) / s, 3) if k in events.get(b, {}) else None) for k in TOPICS} if s else None})
    return out


def delta(cur: float | int | None, prev: float | int | None) -> dict:
    """The value, the value of the last look and the change. dir is up, down, flat, or None when there is nothing to compare."""
    if cur is None or prev is None:
        return {"value": cur, "prev": prev, "delta": None, "dir": None}
    d = cur - prev
    return {"value": cur, "prev": prev, "delta": d, "dir": "up" if d > 0 else "down" if d < 0 else "flat"}


# ---- gold and violations: read with a short cache, the previous look is kept for the deltas -------------------------------------
_cache: dict[str, tuple[float, Any]] = {}
_cache_lock = threading.Lock()
_snaps: list[tuple[float, dict]] = []
SNAP_GAP = 8.0


def cached(name: str, fn: Callable[[], Any], ttl: float = CACHE_SECONDS) -> Any:
    now = time.time()
    with _cache_lock:
        hit = _cache.get(name)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    with _cache_lock:
        _cache[name] = (time.time(), value)
    return value


def gold_section() -> dict:
    topic = topic_name("gold_quality")
    try:
        values, complete = read_latest_by_key(topic)
    except Unavailable as e:
        return {"available": False, "reason": str(e)}
    except Exception as e:
        return {"available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    sources = []
    for v in values.values():
        if not isinstance(v, dict) or not v.get("source_system"):
            continue
        n, ok = int(v.get("customers") or 0), int(v.get("compliant") or 0)
        sources.append({"source_system": str(v["source_system"]), "customers": n, "compliant": ok, "defective": max(n - ok, 0)})
    sources.sort(key=lambda s: s["source_system"])
    return {"available": True, "topic": topic, "sources": sources, "complete": complete,
            "reason": "" if sources else f"{topic} holds no rows yet."}


def violations_section() -> dict:
    topic = topic_name("silver_violations")
    try:
        rows = read_tail(topic, TAIL_VIOLATIONS)
    except Unavailable as e:
        return {"available": False, "reason": str(e)}
    except Exception as e:
        return {"available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    counts = {r: 0 for r in RULES}
    for r in rows:
        v = r["value"]
        rule = v.get("rule") if isinstance(v, dict) else None
        if rule:
            counts[str(rule)] = counts.get(str(rule), 0) + 1
    return {"available": True, "topic": topic, "sample": len(rows), "rules": [{"rule": k, "label": RULE_LABELS.get(k, k), "count": n} for k, n in counts.items()],
            "reason": "" if rows else f"{topic} holds no records yet."}


def pod_info() -> dict:
    return {"pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME)}


def build_overview(minutes: int, now: float | None = None) -> dict:
    now = now if now is not None else time.time()
    samples = sampler.snapshot()
    if not samples:
        return {"available": False, "reason": sampler.error or "No sample of the topics yet.", "minutes": minutes, **pod_info()}
    with ThreadPoolExecutor(max_workers=2) as pool:
        fg, fv = pool.submit(cached, "gold", gold_section), pool.submit(cached, "violations", violations_section)
        gold, viol = fg.result(), fv.result()
    last = samples[-1][1]
    flat = {"merged": last.get("silver_customers"), "violations": last.get("silver_violations"),
            "enriched": last.get("silver_policies"),
            "gold_total": sum(s["customers"] for s in gold["sources"]) if gold.get("available") and gold["sources"] else None,
            "gold": {s["source_system"]: {"customers": s["customers"], "defective": s["defective"]} for s in gold.get("sources", [])},
            "rules": {r["rule"]: r["count"] for r in viol.get("rules", [])}}
    with _cache_lock:
        prev = next((snap for ts, snap in reversed(_snaps) if ts <= now - SNAP_GAP), {})
        if not _snaps or _snaps[-1][0] <= now - SNAP_GAP:
            _snaps.append((now, flat))
            del _snaps[:-50]
    kpis = {k: delta(flat[k], prev.get(k)) for k in ("merged", "violations", "enriched", "gold_total")}
    for s in gold.get("sources", []):
        p = prev.get("gold", {}).get(s["source_system"], {})
        s["customers_d"], s["defective_d"] = delta(s["customers"], p.get("customers")), delta(s["defective"], p.get("defective"))
    for r in viol.get("rules", []):
        r["d"] = delta(r["count"], prev.get("rules", {}).get(r["rule"]))
    series = build_series(samples, minutes, now)
    topics = {}
    latest = [p["rates"] for p in series if p["rates"]]
    for k, (_, label, who) in TOPICS.items():
        topics[k] = {"topic": topic_name(k), "label": label, "writer": who, "end": last.get(k),
                     "exists": last.get(k) is not None, "rate": next((r[k] for r in reversed(latest) if r.get(k) is not None), None)}
    return {"available": True, "minutes": minutes, "step": step_for(minutes), "interval": SAMPLE_SECONDS, "now": int(now),
            "sampled_since": int(samples[0][0]), "points": series, "topics": topics, "kpis": kpis, "gold": gold, "violations": viol,
            "prev_age": None if not prev else round(now - next(ts for ts, snap in reversed(_snaps) if snap is prev), 1), **pod_info()}


# =============================================================================================================================
# Business values: what the silver and gold topics say, as an end user reads them
# =============================================================================================================================
VALUE_SAMPLE_SECONDS = 15
VALUES_ACTIVE_SECONDS = 600
VALUES_TTL = 4.0
VALUE_POINTS = 60
value_history: deque = deque(maxlen=MAX_MINUTES * 60 // VALUE_SAMPLE_SECONDS + 16)    # (ts, active, premium, coverage, compliant_pct)
_vsnaps: list[tuple[float, dict]] = []
_vlock = threading.Lock()
AGE_BUCKET = 10
INCOME_WIDTHS = (5000, 10000, 20000, 25000, 50000, 100000, 250000, 500000, 1000000)


def _num(v: Any) -> float | None:
    try:
        return None if v is None or isinstance(v, bool) else float(v)
    except (TypeError, ValueError):
        return None


def latest_rows(key: str) -> tuple[list[dict], bool, str]:
    """The current rows of a compacted topic: the last record per key, no tombstones, no change_type 'delete'.
    Returns (rows, complete, reason). A missing or empty topic gives ([], True, sentence)."""
    topic = topic_name(key)
    try:
        values, complete = cached("latest:" + key, lambda: read_latest_by_key(topic), VALUES_TTL)
    except Unavailable as e:
        return [], True, str(e)
    except Exception as e:
        return [], True, f"Cannot read {topic}: {_short(e)}"
    rows = [v for v in values.values() if isinstance(v, dict) and str(v.get("change_type") or "").lower() not in ("delete", "d")]
    return rows, complete, "" if rows else f"{topic} holds no rows yet."


def histogram(values: list[float], width: float, lo: float = 0, top: float | None = None) -> list[dict]:
    """Buckets [lo, lo+width), ... ; values at or above `top` go to the last bucket (open end). [{lo, n}]."""
    if not values:
        return []
    hi = max(values) if top is None else top
    n = int(max(hi - lo, 0) // width) + 1
    counts = [0] * n
    for v in values:
        counts[max(0, min(n - 1, int((v - lo) // width)))] += 1
    return [{"lo": lo + i * width, "n": c} for i, c in enumerate(counts)]


def income_width(values: list[float]) -> float:
    top = max(values) if values else 0
    return next((w for w in INCOME_WIDTHS if top // w + 1 <= 12), INCOME_WIDTHS[-1])


def compute_values(policies: list[dict], customers: list[dict], gold: list[dict]) -> dict:
    """Pure part: every aggregate of the dashboard from the current rows. Money counts policies with status Active."""
    active = [p for p in policies if str(p.get("policy_status") or "").lower() == "active"]
    prem = [_num(p.get("premium_amount")) or 0.0 for p in active]
    cov = [_num(p.get("coverage_amount")) or 0.0 for p in active]
    ages = [a for a in (_num(c.get("age")) for c in customers) if a is not None]
    comp = [c for c in customers if c.get("is_compliant") is not None]
    kpis = {"active": len(active), "premium": round(sum(prem), 2), "coverage": round(sum(cov), 2),
            "avg_premium": round(sum(prem) / len(prem), 2) if prem else None,
            "avg_age": round(sum(ages) / len(ages), 1) if ages else None,
            "compliant_pct": round(100 * sum(1 for c in comp if c.get("is_compliant")) / len(comp), 1) if comp else None,
            "claims": int(sum(_num(p.get("claim_count")) or 0 for p in policies))}
    types: dict[str, dict] = {}
    for p in policies:
        t = types.setdefault(str(p.get("policy_type") or "unknown"), {"type": str(p.get("policy_type") or "unknown"), "premium": 0.0, "coverage": 0.0, "policies": 0, "claims": 0})
        t["claims"] += int(_num(p.get("claim_count")) or 0)
        if str(p.get("policy_status") or "").lower() == "active":
            t["policies"] += 1
            t["premium"] += _num(p.get("premium_amount")) or 0.0
            t["coverage"] += _num(p.get("coverage_amount")) or 0.0
    by_type = sorted(({**t, "premium": round(t["premium"], 2), "coverage": round(t["coverage"], 2)} for t in types.values()), key=lambda t: -t["premium"])
    status: dict[str, int] = {}
    for p in policies:
        k = str(p.get("policy_status") or "unknown")
        status[k] = status.get(k, 0) + 1
    incomes = [v for v in (_num(c.get("annual_income")) for c in customers) if v is not None]
    w = income_width(incomes)
    claim_counts = [min(int(_num(p.get("claim_count")) or 0), 5) for p in policies]
    sources = []
    for g in gold:
        n, ok = int(_num(g.get("customers")) or 0), int(_num(g.get("compliant")) or 0)
        sources.append({"source_system": str(g.get("source_system")), "customers": n, "compliant": ok, "defective": max(n - ok, 0),
                        "avg_age": None if _num(g.get("avg_age")) is None else round(_num(g.get("avg_age")), 1)})
    sources.sort(key=lambda s: s["source_system"])
    return {"kpis": kpis, "by_type": by_type, "status": [{"status": k, "n": n} for k, n in sorted(status.items(), key=lambda kv: -kv[1])],
            "age_hist": histogram(ages, AGE_BUCKET, 0, 100), "income_hist": {"width": w, "buckets": histogram(incomes, w)},
            "claims_hist": histogram([float(c) for c in claim_counts], 1, 0, 5), "by_source": sources,
            "policies_n": len(policies), "customers_n": len(customers)}


def value_series(minutes: int, now: float) -> list[list]:
    """The KPI history of the window, at most about VALUE_POINTS points (the last sample of every bucket): [t, active, premium, compliant_pct]."""
    step = max(VALUE_SAMPLE_SECONDS, -(-minutes * 60 // VALUE_POINTS // VALUE_SAMPLE_SECONDS) * VALUE_SAMPLE_SECONDS)
    last: dict[int, list] = {}
    with _vlock:
        rows = list(value_history)
    for ts, active, premium, _cov, pct in rows:
        if ts >= now - minutes * 60:
            last[int(ts // step)] = [int(ts), active, premium, pct]
    return [last[b] for b in sorted(last)]


def record_value_sample(kp: dict, now: float) -> None:
    with _vlock:
        if value_history and now - value_history[-1][0] < VALUE_SAMPLE_SECONDS - 1:
            return
        value_history.append((now, kp["active"], kp["premium"], kp["coverage"], kp["compliant_pct"]))


def build_values(minutes: int, now: float | None = None) -> dict:
    now = now if now is not None else time.time()
    sampler.last_values_request = now
    with ThreadPoolExecutor(max_workers=3) as pool:
        fp, fc, fg = pool.submit(latest_rows, "silver_policies"), pool.submit(latest_rows, "silver_customers"), pool.submit(latest_rows, "gold_quality")
        (pol, pc, pr), (cus, cc, cr), (gld, gc, gr) = fp.result(), fc.result(), fg.result()
    if not pol and not cus:
        return {"available": False, "minutes": minutes, **pod_info(),
                "reason": "The silver topics hold no rows yet. They are filled by the Flink SQL statements; if Flink is not running, nothing shows here. "
                          + " ".join(x for x in (pr, cr) if x)}
    d = compute_values(pol, cus, [g for g in gld if g.get("source_system")])
    kp = d["kpis"]
    record_value_sample(kp, now)
    with _vlock:
        prev = next((snap for ts, snap in reversed(_vsnaps) if ts <= now - SNAP_GAP), {})
        if not _vsnaps or _vsnaps[-1][0] <= now - SNAP_GAP:
            _vsnaps.append((now, kp))
            del _vsnaps[:-50]
    d["kpis"] = {k: delta(v, prev.get(k)) for k, v in kp.items()}
    notes = [x for x in (pr, cr) if x]
    return {"available": True, "minutes": minutes, "as_of": int(now), "partial": not (pc and cc and gc), "notes": notes,
            "history": value_series(minutes, now), "history_step": VALUE_SAMPLE_SECONDS, **d, **pod_info()}


def flatten(value: Any) -> dict:
    """A record as one row: a Debezium envelope shows its `after` (or `before` for a delete) plus the operation, other nesting is joined with dots."""
    if isinstance(value, dict) and isinstance(value.get("after") or value.get("before"), dict):
        row = dict(value.get("after") or value.get("before"))
        if value.get("op"):
            row = {"op": value["op"], **row}
        value = row
    out: dict[str, Any] = {}

    def walk(prefix: str, v: Any, depth: int) -> None:
        if isinstance(v, dict) and depth < 2:
            for k, x in v.items():
                walk(f"{prefix}{k}.", x, depth + 1)
        else:
            out[prefix[:-1] if prefix else "value"] = v if not isinstance(v, (dict, list)) else json.dumps(v)[:200]
    if isinstance(value, dict):
        walk("", value, 0)
    else:
        out["value"] = value
    return out


def build_topic(key: str, limit: int) -> dict:
    topic = topic_name(key)
    base = {"key": key, "topic": topic, "limit": limit, **pod_info()}
    if not settings.KAFKA_ENABLED:
        return {**base, "available": False, "reason": "Kafka is switched off in this setup (KAFKA_ENABLED=false)."}
    try:
        rows = read_tail(topic, limit)
    except Unavailable as e:
        return {**base, "available": False, "reason": str(e)}
    except Exception as e:
        return {**base, "available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    out = [{"id": f"{r['partition']}:{r['offset']}", "ts": r["ts"], "key": r["key"], "row": flatten(r["value"])} for r in rows]
    columns: list[str] = []
    for r in out[:5]:
        columns += [c for c in r["row"] if c not in columns]
    return {**base, "available": True, "columns": columns[:16], "rows": out, "reason": "" if out else f"{topic} holds no records yet."}


# =============================================================================================================================
# Endpoints
# =============================================================================================================================
@router.get("/api/analytics/overview")
async def analytics_overview(minutes: int = 15):
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.KAFKA_ENABLED:
        return JSONResponse({"available": False, "reason": "Kafka is switched off in this setup (KAFKA_ENABLED=false).", "minutes": minutes, **pod_info()})
    try:
        await run_in_threadpool(sampler.touch)
        return JSONResponse(await run_in_threadpool(build_overview, minutes))
    except Exception as e:
        reason = _short(e)
        log.warning("analytics_overview_failed", error=reason)
        return JSONResponse({"available": False, "reason": reason, "minutes": minutes, **pod_info()})


@router.get("/api/analytics/values")
async def analytics_values(minutes: int = 15):
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.KAFKA_ENABLED:
        return JSONResponse({"available": False, "reason": "Kafka is switched off in this setup (KAFKA_ENABLED=false).", "minutes": minutes, **pod_info()})
    try:
        return JSONResponse(await run_in_threadpool(build_values, minutes))
    except Exception as e:
        reason = _short(e)
        log.warning("analytics_values_failed", error=reason)
        return JSONResponse({"available": False, "reason": reason, "minutes": minutes, **pod_info()})


@router.get("/api/analytics/topic/{key}")
async def analytics_topic(key: str, limit: int = 15):
    if key not in TOPICS:
        raise HTTPException(404, f"Unknown topic key. Use one of: {', '.join(TOPICS)}")
    limit = max(1, min(int(limit), MAX_LIMIT))
    try:
        return JSONResponse(await run_in_threadpool(build_topic, key, limit))
    except Exception as e:
        return JSONResponse({"available": False, "reason": _short(e), "key": key, "limit": limit, **pod_info()})
