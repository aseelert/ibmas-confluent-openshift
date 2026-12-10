"""Streaming Analytics: sampler ring buffer, window slicing, deltas, topic whitelist and the answers when Kafka is off or broken."""
import pytest
from fastapi.testclient import TestClient

from app import kube
from app.api import app
from app.config import settings
from app.features import analytics as an


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setattr(an, "sampler", an.Sampler())
    an._cache.clear()
    an._snaps.clear()
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(an.Sampler, "touch", lambda self: self.sample_once())


def row(n):
    return {k: n for k in an.TOPICS}


def test_ring_buffer_is_capped(monkeypatch):
    s = an.Sampler(maxlen=5)
    monkeypatch.setattr(an, "read_end_offsets", lambda topics: {t: 1 for t in topics})
    for i in range(12):
        s.sample_once(now=1000 + i)
    snap = s.snapshot()
    assert len(snap) == 5 and snap[0][0] == 1007 and snap[-1][0] == 1011


def test_sample_failure_is_kept_not_raised(monkeypatch):
    def boom(topics):
        raise RuntimeError("broker password=hunter2 down")
    monkeypatch.setattr(an, "read_end_offsets", boom)
    s = an.Sampler()
    s.sample_once()
    assert not s.snapshot() and "hunter2" not in s.error and "down" in s.error


def test_rates_from_offsets_and_window_slicing():
    now = 10_000.0
    samples = [(now - 100 + i * 5, row(i * 10)) for i in range(21)]          # 2 events per second, 100 s of data
    pts = an.build_series(samples, 5, now)
    rates = [p["rates"]["silver_customers"] for p in pts if p["rates"]]
    assert rates and all(abs(r - 2.0) < 1e-6 for r in rates)
    short = an.build_series(samples, 1, now)                                  # a 1 minute window sees less
    assert sum(1 for p in short if p["rates"]) < sum(1 for p in pts if p["rates"])
    assert pts[-1]["t"] <= now and pts[0]["t"] >= now - 5 * 60 - an.step_for(5)


def test_topic_reset_and_missing_topic_and_gap():
    now = 5000.0
    samples = [(now - 30, {**row(100), "gold_quality": None}), (now - 25, {**row(5), "gold_quality": None}), (now - 20, {**row(15), "gold_quality": 3}),
               (now - 10, {**row(25), "gold_quality": 4})]
    pts = an.build_series(samples, 5, now)
    vals = {}
    for p in pts:
        if p["rates"]:
            for k, v in p["rates"].items():
                vals.setdefault(k, []).append(v)
    assert min(v for v in vals["silver_customers"] if v is not None) >= 0       # a drop of the offset is not negative
    gap = an.build_series([(now - 200, row(0)), (now - 10, row(999))], 5, now)  # a long gap says nothing about the time between
    assert all(p["rates"] is None for p in gap)


def test_step_follows_window():
    assert an.step_for(5) == 5 and an.step_for(1440) % an.SAMPLE_SECONDS == 0
    assert 1440 * 60 // an.step_for(1440) <= an.POINTS + 1


def test_delta():
    assert an.delta(5, 3) == {"value": 5, "prev": 3, "delta": 2, "dir": "up"}
    assert an.delta(2, 3)["dir"] == "down" and an.delta(3, 3)["dir"] == "flat"
    assert an.delta(None, 3)["dir"] is None and an.delta(3, None)["delta"] is None


def test_overview_with_mocked_kafka(monkeypatch):
    monkeypatch.setattr(an, "read_end_offsets", lambda topics: {t: 10 for t in topics})
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"a": {"source_system": "a", "customers": 10, "compliant": 7}}, True))
    monkeypatch.setattr(an, "read_tail", lambda t, n, timeout=3: [{"partition": 0, "offset": 1, "ts": 1, "key": None, "value": {"rule": "wrongmail"}}] * 3)
    c = TestClient(app)
    d = c.get("/api/analytics/overview?minutes=5").json()
    assert d["available"] and d["gold"]["sources"][0]["defective"] == 3
    assert {r["rule"]: r["count"] for r in d["violations"]["rules"]}["wrongmail"] == 3
    assert d["kpis"]["gold_total"]["value"] == 10 and d["kpis"]["gold_total"]["dir"] is None
    an._snaps[:] = [(t - 100, s) for t, s in an._snaps]                       # the next look compares with this one
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"a": {"source_system": "a", "customers": 14, "compliant": 7}}, True))
    an._cache.clear()
    d2 = c.get("/api/analytics/overview?minutes=5").json()
    assert d2["kpis"]["gold_total"]["delta"] == 4 and d2["kpis"]["gold_total"]["dir"] == "up"
    assert d2["gold"]["sources"][0]["defective_d"]["dir"] == "up"


def test_unavailable_paths(monkeypatch):
    c = TestClient(app)
    monkeypatch.setattr(settings, "KAFKA_ENABLED", False)
    d = c.get("/api/analytics/overview").json()
    assert d["available"] is False and "switched off" in d["reason"]
    assert c.get("/api/analytics/topic/silver_customers").json()["available"] is False
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)

    def broken(topics):
        raise RuntimeError("Kafka down sasl.password=abc123")
    monkeypatch.setattr(an, "read_end_offsets", broken)
    r = c.get("/api/analytics/overview")
    assert r.status_code == 200 and r.json()["available"] is False and "abc123" not in r.text

    def missing(*a, **k):
        raise an.Unavailable("The topic x does not exist yet.")
    monkeypatch.setattr(an, "read_tail", missing)
    r = c.get("/api/analytics/topic/silver_customers")
    assert r.status_code == 200 and r.json() == {**r.json(), "available": False, "reason": "The topic x does not exist yet."}
    monkeypatch.setattr(an, "read_tail", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom token=zzz")))
    r = c.get("/api/analytics/topic/silver_customers")
    assert r.status_code == 200 and r.json()["available"] is False and "zzz" not in r.text


def test_topic_key_whitelist_and_limit(monkeypatch):
    c = TestClient(app)
    assert c.get("/api/analytics/topic/postgres").status_code == 404
    assert c.get("/api/analytics/topic/..%2Fetc").status_code == 404
    seen = {}
    monkeypatch.setattr(an, "read_tail", lambda t, n, timeout=3: seen.update(t=t, n=n) or [])
    d = c.get("/api/analytics/topic/silver_policies?limit=9999").json()
    assert seen == {"t": settings.CURATED_POLICY_TOPIC, "n": an.MAX_LIMIT} and d["available"] and d["rows"] == []


def test_rows_are_flattened_and_secrets_hidden():
    assert an.plain({"api_key": "x", "n": 1, "d": __import__("datetime").date(2026, 1, 2)}) == {"api_key": "***", "n": 1, "d": "2026-01-02"}
    f = an.flatten({"op": "c", "after": {"cust_id": 1, "name": "A"}, "source": {"x": 1}})
    assert f == {"op": "c", "cust_id": 1, "name": "A"}
    assert an.flatten({"a": {"b": 1}, "c": 2}) == {"a.b": 1, "c": 2}
    assert an.decode("t", b'{"x": 1}') == {"x": 1} and an.decode("t", None) is None


def test_pod_link(monkeypatch):
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", None)
    assert kube.pod_url("p-1") is None
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "https://console.example.org/")
    monkeypatch.setenv("KUBE_NAMESPACE", "confluent")
    assert kube.pod_url("p-1") == "https://console.example.org/k8s/ns/confluent/pods/p-1"
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "javascript:alert(1)")
    assert kube.pod_url("p-1") is None
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "https://console.example.org")
    html = TestClient(app).get("/").text
    assert 'href="https://console.example.org/k8s/ns/' in html and 'id="view-analytics"' in html


# ---- business values -----------------------------------------------------------------------------------------------------------
POL = [{"contract_id": 1, "policy_type": "Auto", "policy_status": "Active", "premium_amount": 100.0, "coverage_amount": 1000.0, "claim_count": 1},
       {"contract_id": 2, "policy_type": "Auto", "policy_status": "Active", "premium_amount": 300.0, "coverage_amount": 3000.0, "claim_count": 0},
       {"contract_id": 3, "policy_type": "Life", "policy_status": "Expired", "premium_amount": 50.0, "coverage_amount": 500.0, "claim_count": 7}]
CUS = [{"cust_id": 1, "age": 25, "annual_income": 30000, "is_compliant": True}, {"cust_id": 2, "age": 17, "annual_income": 52000.5, "is_compliant": False},
       {"cust_id": 3, "age": 95, "annual_income": 8000, "is_compliant": True}]


def test_value_aggregation_math():
    d = an.compute_values(POL, CUS, [{"source_system": "pg", "customers": 10, "compliant": 7, "avg_age": 41.234}])
    k = d["kpis"]
    assert (k["active"], k["premium"], k["coverage"], k["avg_premium"], k["claims"]) == (2, 400.0, 4000.0, 200.0, 8)
    assert k["avg_age"] == 45.7 and k["compliant_pct"] == 66.7
    assert [t["type"] for t in d["by_type"]] == ["Auto", "Life"] and d["by_type"][1]["premium"] == 0 and d["by_type"][0]["claims"] == 1
    assert {s["status"]: s["n"] for s in d["status"]} == {"Active": 2, "Expired": 1}
    assert d["by_source"] == [{"source_system": "pg", "customers": 10, "compliant": 7, "defective": 3, "avg_age": 41.2}]
    assert d["claims_hist"][-1] == {"lo": 5, "n": 1} and d["claims_hist"][0]["n"] == 1
    assert d["policies_n"] == 3 and d["customers_n"] == 3


def test_histogram_buckets():
    h = an.histogram([5, 17, 18, 25, 95, 130], 10, 0, 100)
    assert len(h) == 11 and h[0]["n"] == 1 and h[1]["n"] == 2 and h[2]["n"] == 1 and h[9]["n"] == 1 and h[10]["n"] == 1   # 130 lands in the open last bucket
    assert an.histogram([], 10) == []
    assert an.income_width([1000, 90000]) == 10000 and an.income_width([]) == 5000


def test_empty_aggregates():
    d = an.compute_values([], [], [])
    assert d["kpis"]["avg_premium"] is None and d["kpis"]["compliant_pct"] is None and d["age_hist"] == [] and d["by_source"] == []


def _reset_values():
    an._vsnaps.clear()
    an.value_history.clear()


def test_latest_rows_drops_deletes_and_values_delta(monkeypatch):
    _reset_values()
    store = {}

    def latest(topic, *a, **k):
        if topic == settings.CURATED_POLICY_TOPIC:
            return {"1": POL[0], "2": {**POL[1], "change_type": "delete"}, "3": POL[2]}, True
        if topic == settings.CURATED_CUSTOMER_TOPIC:
            return {str(i): c for i, c in enumerate(CUS)}, True
        return store.get("gold", {"pg": {"source_system": "pg", "customers": 3, "compliant": 2}}), True
    monkeypatch.setattr(an, "read_latest_by_key", latest)
    d = an.build_values(5, now=1000.0)
    assert d["available"] and d["kpis"]["active"]["value"] == 1 and d["kpis"]["active"]["dir"] is None
    assert d["history"] and d["history"][-1][1] == 1
    an._cache.clear()
    store_pol = dict(POL[1])
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"1": POL[0], "2": store_pol}, True) if t == settings.CURATED_POLICY_TOPIC else latest(t))
    d2 = an.build_values(5, now=1100.0)
    assert d2["kpis"]["active"]["delta"] == 1 and d2["kpis"]["active"]["dir"] == "up" and len(d2["history"]) == 2


def test_values_empty_and_endpoint(monkeypatch):
    _reset_values()
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({}, True))
    c = TestClient(app)
    d = c.get("/api/analytics/values?minutes=5").json()
    assert d["available"] is False and "Flink" in d["reason"]

    def missing(t):
        raise an.Unavailable("The topic x does not exist yet.")
    an._cache.clear()
    monkeypatch.setattr(an, "read_latest_by_key", missing)
    r = c.get("/api/analytics/values")
    assert r.status_code == 200 and r.json()["available"] is False
    monkeypatch.setattr(settings, "KAFKA_ENABLED", False)
    assert c.get("/api/analytics/values").json()["available"] is False
