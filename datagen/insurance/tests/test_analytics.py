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
