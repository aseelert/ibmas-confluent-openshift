import time

import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.config import settings


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def test_health_and_ui(client):
    assert client.get("/healthz").json()["status"] == "ok"
    assert client.get("/readyz").status_code == 200
    html = client.get("/").text
    assert "Validate pipeline" in html and "/static/app.js" in html
    assert client.get("/static/app.js").status_code == 200
    for page in ("/app-docs", "/api-docs", "/docs"):
        assert client.get(page).status_code == 200


def test_generate_preview_download_and_old_routes(client):
    body = {"locale": "en_US", "record_count": 25, "quality_rules": {"missing_emails": 50}}
    jid = client.post("/generate", json=body).json()["job_id"]
    for _ in range(50):
        st = client.get(f"/status/{jid}").json()
        if st["status"] == "completed":
            break
        time.sleep(0.1)
    assert st["status"] == "completed" and st["customers"] == 25 and st["governance"].get("missingmail", 0) > 0
    assert len(client.get(f"/preview/{jid}?limit=5").json()["customers"]) == 5
    assert client.get(f"/download/{jid}/customers").text.startswith("CustID,FirstName")
    assert client.get(f"/download/{jid}").headers["content-type"] == "application/zip"
    # sinks are disabled in the test settings: a readable message, not a 500
    for route in (f"/send/postgres/{jid}", f"/send-to-kafka/{jid}", f"/send-to-oracle/{jid}"):
        r = client.post(route)
        assert r.status_code == 200 and r.json()["success"] is False


def test_errors(client):
    assert client.get("/status/doesnotexist").status_code == 404
    assert client.post("/send/mysql/x").status_code == 404
    assert client.post("/generate", json={"record_count": 5}).status_code == 422
    assert client.post("/generate", json={"locale": "fr"}).status_code == 422
    assert client.get("/download/..%2f..%2fetc").status_code in (400, 404)


def test_targets_and_validate_do_not_crash_when_everything_is_off(client):
    t = client.get("/api/targets").json()
    assert all(not v["enabled"] for v in t["targets"].values())
    v = client.get("/api/validate?canary=false").json()
    assert v["ok"] is False and v["counts"]["pass"] == 0
    assert client.get("/api/validate?scope=misspelled&canary=false").status_code == 422
    assert client.get("/api/validate?scope=&canary=false").status_code == 422


def test_stream_requires_valid_enabled_sinks(client, monkeypatch):
    monkeypatch.setattr(settings, "ORACLE_ENABLED", False)
    assert client.post("/api/stream/run", json={"sinks": ["unknown"]}).status_code == 422
    assert client.post("/api/stream/run", json={"sinks": []}).status_code == 422
    response = client.post("/api/stream/run", json={"sinks": ["oracle"], "customers": 1})
    assert response.status_code == 200 and response.json()["ok"] is False
