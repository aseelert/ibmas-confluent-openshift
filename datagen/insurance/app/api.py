import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Literal, Optional

import structlog
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from . import connections, pg_admin, probe, service, validation
from .config import settings
from .sinks.postgres import PostgresSink, connect as pg_connect

log = structlog.get_logger()
BASE = Path(__file__).parent
app = FastAPI(title="Insurance Data Generator API", version="2.0.0",
              description="Generates insurance customers and policies with controlled quality issues for PostgreSQL, Kafka and Oracle, "
                          "and validates the pipeline PostgreSQL -> Debezium -> Kafka -> Flink SQL.",
              docs_url="/swagger", redoc_url=None)
templates = Jinja2Templates(directory=str(BASE / "templates"))
# A new image must not be served with the script and stylesheet a browser cached from the old one: the URL carries their change time.
templates.env.globals["asset_v"] = int(max((BASE / "static" / f).stat().st_mtime for f in ("app.js", "app.css")))
app.mount("/static", StaticFiles(directory=str(BASE / "static")), name="static")


@app.middleware("http")
async def use_current_connections(request: Request, call_next):
    # Connection overrides are stored in a file on the shared volume. One stat call per request keeps every replica on the
    # targets that were saved last, whichever replica saved them.
    if not request.url.path.startswith("/static"):
        connections.apply()
    return await call_next(request)


class AgeRangeModel(BaseModel):
    min: int = Field(ge=0, le=120)
    max: int = Field(ge=0, le=120)


class QualityRulesModel(BaseModel):
    missing_emails: float = Field(ge=0, le=100, default=0)
    malformed_emails: float = Field(ge=0, le=100, default=0)
    missing_marital_status: float = Field(ge=0, le=100, default=0)
    out_of_range_ages: float = Field(ge=0, le=100, default=0)


class AgeRangesModel(BaseModel):
    normal: AgeRangeModel = AgeRangeModel(min=18, max=90)
    senior: AgeRangeModel = AgeRangeModel(min=65, max=90)
    anomaly: AgeRangeModel = AgeRangeModel(min=0, max=120)


class GeneratorConfigModel(BaseModel):
    locale: str = Field(default="en_US", pattern="^(en_US|de)$")
    record_count: int = Field(ge=10, le=100000, default=100)
    quality_rules: QualityRulesModel = QualityRulesModel()
    age_ranges: AgeRangesModel = AgeRangesModel()


class GenerationStatus(BaseModel):
    job_id: str
    progress: float = 0.0
    status: str = "pending"
    download_url: Optional[str] = None
    customers: Optional[int] = None
    policies: Optional[int] = None
    governance: Optional[dict[str, int]] = None
    error: Optional[str] = None


class SendRequest(BaseModel):
    message_format: Optional[str] = Field(default=None, pattern="^(json|avro|JSON|AVRO)$")


class ConnectionValues(BaseModel):
    """Setting name -> value. null removes the override (back to the environment); an empty secret leaves the secret unchanged."""
    values: dict[str, Optional[str | int | bool]] = Field(default_factory=dict)


class ProbeRequest(BaseModel):
    services: Optional[list[Literal["postgres", "kafka", "schema_registry", "oracle", "connect", "flink"]]] = None
    values: dict[str, Optional[str | int | bool]] = Field(default_factory=dict)
    force: bool = False              # also test a service that is switched off (the editor tests before enabling)


class ProvisionRequest(BaseModel):
    admin_user: Optional[str] = Field(default=None, max_length=63)
    admin_password: Optional[str] = Field(default=None, max_length=256)


class SampleRequest(BaseModel):
    locale: str = Field(default="en_US", pattern="^(en_US|de)$")
    age_ranges: AgeRangesModel = AgeRangesModel()


class StreamRequest(BaseModel):
    sinks: Optional[list[Literal["postgres", "kafka", "oracle"]]] = Field(default=None, min_length=1)
    customers: Optional[int] = Field(default=None, ge=0, le=5000)
    updates: Optional[int] = Field(default=None, ge=0, le=5000)


def status_of(job_id: str) -> dict:
    meta = service.read_meta(job_id)
    if meta is None:
        raise HTTPException(404, "Job not found (it may have been cleaned up)")
    return meta


def completed(job_id: str) -> dict:
    meta = status_of(job_id)
    if meta["status"] != "completed":
        raise HTTPException(400, "Job not completed")
    return meta


# ---- UI and health ---------------------------------------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    stream = {"interval": settings.STREAM_INTERVAL_SECONDS, "duration": settings.STREAM_DURATION_SECONDS,
              "customers": settings.STREAM_CUSTOMERS, "updates": settings.STREAM_UPDATES, "sinks": settings.stream_sink_list,
              "max_customers": settings.STREAM_MAX_CUSTOMERS, "canary_topic": settings.KAFKA_CANARY_TOPIC}
    return templates.TemplateResponse(request, "index.html", {"kafka_default_format": settings.KAFKA_MESSAGE_FORMAT, "stream": stream,
                                                              "pod": settings.POD_NAME, "standalone": False})


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "pod": settings.POD_NAME}


@app.get("/readyz")
async def readyz():
    # Ready as soon as the app can write its output; sinks are reported by /api/targets, not here, so a Kafka outage does not take the UI away.
    try:
        probe = settings.OUTPUT_DIR / ".ready"
        probe.touch()
        return {"status": "ready", "pod": settings.POD_NAME}
    except OSError as e:
        raise HTTPException(503, f"output directory not writable: {e}")


@app.get("/api/targets")
async def targets():
    loop = asyncio.get_running_loop()
    return {"pod": settings.POD_NAME, "targets": await loop.run_in_executor(None, service.sink_status),
            "kafka_default_format": settings.KAFKA_MESSAGE_FORMAT, "stream_sinks": settings.stream_sink_list}


# ---- connections: environment defaults, UI overrides, staged check ------------------------------------------------------------
def _editable():
    if not settings.ALLOW_UI_CONNECTIONS:
        raise HTTPException(403, "Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")


@app.get("/api/connections")
async def get_connections():
    """Effective connection settings per service with their source (ui, env, default). Secrets are never returned."""
    return connections.describe()


@app.put("/api/connections")
async def put_connections(body: ConnectionValues):
    """Store overrides. They are used by this UI and API on every replica; Jobs and CronJobs keep the environment."""
    _editable()
    try:
        connections.update(body.values)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    return connections.describe()


@app.delete("/api/connections")
async def delete_connections(service: Optional[str] = None):
    """Remove the overrides of one service (or all): the environment values apply again."""
    _editable()
    try:
        connections.reset(service)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    return connections.describe()


@app.get("/api/probe")
async def get_probe(service: Optional[str] = None):
    """Staged check of the active settings: configured -> reachable -> authenticated -> ready. Writes nothing."""
    names = [n.strip() for n in service.split(",")] if service else None
    if names and set(names) - probe.PROBES.keys():
        raise HTTPException(422, f"Unknown service. Choose from {', '.join(probe.PROBES)}.")
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: probe.run(services=names))


@app.post("/api/probe")
async def post_probe(body: ProbeRequest):
    """The same check for values that are not saved yet ("Test connection" in the editor)."""
    if body.values:
        _editable()
    try:
        cfg = connections.candidate(body.values)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: probe.run(cfg, body.services, body.force))


@app.post("/api/postgres/provision")
async def postgres_provision(body: ProvisionRequest = ProvisionRequest()):
    """Create what is missing in PostgreSQL: database, schema, tables, grants, publication. Existing roles keep their password.
    Without administrator credentials the configured user is used."""
    _editable()
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: pg_admin.provision(settings, body.admin_user or None, body.admin_password))


@app.post("/api/sample")
async def sample(body: SampleRequest = SampleRequest()):
    """Example records before anything is generated: three clean customers and one per quality rule, so every defect is visible."""
    return service.sample_records(body.locale, body.age_ranges.model_dump())


# ---- generation (same routes as before) -------------------------------------------------------------------------------------
@app.post("/generate", response_model=GenerationStatus)
async def generate(config: GeneratorConfigModel, background_tasks: BackgroundTasks):
    service.cleanup_old_jobs()
    job_id = service.new_job()
    cfg = service.build_config(config.locale, config.record_count, config.quality_rules.model_dump(), config.age_ranges.model_dump())
    background_tasks.add_task(service.run_generation, job_id, cfg)
    return GenerationStatus(job_id=job_id)


@app.get("/status/{job_id}", response_model=GenerationStatus)
async def get_status(job_id: str):
    return status_of(job_id)


@app.get("/preview/{job_id}")
async def preview(job_id: str, limit: int = 10):
    completed(job_id)
    d = service.job_dir(job_id)
    from .records import read_jsonl
    limit = max(1, min(limit, 100))
    return {"customers": read_jsonl(d / "customers.jsonl")[:limit], "policies": read_jsonl(d / "policies.jsonl")[:limit],
            "locale": status_of(job_id).get("locale", "en_US")}


def _csv(job_id: str, kind: str):
    completed(job_id)
    p = service.job_dir(job_id) / f"{kind}.csv"
    if not p.exists():
        raise HTTPException(404, "File not found")
    return FileResponse(p, media_type="text/csv", filename=f"{kind}.csv")


@app.get("/download/{job_id}/customers")
async def download_customers(job_id: str):
    return _csv(job_id, "customers")


@app.get("/download/{job_id}/policies")
async def download_policies(job_id: str):
    return _csv(job_id, "policies")


@app.get("/download/{job_id}")
async def download_all(job_id: str):
    completed(job_id)
    return FileResponse(service.make_zip(job_id), media_type="application/zip", filename="insurance_data.zip")


# ---- sinks ----------------------------------------------------------------------------------------------------------------------
async def _send(job_id: str, sink: str, fmt: Optional[str] = None):
    completed(job_id)
    loop = asyncio.get_running_loop()
    res = await loop.run_in_executor(None, lambda: service.send_job(job_id, sink, fmt))
    body = res.as_dict()
    body.update(success=res.ok, customers_sent=res.customers, policies_sent=res.policies,
                message_format=(fmt or settings.KAFKA_MESSAGE_FORMAT).lower() if sink == "kafka" else None)
    return body


@app.post("/send/{sink}/{job_id}")
async def send(sink: str, job_id: str, payload: Optional[SendRequest] = None):
    if sink not in ("postgres", "kafka", "oracle"):
        raise HTTPException(404, "unknown sink")
    return await _send(job_id, sink, payload.message_format.lower() if payload and payload.message_format else None)


@app.post("/send-to-kafka/{job_id}")
async def send_to_kafka(job_id: str, payload: Optional[SendRequest] = None):
    return await _send(job_id, "kafka", payload.message_format.lower() if payload and payload.message_format else None)


@app.post("/send-to-oracle/{job_id}")
async def send_to_oracle(job_id: str):
    return await _send(job_id, "oracle")


@app.post("/send-to-postgres/{job_id}")
async def send_to_postgres(job_id: str):
    return await _send(job_id, "postgres")


# ---- streaming, validation, run history ----------------------------------------------------------------------------------------
@app.post("/api/stream/run")
async def stream_run(req: StreamRequest = StreamRequest()):
    """One streaming round, the same code the CronJob runs (`python -m app.cli stream`)."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: service.stream_round("ui", req.sinks, req.customers, req.updates))


@app.get("/api/validate")
async def validate(canary: bool = True, scope: Optional[str] = None):
    loop = asyncio.get_running_loop()
    sc = {name.strip() for name in scope.split(",")} if scope is not None else None
    try:
        return await loop.run_in_executor(None, lambda: validation.run_all(canary, sc))
    except ValueError as error:
        raise HTTPException(422, str(error)) from error


@app.get("/api/validate/catalog")
async def validate_catalog():
    """What the validation checks and why, without running it."""
    return {"areas": validation.catalog(), "canary_topic": settings.KAFKA_CANARY_TOPIC}


@app.get("/api/runs")
async def runs(limit: int = 20):
    pg = PostgresSink()
    if not pg.enabled:
        return {"runs": [], "stats": None}
    s = settings.POSTGRES_SCHEMA
    loop = asyncio.get_running_loop()

    def q():
        with pg_connect() as conn:
            rows = conn.execute(f"""SELECT run_id, started_at, pod, trigger, sinks, customers, policies, updates, ok, duration_ms, error
                                    FROM {s}.generator_runs ORDER BY run_id DESC LIMIT %s""", (min(limit, 200),)).fetchall()
            stats = conn.execute(f"""SELECT (SELECT count(*) FROM {s}.customers), (SELECT count(*) FROM {s}.policies),
                                     (SELECT count(*) FROM {s}.generator_runs WHERE started_at > now() - interval '1 hour'),
                                     (SELECT count(*) FROM {s}.generator_runs WHERE started_at > now() - interval '1 hour' AND NOT ok)""").fetchone()
        keys = ["run_id", "started_at", "pod", "trigger", "sinks", "customers", "policies", "updates", "ok", "duration_ms", "error"]
        return [dict(zip(keys, r)) for r in rows], dict(zip(["customers", "policies", "runs_last_hour", "failed_last_hour"], stats))

    try:
        rows, stats = await loop.run_in_executor(None, q)
        return JSONResponse({"runs": [{**r, "started_at": r["started_at"].isoformat()} for r in rows], "stats": stats})
    except Exception as e:
        return JSONResponse({"runs": [], "stats": None, "error": str(e)})


@app.get("/api/jobs")
async def jobs(limit: int = 20):
    """The datasets generated on the Generate page that are still on the volume, newest first."""
    return {"jobs": service.list_jobs(max(1, min(limit, 100))), "keep_hours": settings.MAX_JOB_AGE_HOURS}


CUSTOMER_COLS = ["cust_id", "first_name", "last_name", "gender", "date_of_birth", "street_address", "city", "phone_number",
                 "email_address", "marital_status", "occupation", "date_joined", "annual_income", "health_status",
                 "preferred_contact", "governance", "locale", "source_system", "created_at", "updated_at"]
POLICY_COLS = ["contract_id", "cust_id", "policy_type", "policy_start_date", "policy_end_date", "premium_amount", "coverage_amount",
               "deductible", "policy_status", "claim_count", "last_payment_date", "insurer_name", "payment_frequency",
               "special_benefits", "locale", "source_system", "created_at", "updated_at"]


@app.get("/api/rows")
async def rows(limit: int = 25, flagged: bool = False, changed: bool = False):
    """Read-only look at what is in PostgreSQL right now: the newest customers with their policy, for a review by eye.
    `flagged` keeps the customers the generator planted a defect in, `changed` the ones an update touched after the insert."""
    pg = PostgresSink()
    if not pg.enabled:
        return {"rows": [], "error": None, "enabled": False}
    s, n = settings.POSTGRES_SCHEMA, max(1, min(limit, 200))
    where = [w for w, on in (("c.governance <> ''", flagged), ("c.updated_at > c.created_at + interval '1 second'", changed)) if on]
    loop = asyncio.get_running_loop()

    def q():
        with pg_connect() as conn:
            cur = conn.execute(
                f"""SELECT {', '.join('c.' + c for c in CUSTOMER_COLS)}, {', '.join('p.' + c + ' AS p_' + c for c in POLICY_COLS)}
                    FROM {s}.customers c LEFT JOIN LATERAL (SELECT * FROM {s}.policies p WHERE p.cust_id = c.cust_id
                                                            ORDER BY p.contract_id LIMIT 1) p ON true
                    {'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY c.updated_at DESC, c.cust_id DESC LIMIT %s""", (n,))
            out = []
            for r in cur.fetchall():
                vals = [v.isoformat() if hasattr(v, "isoformat") else float(v) if isinstance(v, Decimal) else v for v in r]
                out.append({"customer": dict(zip(CUSTOMER_COLS, vals[:len(CUSTOMER_COLS)])),
                            "policy": dict(zip(POLICY_COLS, vals[len(CUSTOMER_COLS):])) if vals[len(CUSTOMER_COLS)] is not None else None})
            return out

    try:
        return JSONResponse({"rows": await loop.run_in_executor(None, q), "enabled": True, "error": None,
                             "table": f"{s}.customers"})
    except Exception as e:
        return JSONResponse({"rows": [], "enabled": True, "error": str(e).splitlines()[0]})


# ---- documentation pages (kept) ------------------------------------------------------------------------------------------------
@app.get("/docs", response_class=HTMLResponse)
@app.get("/app-docs", response_class=HTMLResponse)
async def docs(request: Request):
    return templates.TemplateResponse(request, "docs.html", {"pod": settings.POD_NAME, "standalone": True})


@app.get("/api-docs", response_class=HTMLResponse)
async def api_docs(request: Request):
    return templates.TemplateResponse(request, "api-docs.html", {"pod": settings.POD_NAME, "standalone": True})
