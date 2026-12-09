import asyncio
from pathlib import Path
from typing import Literal, Optional

import structlog
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from . import service, validation
from .config import settings
from .sinks.postgres import PostgresSink, connect as pg_connect

log = structlog.get_logger()
BASE = Path(__file__).parent
app = FastAPI(title="Insurance Data Generator API", version="2.0.0",
              description="Generates insurance customers and policies with controlled quality issues for PostgreSQL, Kafka and Oracle, "
                          "and validates the pipeline PostgreSQL -> Debezium -> Kafka -> Flink SQL.",
              docs_url="/swagger", redoc_url=None)
templates = Jinja2Templates(directory=str(BASE / "templates"))
app.mount("/static", StaticFiles(directory=str(BASE / "static")), name="static")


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
    return templates.TemplateResponse(request, "index.html", {"kafka_default_format": settings.KAFKA_MESSAGE_FORMAT,
                                                              "pod": settings.POD_NAME})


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


# ---- documentation pages (kept) ------------------------------------------------------------------------------------------------
@app.get("/docs", response_class=HTMLResponse)
@app.get("/app-docs", response_class=HTMLResponse)
async def docs(request: Request):
    return templates.TemplateResponse(request, "docs.html", {})


@app.get("/api-docs", response_class=HTMLResponse)
async def api_docs(request: Request):
    return templates.TemplateResponse(request, "api-docs.html", {})
