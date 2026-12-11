"""MCP server of the app: Model Context Protocol over HTTP (JSON-RPC 2.0, POST /mcp), so an AI client such as Claude can read the demo
and run it: pipeline state, live topic values, a stream round, the validation, the Flink statements and the data model.

Every tool calls the matching REST route of this app in process (ASGI), so a tool answers exactly like the page and the API do and
there is one code path. Read tools are open to every client; the two tools that write (`run_round`, `set_stream_settings`) are
only offered when MCP_WRITE=true (default true in the demo, set false for a shared environment). Nothing here returns a secret:
the routes already scrub them.

Connect Claude Code:   claude mcp add --transport http insurance https://<route>/mcp
"""
import json
from typing import Any

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from ..config import settings

router = APIRouter()
PROTOCOL = "2025-03-26"
SERVER = {"name": "insurance-bublex", "version": "1.0.0"}

FLINK = [
    {"statement": "insurance-customers-postgres", "reads": "insurance.bronze.customers", "writes": "insurance.silver.customers",
     "logic": "four rules (e-mail present, e-mail valid, marital status present, age 18..90) computed from the real columns; only rows with no violation pass"},
    {"statement": "insurance-violations-postgres", "reads": "insurance.bronze.customers", "writes": "insurance.silver.violations",
     "logic": "the same four rules; one row per broken rule with the reason (append only)"},
    {"statement": "insurance-policies", "reads": "insurance.bronze.policies + insurance.silver.customers", "writes": "insurance.silver.policies_enriched",
     "logic": "left join; customer_clean is false when the customer is not in silver (rejected or not seen yet)"},
    {"statement": "insurance-gold-kpis", "reads": "insurance.silver.customers", "writes": "insurance.gold.customer_kpis",
     "logic": "GROUP BY source_system: customers, avg_age, avg_income, total_income"},
    {"statement": "insurance-gold-segments", "reads": "insurance.silver.customers", "writes": "insurance.gold.income_by_segment",
     "logic": "customers and avg_income per marital status and per age group"},
    {"statement": "insurance-gold-minute", "reads": "insurance.silver.customers", "writes": "insurance.gold.customers_per_minute",
     "logic": "tumbling 1 minute window: new_customers, avg_age, avg_income, total_income"},
]

TOPIC_KEYS = ["bronze_customers", "bronze_policies", "direct_customers", "direct_policies", "silver_customers", "silver_policies",
              "silver_violations", "gold_kpis", "gold_segments", "gold_minute"]


def _tools() -> list[dict[str, Any]]:
    obj = lambda props=None, req=None: {"type": "object", "properties": props or {}, **({"required": req} if req else {})}
    tools = [
        ("pipeline_overview", "Live counts and rates of every topic of the pipeline (bronze, silver, violations, gold) for the last N minutes.",
         obj({"minutes": {"type": "integer", "default": 15}})),
        ("analytics_values", "Distributions of the correct customers in silver (age, income, marital status, e-mail providers) and of the failed ones.",
         obj({"minutes": {"type": "integer", "default": 15}})),
        ("topic_records", "The newest records of one topic. key is one of: " + ", ".join(TOPIC_KEYS) + ".",
         obj({"key": {"type": "string", "enum": TOPIC_KEYS}, "limit": {"type": "integer", "default": 10}}, ["key"])),
        ("validate_setup", "Run the end to end validation (PostgreSQL, Kafka, Schema Registry, Connect, Flink, canary) and return every check.",
         obj({"canary": {"type": "boolean", "default": True}})),
        ("list_runs", "The newest generator rounds (trigger, sinks, rows, ok, duration, error).", obj({"limit": {"type": "integer", "default": 10}})),
        ("data_settings", "How the data is generated: realistic distribution on or off, the four defect shares, the share of rows the Avro schema refuses.", obj()),
        ("flink_statements", "The Flink SQL statements: what each reads, writes and which rules it applies.", obj()),
        ("data_model", "The layers and topics: bronze, silver (correct rows), violations (rejected rows with reason), gold (aggregates from silver).", obj()),
    ]
    if settings.MCP_WRITE:
        tools += [
            ("run_round", "Run one streaming round now: new customers (and updates) into the chosen sinks. Writes data.",
             obj({"customers": {"type": "integer", "default": 5}, "updates": {"type": "integer", "default": 0}, "sinks": {"type": "array", "items": {"type": "string", "enum": ["postgres", "kafka", "oracle"]}}})),
        ]
    return [{"name": n, "description": d, "inputSchema": s} for n, d, s in tools]


async def _call(request: Request, method: str, path: str, **kw) -> Any:
    transport = httpx.ASGITransport(app=request.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://app", timeout=120) as c:
        r = await c.request(method, path, **kw)
    try:
        body = r.json()
    except ValueError:
        body = r.text
    if r.status_code >= 400:
        raise ValueError(f"{path} answered {r.status_code}: {str(body)[:300]}")
    return body


async def _run_tool(request: Request, name: str, a: dict[str, Any]) -> Any:
    if name == "pipeline_overview":
        return await _call(request, "GET", "/api/analytics/overview", params={"minutes": a.get("minutes", 15)})
    if name == "analytics_values":
        return await _call(request, "GET", "/api/analytics/values", params={"minutes": a.get("minutes", 15)})
    if name == "topic_records":
        if a.get("key") not in TOPIC_KEYS:
            raise ValueError("key must be one of: " + ", ".join(TOPIC_KEYS))
        return await _call(request, "GET", f"/api/analytics/topic/{a['key']}", params={"limit": min(int(a.get("limit", 10)), 50)})
    if name == "validate_setup":
        return await _call(request, "GET", "/api/validate", params={"canary": str(bool(a.get("canary", True))).lower()})
    if name == "list_runs":
        return await _call(request, "GET", "/api/runs", params={"limit": min(int(a.get("limit", 10)), 50)})
    if name == "data_settings":
        return {"realistic_data": settings.REALISTIC_DATA, "stream_sinks": settings.stream_sink_list,
                "defect_shares_percent": {"missing_email": settings.STREAM_MISSING_EMAILS, "malformed_email": settings.STREAM_MALFORMED_EMAILS,
                                          "missing_marital_status": settings.STREAM_MISSING_MARITAL, "age_out_of_range": settings.STREAM_OUT_OF_RANGE_AGES},
                "schema_breakers_percent": settings.STREAM_SCHEMA_BREAKERS, "locale": settings.STREAM_LOCALE,
                "note": "Defects are valid Avro values and are found by Flink; schema breakers (text income) are refused by the Avro schema on the direct Kafka path only."}
    if name == "flink_statements":
        return FLINK
    if name == "data_model":
        return {"bronze": ["insurance.bronze.customers", "insurance.bronze.policies (Debezium)", "insurance.bronze.customers_direct, policies_direct (generator Kafka sink)"],
                "silver": {"insurance.silver.customers": "only customers that pass the four rules",
                           "insurance.silver.violations": "the rejected rows, one per broken rule, with the reason",
                           "insurance.silver.policies_enriched": "policies joined with the clean customer"},
                "gold": {"insurance.gold.customer_kpis": "per source system", "insurance.gold.income_by_segment": "per marital status and age group",
                         "insurance.gold.customers_per_minute": "per source and minute"},
                "rule": "gold is computed from silver only; the generator's governance column is informational and never used"}
    if name == "run_round" and settings.MCP_WRITE:
        body = {"customers": int(a.get("customers", 5)), "updates": int(a.get("updates", 0)), "sample": 0}
        if a.get("sinks"):
            body["sinks"] = a["sinks"]
        return await _call(request, "POST", "/api/stream/run", json=body)
    raise ValueError(f"unknown tool {name}")


def _ok(id_: Any, result: Any) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "result": result}


def _err(id_: Any, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}


async def _handle(request: Request, msg: dict[str, Any]) -> dict | None:
    method, id_, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if id_ is None:                                     # a notification (initialized, cancelled): no answer
        return None
    if method == "initialize":
        return _ok(id_, {"protocolVersion": PROTOCOL, "capabilities": {"tools": {"listChanged": False}}, "serverInfo": SERVER,
                         "instructions": "Insurance demo: PostgreSQL -> Debezium -> Kafka -> Flink SQL (silver = correct rows, violations = rejected rows, gold = aggregates). Start with pipeline_overview."})
    if method == "ping":
        return _ok(id_, {})
    if method == "tools/list":
        return _ok(id_, {"tools": _tools()})
    if method == "tools/call":
        try:
            out = await _run_tool(request, params.get("name", ""), params.get("arguments") or {})
            return _ok(id_, {"content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False, default=str)[:60000]}], "isError": False})
        except Exception as e:                          # a failing tool is an answer the model can read, not a protocol error
            return _ok(id_, {"content": [{"type": "text", "text": f"{type(e).__name__}: {e}"}], "isError": True})
    return _err(id_, -32601, f"method not found: {method}")


@router.post("/mcp")
async def mcp(request: Request):
    try:
        msg = await request.json()
    except ValueError:
        return JSONResponse(_err(None, -32700, "parse error"), status_code=400)
    if isinstance(msg, list):
        outs = [o for o in [await _handle(request, m) for m in msg] if o is not None]
        return JSONResponse(outs) if outs else Response(status_code=202)
    out = await _handle(request, msg)
    return JSONResponse(out) if out is not None else Response(status_code=202)


@router.get("/mcp")
async def mcp_info():
    return {"server": SERVER, "protocol": PROTOCOL, "transport": "streamable HTTP, POST JSON-RPC to /mcp",
            "tools": [t["name"] for t in _tools()], "write_tools": settings.MCP_WRITE,
            "connect": "claude mcp add --transport http insurance <this url>/mcp"}
