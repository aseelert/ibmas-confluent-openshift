"""Command line for Jobs and CronJobs.
  python -m app.cli init-db     create schema, tables, Debezium role and publication (idempotent); needs POSTGRES_ADMIN_*
  python -m app.cli stream      one streaming round (what the CronJob runs); exit 1 when a sink failed
  python -m app.cli validate    end-to-end validation, exit 1 on a failed check
  python -m app.cli serve       the web UI / API (default in the container)
"""
import argparse
import json
import sys
import time

import psycopg
import structlog
from psycopg import sql

from . import service, validation
from .config import settings
from .sinks import postgres as pgmod

log = structlog.get_logger()


def init_db() -> int:
    s = settings
    if not s.POSTGRES_ADMIN_PASSWORD:
        print("POSTGRES_ADMIN_PASSWORD is required for init-db", file=sys.stderr)
        return 2
    deadline = time.time() + 120
    while True:                                             # the Job may start before PostgreSQL accepts connections
        try:
            admin = pgmod.connect(admin=True, dbname=s.POSTGRES_ADMIN_DB)   # the insurance database may not exist yet
            break
        except psycopg.OperationalError as e:
            if time.time() > deadline:
                print(f"PostgreSQL not reachable: {e}", file=sys.stderr)
                return 1
            time.sleep(3)
    with admin:
        # roles are cluster-wide; the database is created from the maintenance connection (CREATE DATABASE cannot run in a transaction)
        for role, pw, attrs in ((s.POSTGRES_USER, s.POSTGRES_PASSWORD, "LOGIN"), (s.DEBEZIUM_ROLE, s.DEBEZIUM_PASSWORD, "LOGIN REPLICATION")):
            pw = (pw or "").strip()          # secret files end with a newline; the shared debezium role must keep the password Connect reads from pg.properties
            if not pw:
                continue
            exists = admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
            admin.execute(sql.SQL("{} ROLE {} {} PASSWORD {}").format(
                sql.SQL("ALTER" if exists else "CREATE"), sql.Identifier(role), sql.SQL(attrs), sql.Literal(pw)))
        admin.commit()
    with pgmod.connect(admin=True, dbname=s.POSTGRES_ADMIN_DB, autocommit=True) as mnt:
        if not mnt.execute("SELECT 1 FROM pg_database WHERE datname = %s", (s.POSTGRES_DB,)).fetchone():
            mnt.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(s.POSTGRES_DB)))
    with pgmod.connect(admin=True) as admin:                 # now inside the insurance database
        pgmod.ensure_schema(admin)
        schema, app_user, dbz = pgmod.schema_ident(), sql.Identifier(s.POSTGRES_USER), sql.Identifier(s.DEBEZIUM_ROLE)
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {sc} TO {u}, {d}").format(sc=schema, u=app_user, d=dbz))
        admin.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {sc} TO {u}").format(sc=schema, u=app_user))
        admin.execute(sql.SQL("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {sc} TO {u}").format(sc=schema, u=app_user))
        admin.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {sc} TO {d}").format(sc=schema, d=dbz))
        # Debezium (pgoutput) reads a publication; creating it here means the connector needs no table ownership.
        exists = admin.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (s.PUBLICATION_NAME,)).fetchone()
        if not exists:
            admin.execute(sql.SQL("CREATE PUBLICATION {p} FOR TABLE {sc}.customers, {sc}.policies").format(
                p=sql.Identifier(s.PUBLICATION_NAME), sc=schema))
        admin.commit()
    print(json.dumps({"init_db": "ok", "schema": s.POSTGRES_SCHEMA, "publication": s.PUBLICATION_NAME}))
    return 0


def stream(interval: int | None, duration: int | None) -> int:
    """One round; with --interval/--duration (defaults from STREAM_*_SECONDS when --loop) repeat inside one CronJob run."""
    if interval is None:
        res = service.stream_round("cron")
    else:
        res = service.stream_loop(interval, duration if duration is not None else settings.STREAM_DURATION_SECONDS)
    print(json.dumps(res))
    return 0 if res["ok"] else 1


def validate() -> int:
    res = validation.run_all()
    for c in res["checks"]:
        print(f"{c['status'].upper():5} {c['name']:42} {c['detail']}")
    print(json.dumps(res["counts"]))
    return 0 if res["ok"] else 1


def serve() -> int:
    import uvicorn
    uvicorn.run("app.api:app", host="0.0.0.0", port=8087, log_level="info", proxy_headers=True, forwarded_allow_ips="*")
    return 0


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["init-db", "stream", "validate", "serve"], nargs="?", default="serve")
    p.add_argument("--loop", action="store_true", help="stream: repeat every STREAM_INTERVAL_SECONDS for STREAM_DURATION_SECONDS")
    p.add_argument("--interval", type=int, help="stream: seconds between rounds (implies --loop)")
    p.add_argument("--duration", type=int, help="stream: total seconds of one run")
    a = p.parse_args()
    if a.command == "stream":
        return stream(a.interval if a.interval else (settings.STREAM_INTERVAL_SECONDS if a.loop else None), a.duration)
    return {"init-db": init_db, "validate": validate, "serve": serve}[a.command]()


if __name__ == "__main__":
    sys.exit(main())
