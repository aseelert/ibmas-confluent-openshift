"""JDBC URL <-> the classic connection variables.

The sinks keep reading POSTGRES_HOST/PORT/DB and ORACLE_CONNECTION_STRING. A JDBC URL is only another way to type them, because
that is the form people copy out of DataStage, DBeaver or a connector config."""
from typing import Any, Optional
from urllib.parse import parse_qs, quote, unquote, urlsplit

SSLMODES = {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}


def parse_postgres(url: str) -> dict[str, Any]:
    """jdbc:postgresql://host[:port]/db[?sslmode=..&currentSchema=..&user=..&password=..] (postgresql:// and postgres:// too)."""
    raw = url.strip()
    if raw.lower().startswith("jdbc:"):
        raw = raw[5:]
    parts = urlsplit(raw)
    if parts.scheme.lower() not in ("postgresql", "postgres"):
        raise ValueError("PostgreSQL JDBC URL must look like jdbc:postgresql://host:5432/database")
    if not parts.hostname:
        raise ValueError("PostgreSQL JDBC URL has no host")
    db = unquote(parts.path.lstrip("/"))
    if not db:
        raise ValueError("PostgreSQL JDBC URL has no database (jdbc:postgresql://host:5432/database)")
    try:
        port = parts.port or 5432
    except ValueError:
        raise ValueError("PostgreSQL JDBC URL has an invalid port") from None
    q = {k: v[-1] for k, v in parse_qs(parts.query).items()}
    sslmode = q.get("sslmode")
    if sslmode is None and q.get("ssl", "").lower() == "true":
        sslmode = "require"
    if sslmode is not None and sslmode not in SSLMODES:
        raise ValueError(f"sslmode must be one of {', '.join(sorted(SSLMODES))}")
    return {"host": parts.hostname, "port": port, "db": db, "sslmode": sslmode,
            "schema": q.get("currentSchema") or None,
            "user": unquote(parts.username) if parts.username else q.get("user"),
            "password": unquote(parts.password) if parts.password else q.get("password")}


def postgres_url(host: str, port: int, db: str, sslmode: Optional[str] = None, schema: Optional[str] = None) -> str:
    """Never contains credentials: the URL is shown in the UI and in logs."""
    q = "&".join(f"{k}={quote(str(v))}" for k, v in (("sslmode", sslmode), ("currentSchema", schema)) if v)
    h = f"[{host}]" if ":" in host else host
    return f"jdbc:postgresql://{h}:{port}/{quote(db)}" + (f"?{q}" if q else "")


def parse_oracle(url: str) -> dict[str, Any]:
    """jdbc:oracle:thin:[user/password]@//host[:port]/service  (the // is optional). The old host:port:SID form is rejected:
    python-oracledb's easy connect string addresses a service name, a SID would silently mean something else."""
    raw = url.strip()
    low = raw.lower()
    if not low.startswith("jdbc:oracle:thin:"):
        raise ValueError("Oracle JDBC URL must look like jdbc:oracle:thin:@//host:1521/service")
    rest = raw[len("jdbc:oracle:thin:"):]
    if "@" not in rest:
        raise ValueError("Oracle JDBC URL must look like jdbc:oracle:thin:@//host:1521/service")
    cred, target = rest.split("@", 1)
    user = password = None
    if cred:
        user, _, password = cred.partition("/")
    target = target[2:] if target.startswith("//") else target
    if target.startswith("("):
        raise ValueError("Oracle descriptor URLs are not supported here, use jdbc:oracle:thin:@//host:1521/service")
    if "/" not in target:
        raise ValueError("Oracle JDBC URL needs a service name: jdbc:oracle:thin:@//host:1521/service (the host:port:SID form is not supported)")
    hostport, service = target.split("/", 1)
    if not hostport or not service:
        raise ValueError("Oracle JDBC URL needs host and service: jdbc:oracle:thin:@//host:1521/service")
    if ":" not in hostport:
        hostport += ":1521"
    return {"dsn": f"{hostport}/{service}", "user": user or None, "password": password or None}


def oracle_url(dsn: str) -> str:
    return f"jdbc:oracle:thin:@//{dsn}"


def host_port(endpoint: str, default_port: int) -> tuple[str, int]:
    """'host', 'host:port', '[::1]:port' or a URL -> (host, port)."""
    e = endpoint.strip()
    if "://" in e:
        p = urlsplit(e)
        return p.hostname or "", p.port or (443 if p.scheme == "https" else 80 if p.scheme == "http" else default_port)
    p = urlsplit("//" + e)
    return p.hostname or "", p.port or default_port
