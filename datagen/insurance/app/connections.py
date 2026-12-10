"""Connection settings that can be changed in the UI, layered over the environment.

Precedence: UI override (file <OUTPUT_DIR>/connections.json) > environment / .env > built-in default.

* The environment stays the default and is never written to. Removing an override brings the environment value back.
* Overrides are copied onto the one `settings` object every sink already reads, so the Kafka, Oracle and PostgreSQL code paths
  are the same with and without overrides.
* The file lives next to the job files (the shared volume on OpenShift), so both web replicas use the same targets. Each request
  compares the file's mtime and re-applies when another replica changed it.
* Jobs and CronJobs (`python -m app.cli stream|init-db|validate`) never read the file: scheduled generation keeps the environment.
* Secrets are write-only: the API reports whether one is set and where it comes from, never the value.
"""
import json
import os
import threading
from typing import Any, Optional

import structlog
from pydantic import ValidationError

from . import jdbc
from .config import Settings, settings

log = structlog.get_logger()

FILE_NAME = "connections.json"
SSLMODES = ["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]


def _f(key: str, label: str, kind: str = "text", help: str = "", options: Optional[list[str]] = None,
       secret: bool = False, placeholder: str = "", wide: bool = False) -> dict[str, Any]:
    return {"key": key, "label": label, "kind": kind, "help": help, "options": options, "secret": secret,
            "placeholder": placeholder, "wide": wide}


# One description drives the API, the validation and the form in the UI.
SERVICES: list[dict[str, Any]] = [
    {"id": "postgres", "label": "PostgreSQL", "role": "System of record. Debezium reads its change log into Kafka.",
     "enabled_key": "POSTGRES_ENABLED", "jdbc_key": "POSTGRES_JDBC_URL",
     "fields": [
         _f("POSTGRES_ENABLED", "Use PostgreSQL", "bool"),
         _f("POSTGRES_JDBC_URL", "JDBC URL", "jdbc", "Paste a JDBC URL to fill host, port, database, SSL mode and schema in one go.",
            placeholder="jdbc:postgresql://host:5432/insurance?sslmode=require", wide=True),
         _f("POSTGRES_HOST", "Host", placeholder="postgres.confluent.svc.cluster.local"),
         _f("POSTGRES_PORT", "Port", "int"),
         _f("POSTGRES_DB", "Database", help="Created by “Create database and tables” when it does not exist."),
         _f("POSTGRES_SCHEMA", "Schema", help="Holds customers, policies and generator_runs."),
         _f("POSTGRES_USER", "User"),
         _f("POSTGRES_PASSWORD", "Password", "secret", secret=True),
         _f("POSTGRES_SSLMODE", "SSL mode", "select", options=SSLMODES)]},
    {"id": "kafka", "label": "Kafka", "role": "Direct producer: customers and policies as JSON or Avro.",
     "enabled_key": "KAFKA_ENABLED",
     "fields": [
         _f("KAFKA_ENABLED", "Use Kafka", "bool"),
         _f("KAFKA_FLAVOR", "Kind of cluster", "flavor", options=["auto", "kafka", "confluent_platform", "confluent_cloud"],
            help="Selects the hints and the checks. The producer is the same for all three.", wide=True),
         _f("KAFKA_BOOTSTRAP_SERVERS", "Bootstrap servers", help="host:port, several separated by commas. No scheme in front.",
            placeholder="kafka.confluent.svc.cluster.local:9071", wide=True),
         _f("KAFKA_SECURITY_PROTOCOL", "Security protocol", "select", options=["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]),
         _f("KAFKA_SASL_MECHANISM", "SASL mechanism", "select", options=["", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"],
            help="Empty means PLAIN when a user name is set."),
         _f("KAFKA_SASL_USERNAME", "SASL user"),
         _f("KAFKA_SASL_PASSWORD", "SASL password", "secret", secret=True),
         _f("KAFKA_SSL_CA_LOCATION", "CA certificate file", help="Path inside the container, for example a mounted secret. "
            "Leave empty for certificates signed by a public CA.", placeholder="/etc/datagen-ca/tls.crt", wide=True),
         _f("KAFKA_MESSAGE_FORMAT", "Message format", "select", options=["json", "avro"],
            help="Avro needs the Schema Registry below."),
         _f("KAFKA_CUSTOMER_TOPIC", "Customer topic"),
         _f("KAFKA_POLICY_TOPIC", "Policy topic")]},
    {"id": "schema_registry", "label": "Schema Registry", "role": "Stores the Avro schemas of the Kafka topics.",
     "enabled_key": None,
     "fields": [
         _f("KAFKA_SCHEMA_REGISTRY_URL", "URL", placeholder="https://schemaregistry.confluent.svc.cluster.local:8081", wide=True),
         _f("KAFKA_SCHEMA_REGISTRY_API_KEY", "API key / user", help="Confluent Cloud: the Schema Registry API key, not the cluster key."),
         _f("KAFKA_SCHEMA_REGISTRY_API_SECRET", "API secret / password", "secret", secret=True),
         _f("KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "Basic auth as user:password", "secret", secret=True, wide=True,
            help="Alternative to key and secret in one value. Wins when both are set.")]},
    {"id": "oracle", "label": "Oracle", "role": "Optional relational target with English and German table sets.",
     "enabled_key": "ORACLE_ENABLED", "jdbc_key": "ORACLE_JDBC_URL",
     "fields": [
         _f("ORACLE_ENABLED", "Use Oracle", "bool"),
         _f("ORACLE_JDBC_URL", "JDBC URL", "jdbc", "Paste a thin JDBC URL to fill the connection string.",
            placeholder="jdbc:oracle:thin:@//host:1521/FREEPDB1", wide=True),
         _f("ORACLE_CONNECTION_STRING", "Connection string", help="host:port/service", placeholder="oracle:1521/FREEPDB1", wide=True),
         _f("ORACLE_USERNAME", "User"),
         _f("ORACLE_PASSWORD", "Password", "secret", secret=True),
         _f("ORACLE_SCHEMA", "Schema", help="Owner of the tables."),
         _f("ORACLE_SCHEMA_PASSWORD", "Schema password", "secret", secret=True,
            help="Only used to create the schema user when it does not exist."),
         _f("ORACLE_CUSTOMERS_TABLE", "Customers table", help="Base name, _EN and _DE are appended."),
         _f("ORACLE_POLICIES_TABLE", "Policies table", help="Base name, _EN and _DE are appended.")]},
    {"id": "connect", "label": "Kafka Connect", "role": "Runs the Debezium connector. Only read for validation.",
     "enabled_key": None,
     "fields": [
         _f("CONNECT_URL", "REST URL", placeholder="https://connect.confluent.svc.cluster.local:8083", wide=True),
         _f("CONNECTOR_NAME", "Connector name", wide=True)]},
    {"id": "flink", "label": "Flink SQL (CMF)", "role": "Confluent Manager for Apache Flink. Only read for validation.",
     "enabled_key": None,
     "fields": [
         _f("CMF_URL", "CMF URL", placeholder="http://cmf-service.confluent.svc.cluster.local:80", wide=True),
         _f("CMF_ENVIRONMENT", "Environment"),
         _f("FLINK_STATEMENT_PREFIX", "Statement prefix")]},
]

# What changes in the Kafka form per kind of cluster: wording, examples, and the values a preset click fills in.
FLAVORS: dict[str, dict[str, Any]] = {
    "kafka": {
        "label": "Apache Kafka", "blurb": "Open source brokers, for example the local Docker stack. Usually PLAINTEXT, Schema Registry optional.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "PLAINTEXT", "KAFKA_SASL_MECHANISM": "", "KAFKA_SSL_CA_LOCATION": ""},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "localhost:9092"},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "http://localhost:8081"}}},
    "confluent_platform": {
        "label": "Confluent Platform", "blurb": "Self-managed, for example CFK on OpenShift: SASL_SSL with PLAIN users and the "
                 "platform's own CA, Schema Registry over HTTPS.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN"},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "kafka.confluent.svc.cluster.local:9071"},
                   "KAFKA_SSL_CA_LOCATION": {"placeholder": "/etc/datagen-ca/tls.crt"},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "https://schemaregistry.confluent.svc.cluster.local:8081"}}},
    "confluent_cloud": {
        "label": "Confluent Cloud", "blurb": "Managed: one public bootstrap endpoint, always SASL_SSL with PLAIN, the cluster API key "
                 "as user and the API secret as password. Schema Registry has its own endpoint and its own API key.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN", "KAFKA_SSL_CA_LOCATION": ""},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "pkc-xxxxx.eu-central-1.aws.confluent.cloud:9092"},
                   "KAFKA_SASL_USERNAME": {"label": "Cluster API key"},
                   "KAFKA_SASL_PASSWORD": {"label": "Cluster API secret"},
                   "KAFKA_SSL_CA_LOCATION": {"hidden": True},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "https://psrc-xxxxx.eu-central-1.aws.confluent.cloud"},
                   "KAFKA_SCHEMA_REGISTRY_API_KEY": {"label": "Schema Registry API key"},
                   "KAFKA_SCHEMA_REGISTRY_API_SECRET": {"label": "Schema Registry API secret"}}},
}

JDBC_KEYS = {"POSTGRES_JDBC_URL", "ORACLE_JDBC_URL"}
KEYS: list[str] = [f["key"] for s in SERVICES for f in s["fields"] if f["key"] not in JDBC_KEYS]
SECRETS: set[str] = {f["key"] for s in SERVICES for f in s["fields"] if f["secret"]}
PG_PARTS = ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_SSLMODE", "POSTGRES_SCHEMA")

_lock = threading.Lock()
_applied: Optional[tuple] = None        # signature of the override file that is currently copied onto `settings`


class ConnectionError_(ValueError):
    """A value the user can fix (shown as it is in the UI)."""


def path():
    return settings.OUTPUT_DIR / FILE_NAME


def _signature() -> Optional[tuple]:
    try:
        st = path().stat()
        return (str(path()), st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def load() -> dict[str, Any]:
    try:
        data = json.loads(path().read_text(encoding="utf-8"))
        return {k: v for k, v in data.items() if k in KEYS} if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write(overrides: dict[str, Any]) -> None:
    p = path()
    if not overrides:
        p.unlink(missing_ok=True)
        return
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".json.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)      # holds passwords: owner only
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(overrides, fh, indent=1)
    tmp.replace(p)


def _readable(error: ValidationError) -> str:
    out = []
    for e in error.errors():
        loc = ".".join(str(x) for x in e["loc"]) or "settings"
        out.append(f"{loc}: {e['msg'].removeprefix('Value error, ')}" if e["loc"] else e["msg"].removeprefix("Value error, "))
    return "; ".join(out)


def build(overrides: dict[str, Any]) -> Settings:
    """Environment plus overrides, validated with the same rules as a start from the environment."""
    base = Settings()
    values = {k: getattr(base, k) for k in KEYS}
    values.update(overrides)
    # The JDBC URLs of the environment are already split into `base`; passing None stops them from overwriting an override.
    values.update(POSTGRES_JDBC_URL=None, ORACLE_JDBC_URL=None)
    try:
        return Settings(**values)
    except ValidationError as e:
        raise ConnectionError_(_readable(e)) from None


def expand(values: dict[str, Any]) -> dict[str, Any]:
    """Split JDBC URLs into the classic variables and drop what is not a change (an empty secret means 'keep')."""
    out: dict[str, Any] = {}
    for key, value in values.items():
        if key in JDBC_KEYS:
            continue
        if key not in KEYS:
            raise ConnectionError_(f"{key} cannot be changed here")
        if key in SECRETS and value == "":
            continue
        if isinstance(value, str):
            value = value.strip()
            field = Settings.model_fields[key]
            if value == "" and field.default is not None and field.annotation is str:
                raise ConnectionError_(f"{key} must not be empty")
        out[key] = value
    try:
        if values.get("POSTGRES_JDBC_URL"):
            p = jdbc.parse_postgres(values["POSTGRES_JDBC_URL"])
            out.update(POSTGRES_HOST=p["host"], POSTGRES_PORT=p["port"], POSTGRES_DB=p["db"])
            for src, dst in (("sslmode", "POSTGRES_SSLMODE"), ("schema", "POSTGRES_SCHEMA"), ("user", "POSTGRES_USER"),
                             ("password", "POSTGRES_PASSWORD")):
                if p.get(src):
                    out[dst] = p[src]
        if values.get("ORACLE_JDBC_URL"):
            o = jdbc.parse_oracle(values["ORACLE_JDBC_URL"])
            out["ORACLE_CONNECTION_STRING"] = o["dsn"]
            if o.get("user"):
                out["ORACLE_USERNAME"] = o["user"]
            if o.get("password"):
                out["ORACLE_PASSWORD"] = o["password"]
    except ValueError as e:
        raise ConnectionError_(str(e)) from None
    return out


def candidate(values: Optional[dict[str, Any]] = None) -> Settings:
    """What the settings would be with `values` on top of the saved overrides. Nothing is stored (used by 'Test connection')."""
    merged = load() if settings.ALLOW_UI_CONNECTIONS else {}
    for k, v in expand(values or {}).items():
        if v is None:
            merged.pop(k, None)
        else:
            merged[k] = v
    return build(merged)


def _copy(new: Settings) -> None:
    for k in KEYS:
        setattr(settings, k, getattr(new, k))


def apply(force: bool = False) -> None:
    """Bring `settings` in line with the override file. Cheap when nothing changed (one stat call)."""
    global _applied
    sig = _signature() if settings.ALLOW_UI_CONNECTIONS else None
    if sig == _applied and not force:
        return
    with _lock:
        try:
            _copy(build(load() if sig else {}))
        except Exception as e:               # a broken file must not take the application down: keep what is active
            log.warning("connection_overrides_ignored", error=str(e))
        _applied = sig


def restore_environment() -> None:
    """Forget what was applied and go back to the environment (tests, and DELETE without a file)."""
    global _applied
    with _lock:
        _copy(build({}))
        _applied = None


def update(values: dict[str, Any]) -> None:
    if not settings.ALLOW_UI_CONNECTIONS:
        raise PermissionError("Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")
    overrides = load()
    for k, v in expand(values).items():
        if v is None:
            overrides.pop(k, None)
        else:
            overrides[k] = v
    build(overrides)                         # validate before anything is written
    _write(overrides)
    apply(force=True)


def reset(service: Optional[str] = None) -> None:
    if not settings.ALLOW_UI_CONNECTIONS:
        raise PermissionError("Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")
    overrides = load()
    if service is None:
        overrides = {}
    else:
        spec = next((s for s in SERVICES if s["id"] == service), None)
        if spec is None:
            raise ConnectionError_(f"unknown service {service!r}")
        for f in spec["fields"]:
            overrides.pop(f["key"], None)
    _write(overrides)
    apply(force=True)


def describe() -> dict[str, Any]:
    """Effective settings for the UI: value, where it comes from, and what the environment says. Secrets are never returned."""
    overrides = load() if settings.ALLOW_UI_CONNECTIONS else {}
    base = Settings()
    from_env = base.model_fields_set

    def source(key: str) -> str:
        return "ui" if key in overrides else "env" if key in from_env else "default"

    services = []
    for spec in SERVICES:
        fields = []
        for f in spec["fields"]:
            key, item = f["key"], dict(f)
            if key == "POSTGRES_JDBC_URL":
                item["value"] = jdbc.postgres_url(settings.POSTGRES_HOST, settings.POSTGRES_PORT, settings.POSTGRES_DB,
                                                  settings.POSTGRES_SSLMODE, settings.POSTGRES_SCHEMA)
                item["env_value"] = jdbc.postgres_url(base.POSTGRES_HOST, base.POSTGRES_PORT, base.POSTGRES_DB,
                                                      base.POSTGRES_SSLMODE, base.POSTGRES_SCHEMA)
                item["source"] = "ui" if any(k in overrides for k in PG_PARTS) else \
                    "env" if any(k in from_env for k in PG_PARTS) else "default"
            elif key == "ORACLE_JDBC_URL":
                item["value"] = jdbc.oracle_url(settings.ORACLE_CONNECTION_STRING)
                item["env_value"] = jdbc.oracle_url(base.ORACLE_CONNECTION_STRING)
                item["source"] = source("ORACLE_CONNECTION_STRING")
            elif f["secret"]:
                item.update(value=None, is_set=bool(getattr(settings, key)), env_set=bool(getattr(base, key)), source=source(key))
            else:
                item.update(value=getattr(settings, key), env_value=getattr(base, key), source=source(key))
            fields.append(item)
        keys = [f["key"] for f in spec["fields"]]
        services.append({"id": spec["id"], "label": spec["label"], "role": spec["role"], "enabled_key": spec["enabled_key"],
                         "enabled": getattr(settings, spec["enabled_key"]) if spec["enabled_key"] else None,
                         "overridden": sorted(k for k in keys if k in overrides), "fields": fields})
    return {"editable": settings.ALLOW_UI_CONNECTIONS, "overrides": len(overrides), "services": services,
            "flavors": FLAVORS, "kafka_flavor": settings.kafka_flavor, "pod": settings.POD_NAME}
