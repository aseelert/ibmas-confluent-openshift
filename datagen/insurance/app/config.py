"""Settings from environment variables (and an optional .env file). Names of the KAFKA_* and ORACLE_* variables are unchanged
from the original generator; POSTGRES_*, validation and streaming settings are new."""
import re
from functools import lru_cache
from pathlib import Path
from typing import Optional

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from . import jdbc

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,29}$")
ORACLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")     # Oracle allows $ and # (common users: C##CDCDEMO)
PG_USER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.@$-]{0,62}$")          # only ever passed as a parameter or a quoted identifier
TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{1,249}$")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", case_sensitive=True, extra="ignore")

    # --- general ---
    DEBUG: bool = False
    OUTPUT_DIR: Path = Path("output")
    MAX_JOB_AGE_HOURS: int = 24
    POD_NAME: str = Field(default="local", validation_alias="HOSTNAME")
    ALLOW_UI_CONNECTIONS: bool = True        # false: the Connections page is read-only, targets come from the environment only

    # --- Kafka (direct producer) ---
    KAFKA_ENABLED: bool = False
    KAFKA_FLAVOR: str = "auto"               # auto | kafka | confluent_platform | confluent_cloud: only drives checks and hints
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_CUSTOMER_TOPIC: str = "insurance.bronze.customers_direct"
    KAFKA_POLICY_TOPIC: str = "insurance.bronze.policies_direct"
    KAFKA_SECURITY_PROTOCOL: str = "PLAINTEXT"
    KAFKA_SASL_MECHANISM: Optional[str] = None
    KAFKA_SASL_USERNAME: Optional[str] = None
    KAFKA_SASL_PASSWORD: Optional[str] = None
    KAFKA_SSL_CA_LOCATION: Optional[str] = None
    KAFKA_SASL_CREDENTIALS_FILE: Optional[str] = None   # CFK style file with username=... / password=... lines (secret key plain.txt)
    KAFKA_MESSAGE_FORMAT: str = "json"
    KAFKA_SCHEMA_REGISTRY_URL: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_API_KEY: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_API_SECRET: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_CREDENTIALS_SOURCE: str = "USER_INFO"
    KAFKA_AUTO_CREATE_TOPICS: bool = True
    KAFKA_PARTITIONS: int = 3
    KAFKA_REPLICATION_FACTOR: int = 3        # capped to the number of brokers when topics are created
    KAFKA_MIN_ISR: int = 2                   # capped to the replication factor
    KAFKA_CANARY_TOPIC: str = "insurance.ops.healthcheck"

    # --- PostgreSQL ---
    POSTGRES_ENABLED: bool = False
    POSTGRES_JDBC_URL: Optional[str] = None  # optional: jdbc:postgresql://host:5432/db?sslmode=..; wins over HOST/PORT/DB/SSLMODE
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "insurance"
    POSTGRES_USER: str = "datagen"
    POSTGRES_PASSWORD: Optional[str] = None
    POSTGRES_SCHEMA: str = "insurance"
    POSTGRES_SSLMODE: str = "prefer"
    POSTGRES_CONNECT_TIMEOUT: int = 5
    POSTGRES_ADMIN_DB: str = "postgres"      # init-db connects here first to CREATE DATABASE POSTGRES_DB
    POSTGRES_ADMIN_USER: str = "postgres"    # only used by `python -m app.cli init-db`
    POSTGRES_ADMIN_PASSWORD: Optional[str] = None
    POSTGRES_SOURCE_SYSTEM: str = "postgres"
    DEBEZIUM_ROLE: str = "debezium"
    DEBEZIUM_PASSWORD: Optional[str] = None
    PUBLICATION_NAME: str = "dbz_insurance"
    SLOT_NAME: str = "debezium_insurance"

    # --- Oracle ---
    ORACLE_ENABLED: bool = False
    ORACLE_JDBC_URL: Optional[str] = None    # optional: jdbc:oracle:thin:@//host:1521/service; wins over ORACLE_CONNECTION_STRING
    ORACLE_CONNECTION_STRING: str = "localhost:1521/XEPDB1"
    ORACLE_USERNAME: str = "SYSTEM"
    ORACLE_PASSWORD: str = "oracle"
    ORACLE_SCHEMA: str = "CDCDEMO"
    ORACLE_SCHEMA_PASSWORD: Optional[str] = None
    ORACLE_CUSTOMERS_TABLE: str = "ibmas_customers"
    ORACLE_POLICIES_TABLE: str = "ibmas_policies"

    # --- end-to-end validation (Connect, Flink, topics written by Debezium and Flink) ---
    CONNECT_URL: Optional[str] = None
    CONNECTOR_NAME: str = "cfk-connect-insurance-postgres"
    CMF_URL: Optional[str] = None
    CMF_ENVIRONMENT: str = "insurance-demo"
    FLINK_STATEMENT_PREFIX: str = "insurance-"
    CDC_CUSTOMER_TOPIC: str = "insurance.bronze.customers"
    CDC_POLICY_TOPIC: str = "insurance.bronze.policies"
    CURATED_CUSTOMER_TOPIC: str = "insurance.silver.customers"
    CURATED_POLICY_TOPIC: str = "insurance.silver.policies_enriched"
    GOVERNANCE_TOPIC: str = "insurance.silver.violations"
    AGGREGATE_TOPIC: str = "insurance.gold.quality_by_source"

    # --- streaming (CronJob) ---
    STREAM_SINKS: str = "postgres"           # comma separated: postgres,kafka,oracle
    STREAM_CUSTOMERS: int = 5
    STREAM_UPDATES: int = 3
    STREAM_LOCALE: str = "en_US"
    STREAM_INTERVAL_SECONDS: int = 10        # a CronJob fires at most once a minute: one run loops with this interval
    STREAM_DURATION_SECONDS: int = 55        # how long one CronJob run keeps looping (must be below the 60 s schedule)
    STREAM_MAX_CUSTOMERS: int = 20000        # PostgreSQL keeps at most this many customers, the oldest are deleted (0 = no limit)
    STREAM_MISSING_EMAILS: float = 5
    STREAM_MALFORMED_EMAILS: float = 2
    STREAM_MISSING_MARITAL: float = 3
    STREAM_OUT_OF_RANGE_AGES: float = 1

    @field_validator("*", mode="before")
    @classmethod
    def _empty_to_none(cls, v, info):
        # ".env" files and Kubernetes manifests often carry KEY= with no value; treat as unset for Optional fields.
        if v == "" and cls.model_fields[info.field_name].default is None:
            return None
        return v

    @field_validator("KAFKA_MESSAGE_FORMAT")
    @classmethod
    def _fmt(cls, v):
        v = v.lower()
        if v not in {"json", "avro"}:
            raise ValueError("KAFKA_MESSAGE_FORMAT must be 'json' or 'avro'")
        return v

    @field_validator("KAFKA_FLAVOR")
    @classmethod
    def _flavor(cls, v):
        v = v.lower().replace("-", "_")
        if v not in {"auto", "kafka", "confluent_platform", "confluent_cloud"}:
            raise ValueError("KAFKA_FLAVOR must be auto, kafka, confluent_platform or confluent_cloud")
        return v

    @field_validator("KAFKA_CUSTOMER_TOPIC", "KAFKA_POLICY_TOPIC", "KAFKA_CANARY_TOPIC", "CDC_CUSTOMER_TOPIC", "CDC_POLICY_TOPIC",
                     "CURATED_CUSTOMER_TOPIC", "CURATED_POLICY_TOPIC", "GOVERNANCE_TOPIC", "AGGREGATE_TOPIC")
    @classmethod
    def _topic(cls, v):
        # The original check rejected dots and hyphens, which are valid Kafka topic characters (and used by this platform).
        if not TOPIC_RE.match(v):
            raise ValueError(f"invalid Kafka topic name {v!r} (letters, digits, '.', '_' and '-' only)")
        return v

    @field_validator("POSTGRES_SCHEMA", "DEBEZIUM_ROLE", "PUBLICATION_NAME", "SLOT_NAME")
    @classmethod
    def _ident(cls, v):
        if not IDENT_RE.match(v):
            raise ValueError(f"{v!r} is not a safe SQL identifier (letters, digits, '_', max 30)")
        return v

    @field_validator("ORACLE_SCHEMA", "ORACLE_CUSTOMERS_TABLE", "ORACLE_POLICIES_TABLE")
    @classmethod
    def _oracle_ident(cls, v):
        # Checked on its own: a PostgreSQL rule must never reject a valid Oracle name (C##CDCDEMO, APP$DATA).
        if not ORACLE_IDENT_RE.match(v):
            raise ValueError(f"{v!r} is not a safe Oracle identifier (letters, digits, '_', '$', '#')")
        return v

    @field_validator("POSTGRES_USER")
    @classmethod
    def _pg_user(cls, v):
        if not PG_USER_RE.match(v):
            raise ValueError(f"{v!r} is not a valid PostgreSQL user name")
        return v

    @model_validator(mode="after")
    def _jdbc_urls(self):
        # Runs before _cross. The JDBC form is a convenience: it is split into the classic variables, which every sink reads.
        if self.POSTGRES_JDBC_URL:
            p = jdbc.parse_postgres(self.POSTGRES_JDBC_URL)
            self.POSTGRES_HOST, self.POSTGRES_PORT, self.POSTGRES_DB = p["host"], p["port"], p["db"]
            for key, attr in (("sslmode", "POSTGRES_SSLMODE"), ("user", "POSTGRES_USER"), ("password", "POSTGRES_PASSWORD")):
                if p.get(key):
                    setattr(self, attr, p[key])
            if p.get("schema"):
                if not IDENT_RE.match(p["schema"]):
                    raise ValueError(f"currentSchema {p['schema']!r} is not a safe SQL identifier")
                self.POSTGRES_SCHEMA = p["schema"]
        if self.ORACLE_JDBC_URL:
            o = jdbc.parse_oracle(self.ORACLE_JDBC_URL)
            self.ORACLE_CONNECTION_STRING = o["dsn"]
            if o.get("user"):
                self.ORACLE_USERNAME = o["user"]
            if o.get("password"):
                self.ORACLE_PASSWORD = o["password"]
        return self

    @model_validator(mode="after")
    def _sasl_file(self):
        import os
        f = self.KAFKA_SASL_CREDENTIALS_FILE
        if f and os.path.exists(f) and not (self.KAFKA_SASL_USERNAME and self.KAFKA_SASL_PASSWORD):
            kv = dict(l.rstrip("\n").split("=", 1) for l in open(f) if "=" in l)
            self.KAFKA_SASL_USERNAME, self.KAFKA_SASL_PASSWORD = kv.get("username"), kv.get("password")
        return self

    @model_validator(mode="after")
    def _cross(self):
        if self.KAFKA_ENABLED:
            if ":" not in self.KAFKA_BOOTSTRAP_SERVERS:
                raise ValueError("KAFKA_BOOTSTRAP_SERVERS must look like host:port[,host:port]")
            if self.KAFKA_MESSAGE_FORMAT == "avro" and not self.KAFKA_SCHEMA_REGISTRY_URL:
                raise ValueError("KAFKA_SCHEMA_REGISTRY_URL is required when KAFKA_MESSAGE_FORMAT=avro")
        if self.ORACLE_ENABLED and ("/" not in self.ORACLE_CONNECTION_STRING):
            raise ValueError("ORACLE_CONNECTION_STRING must look like host:port/service")
        return self

    @property
    def stream_sink_list(self) -> list[str]:
        return [s.strip().lower() for s in self.STREAM_SINKS.split(",") if s.strip()]

    @property
    def kafka_flavor(self) -> str:
        """The kind of Kafka behind the bootstrap servers. 'auto' reads it from the addresses: *.confluent.cloud is Confluent Cloud,
        a Schema Registry, Connect or CMF URL means Confluent Platform, everything else is plain Apache Kafka. The producer code is
        the same for all three; the flavour only selects which mistakes the connection check looks for."""
        if self.KAFKA_FLAVOR != "auto":
            return self.KAFKA_FLAVOR
        if ".confluent.cloud" in self.KAFKA_BOOTSTRAP_SERVERS.lower():
            return "confluent_cloud"
        if self.KAFKA_SCHEMA_REGISTRY_URL or self.CONNECT_URL or self.CMF_URL:
            return "confluent_platform"
        return "kafka"

    @property
    def schema_registry_auth(self) -> Optional[str]:
        if self.KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO:
            return self.KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO
        if self.KAFKA_SCHEMA_REGISTRY_API_KEY and self.KAFKA_SCHEMA_REGISTRY_API_SECRET:
            return f"{self.KAFKA_SCHEMA_REGISTRY_API_KEY}:{self.KAFKA_SCHEMA_REGISTRY_API_SECRET}"
        return None


@lru_cache
def get_settings() -> Settings:
    s = Settings()
    s.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    return s


settings = get_settings()
