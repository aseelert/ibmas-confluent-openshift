"""PostgreSQL sink: the system of record that Debezium reads. Sequences hand out ids, so several pods can write at once."""
import socket
from typing import Any

import psycopg
import structlog
from psycopg import sql

from ..config import settings
from ..records import parse_date
from .base import WriteResult

log = structlog.get_logger()

DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};
CREATE SEQUENCE IF NOT EXISTS {schema}.customer_seq;
CREATE SEQUENCE IF NOT EXISTS {schema}.policy_seq;
CREATE TABLE IF NOT EXISTS {schema}.customers (
  cust_id bigint PRIMARY KEY DEFAULT nextval('{schema}.customer_seq'),
  first_name text NOT NULL, last_name text NOT NULL, gender text,
  date_of_birth date, street_address text, city text, phone_number text,
  email_address text, marital_status text, occupation text, date_joined date,
  annual_income numeric(12,2), health_status text, preferred_contact text,
  governance text NOT NULL DEFAULT '', locale text NOT NULL DEFAULT 'en_US',
  source_system text NOT NULL DEFAULT 'postgres',
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS {schema}.policies (
  contract_id bigint PRIMARY KEY DEFAULT nextval('{schema}.policy_seq'),
  cust_id bigint NOT NULL REFERENCES {schema}.customers(cust_id) ON DELETE CASCADE,
  policy_type text, policy_start_date date, policy_end_date date,
  premium_amount numeric(10,2), coverage_amount numeric(12,2), deductible numeric(10,2),
  policy_status text, claim_count int, last_payment_date date, insurer_name text,
  payment_frequency text, special_benefits text,
  locale text NOT NULL DEFAULT 'en_US', source_system text NOT NULL DEFAULT 'postgres',
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS policies_cust_idx ON {schema}.policies(cust_id);
CREATE TABLE IF NOT EXISTS {schema}.generator_runs (
  run_id bigserial PRIMARY KEY, started_at timestamptz NOT NULL DEFAULT now(), pod text, trigger text,
  sinks text, customers int, policies int, updates int, ok boolean, duration_ms int, error text);
ALTER TABLE {schema}.customers REPLICA IDENTITY FULL;
ALTER TABLE {schema}.policies REPLICA IDENTITY FULL;
"""


def conninfo(admin: bool = False, dbname: str | None = None, s=None) -> dict[str, Any]:
    """`s` is only passed by the connection probe and the provisioning (a candidate that is not saved yet)."""
    s = s or settings
    return dict(host=s.POSTGRES_HOST, port=s.POSTGRES_PORT, dbname=dbname or s.POSTGRES_DB,
                user=s.POSTGRES_ADMIN_USER if admin else s.POSTGRES_USER,
                password=s.POSTGRES_ADMIN_PASSWORD if admin else s.POSTGRES_PASSWORD,
                sslmode=s.POSTGRES_SSLMODE, connect_timeout=s.POSTGRES_CONNECT_TIMEOUT,
                application_name=f"datagen-{s.POD_NAME}")


def connect(admin: bool = False, dbname: str | None = None, autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(**conninfo(admin, dbname), autocommit=autocommit)


def schema_ident() -> sql.Identifier:
    return sql.Identifier(settings.POSTGRES_SCHEMA)


def ensure_schema(conn: psycopg.Connection, schema: str | None = None) -> None:
    schema = schema or settings.POSTGRES_SCHEMA          # validated as an identifier in config.py
    conn.execute(sql.SQL(DDL.replace("'{schema}.", "'{schema_lit}.")).format(
        schema=sql.Identifier(schema), schema_lit=sql.SQL(schema)))
    conn.commit()


class PostgresSink:
    name = "postgres"

    def __init__(self):
        self.enabled = settings.POSTGRES_ENABLED

    def test_connection(self) -> tuple[bool, str]:
        if not self.enabled:
            return False, "PostgreSQL is not enabled (POSTGRES_ENABLED=false)"
        try:
            with connect() as conn:
                ver = conn.execute("SHOW server_version").fetchone()[0]
                has = conn.execute("SELECT to_regclass(%s)", (f"{settings.POSTGRES_SCHEMA}.customers",)).fetchone()[0]
            if not has:
                return False, f"Connected to PostgreSQL {ver}, but table {settings.POSTGRES_SCHEMA}.customers is missing (run init-db)"
            return True, f"Connected to PostgreSQL {ver} at {settings.POSTGRES_HOST}:{settings.POSTGRES_PORT}/{settings.POSTGRES_DB}"
        except Exception as e:
            return False, f"PostgreSQL connection failed: {e}"

    def allocate_ids(self, n: int) -> list[int]:
        """Reserve n customer ids from the shared sequence (safe with several pods)."""
        with connect() as conn:
            rows = conn.execute(sql.SQL("SELECT nextval({seq}) FROM generate_series(1, %s)").format(
                seq=sql.Literal(f"{settings.POSTGRES_SCHEMA}.customer_seq")), (n,)).fetchall()
        return [r[0] for r in rows]

    def write(self, customers: list[dict], policies: list[dict], locale: str) -> WriteResult:
        if not self.enabled:
            return WriteResult(self.name, False, message="PostgreSQL is not enabled (POSTGRES_ENABLED=false)")
        if not customers:
            return WriteResult(self.name, False, message="No customer data to send")
        s, src = settings.POSTGRES_SCHEMA, settings.POSTGRES_SOURCE_SYSTEM
        try:
            with connect() as conn:
                with conn.transaction():
                    cur = conn.cursor()
                    # New ids from the sequences. The records keep their relation: a policy is written with the new id of its customer.
                    cids = [r[0] for r in cur.execute(sql.SQL("SELECT nextval({q}) FROM generate_series(1, %s)").format(
                        q=sql.Literal(f"{s}.customer_seq")), (len(customers),)).fetchall()]
                    idmap = {c["CustID"]: new for c, new in zip(customers, cids)}
                    cur.executemany(sql.SQL("""INSERT INTO {t} (cust_id, first_name, last_name, gender, date_of_birth, street_address,
                        city, phone_number, email_address, marital_status, occupation, date_joined, annual_income, health_status,
                        preferred_contact, governance, locale, source_system)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""").format(
                        t=sql.Identifier(s, "customers")),
                        [(idmap[c["CustID"]], c["FirstName"], c["LastName"], c["Gender"], parse_date(c["DateOfBirth"]),
                          c["StreetAddress"], c["City"], c["PhoneNumber"], c["EmailAddress"], c["MaritalStatus"],
                          c["Occupation"], parse_date(c["DateJoined"]), c["AnnualIncome"], c["HealthStatus"],
                          c["PreferredContact"], c["Governance"] or "", locale, src) for c in customers])
                    ok_policies = [p for p in policies if p["CustID"] in idmap]
                    skipped = len(policies) - len(ok_policies)
                    if ok_policies:
                        pids = [r[0] for r in cur.execute(sql.SQL("SELECT nextval({q}) FROM generate_series(1, %s)").format(
                            q=sql.Literal(f"{s}.policy_seq")), (len(ok_policies),)).fetchall()]
                        cur.executemany(sql.SQL("""INSERT INTO {t} (contract_id, cust_id, policy_type, policy_start_date,
                            policy_end_date, premium_amount, coverage_amount, deductible, policy_status, claim_count,
                            last_payment_date, insurer_name, payment_frequency, special_benefits, locale, source_system)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""").format(t=sql.Identifier(s, "policies")),
                            [(pid, idmap[p["CustID"]], p["PolicyType"], parse_date(p["PolicyStartDate"]),
                              parse_date(p["PolicyEndDate"]), p["PremiumAmount"], p["CoverageAmount"], p["Deductible"],
                              p["PolicyStatus"], p["ClaimCount"], parse_date(p["LastPaymentDate"]), p["InsurerName"],
                              p["PaymentFrequency"], p["SpecialBenefits"], locale, src) for pid, p in zip(pids, ok_policies)])
            msg = f"{len(customers)} customers, {len(ok_policies)} policies written"
            return WriteResult(self.name, skipped == 0, len(customers), len(ok_policies),
                               msg + (f", {skipped} policies skipped (customer not in batch)" if skipped else ""), idmap_errors(skipped))
        except Exception as e:
            log.error("postgres_write_failed", error=str(e))
            return WriteResult(self.name, False, message=f"PostgreSQL write failed: {e}", errors=[str(e)])

    # ---- streaming helpers: updates (CDC update events), remediation, trimming ---------------------------------------
    def apply_updates(self, n: int) -> int:
        """n updates spread over policies (status, claims, payment) and customers (contact data, governance repair)."""
        if n <= 0 or not self.enabled:
            return 0
        s = settings.POSTGRES_SCHEMA
        pol_n, cust_n = (n + 1) // 2, n // 2
        changed = 0
        with connect() as conn, conn.transaction():
            cur = conn.cursor()
            if pol_n:
                cur.execute(sql.SQL("""UPDATE {p} SET
                      policy_status = CASE policy_status WHEN 'Pending' THEN 'Active' WHEN 'Aktiv' THEN 'Aktiv'
                                      WHEN 'Ausstehend' THEN 'Aktiv' ELSE policy_status END,
                      claim_count = claim_count + (random() < 0.3)::int, last_payment_date = current_date, updated_at = now()
                    WHERE contract_id IN (SELECT contract_id FROM {p}
                      WHERE contract_id >= (SELECT (random() * max(contract_id))::bigint FROM {p}) ORDER BY contract_id LIMIT %s)""")
                    .format(p=sql.Identifier(s, "policies")), (pol_n,))
                changed += cur.rowcount
            if cust_n:
                # Remediate one malformed e-mail per round when there is one (the governance flag goes away), else touch contact data.
                cur.execute(sql.SQL("""UPDATE {c} SET
                      email_address = regexp_replace(email_address, '@([^.]+)$', '@\\1.com'),
                      governance = coalesce(nullif(array_to_string(array_remove(string_to_array(governance, ','), 'wrongmail'), ','), ''), ''),
                      updated_at = now()
                    WHERE cust_id IN (SELECT cust_id FROM {c} WHERE governance LIKE '%%wrongmail%%' ORDER BY random() LIMIT %s)""")
                    .format(c=sql.Identifier(s, "customers")), (max(1, cust_n // 2),))
                changed += cur.rowcount
                cur.execute(sql.SQL("""UPDATE {c} SET phone_number = '+1-' || (200 + (random()*799)::int)::text || '-' || (1000 + (random()*8999)::int)::text,
                      updated_at = now()
                    WHERE cust_id IN (SELECT cust_id FROM {c}
                      WHERE cust_id >= (SELECT (random() * max(cust_id))::bigint FROM {c}) ORDER BY cust_id LIMIT %s)""")
                    .format(c=sql.Identifier(s, "customers")), (cust_n,))
                changed += cur.rowcount
        return changed

    def trim(self, max_customers: int) -> int:
        """Keep the table small: delete the oldest customers (and their policies, by cascade) above max_customers."""
        if max_customers <= 0 or not self.enabled:
            return 0
        s = settings.POSTGRES_SCHEMA
        with connect() as conn, conn.transaction():
            cur = conn.execute(sql.SQL("""DELETE FROM {c} WHERE cust_id IN (
                SELECT cust_id FROM {c} ORDER BY cust_id DESC OFFSET %s LIMIT 5000)""").format(c=sql.Identifier(s, "customers")),
                (max_customers,))
            return cur.rowcount

    def log_run(self, trigger: str, sinks: str, customers: int, policies: int, updates: int, ok: bool, ms: int, error: str | None):
        if not self.enabled:
            return
        try:
            with connect() as conn:
                conn.execute(sql.SQL("""INSERT INTO {r} (pod, trigger, sinks, customers, policies, updates, ok, duration_ms, error)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""").format(r=sql.Identifier(settings.POSTGRES_SCHEMA, "generator_runs")),
                    (settings.POD_NAME or socket.gethostname(), trigger, sinks, customers, policies, updates, ok, ms, error))
        except Exception as e:  # logging a run must never fail the run
            log.warning("postgres_log_run_failed", error=str(e))


def idmap_errors(skipped: int) -> list[str]:
    return [f"{skipped} policies reference a customer that is not in this batch"] if skipped else []
