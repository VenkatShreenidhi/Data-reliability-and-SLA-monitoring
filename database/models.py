"""
database/models.py
------------------
PostgreSQL schema definitions and SQL query helpers for the
SLA Monitoring Platform.

Tables:
  - service_events      : cleaned, ingested 311 service requests
  - quality_checks      : per-batch data quality validation results
  - sla_breaches        : computed SLA breach records

Design notes:
-------------
- We use SQLAlchemy Core (not ORM) — gives us raw SQL control while
  still handling connection pooling and parameterised queries safely.
- SLA threshold is set per agency based on NYC's published response
  time targets. Not a single global threshold — that would be wrong
  for a dataset where DOT (roads) has a different SLA than NYPD.
- Indexes on agency, status, created_date because those are the three
  columns every dashboard query filters on.
"""

import os
from datetime import datetime
from typing import Optional
from dotenv import load_dotenv
load_dotenv()

from sqlalchemy import (
    Boolean, Column, DateTime, Float, Index,
    Integer, MetaData, String, Table, Text,
    create_engine, text,
)
from sqlalchemy.engine import Engine

# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

def get_engine(database_url: Optional[str] = None) -> Engine:
    """
    Create a SQLAlchemy engine.
    Reads DATABASE_URL from environment if not passed directly.

    Expected format:
      postgresql://user:password@localhost:5432/sla_monitoring
    """
    url = database_url or os.environ.get(
        "DATABASE_URL",
        "postgresql://postgres:postgres@localhost:5432/sla_monitoring"
    )
    return create_engine(url, pool_pre_ping=True, echo=False)


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

metadata = MetaData()

service_events = Table(
    "service_events",
    metadata,
    Column("id",                    Integer, primary_key=True, autoincrement=True),
    Column("unique_key",            String(50),  nullable=False, unique=True),
    Column("created_date",          DateTime,    nullable=False),
    Column("closed_date",           DateTime,    nullable=True),
    Column("due_date",              DateTime,    nullable=True),
    Column("agency",                String(20),  nullable=False),
    Column("agency_name",           String(200), nullable=True),
    Column("complaint_type",        String(200), nullable=True),
    Column("descriptor",            String(200), nullable=True),
    Column("status",                String(50),  nullable=True),
    Column("borough",               String(50),  nullable=True),
    Column("open_data_channel_type",String(50),  nullable=True),
    # computed at ingestion time
    Column("resolution_hours",      Float,       nullable=True),   # closed - created
    Column("is_sla_breached",       Boolean,     nullable=True),   # closed > due_date
    Column("is_late_arriving",      Boolean,     default=False),   # arrived > 24h after created
    Column("ingested_at",           DateTime,    default=datetime.utcnow),

    # indexes for dashboard query performance
    Index("ix_service_events_agency",       "agency"),
    Index("ix_service_events_status",       "status"),
    Index("ix_service_events_created_date", "created_date"),
    Index("ix_service_events_borough",      "borough"),
)

quality_checks = Table(
    "quality_checks",
    metadata,
    Column("id",                Integer, primary_key=True, autoincrement=True),
    Column("batch_id",          String(50),  nullable=False),
    Column("checked_at",        DateTime,    default=datetime.utcnow),
    Column("total_records",     Integer,     nullable=False),
    Column("null_closed_date",  Integer,     nullable=False),   # open tickets
    Column("null_agency",       Integer,     nullable=False),
    Column("duplicate_keys",    Integer,     nullable=False),
    Column("late_arriving",     Integer,     nullable=False),
    Column("missing_due_date",  Integer,     nullable=False),
    Column("completeness_pct",  Float,       nullable=False),   # % fully complete rows
    Column("pass",              Boolean,     nullable=False),   # overall batch pass/fail
    Column("failure_reason",    Text,        nullable=True),
)

sla_breaches = Table(
    "sla_breaches",
    metadata,
    Column("id",                Integer, primary_key=True, autoincrement=True),
    Column("unique_key",        String(50),  nullable=False),
    Column("agency",            String(20),  nullable=False),
    Column("complaint_type",    String(200), nullable=True),
    Column("created_date",      DateTime,    nullable=False),
    Column("due_date",          DateTime,    nullable=True),
    Column("closed_date",       DateTime,    nullable=True),
    Column("breach_hours",      Float,       nullable=True),    # how late
    Column("borough",           String(50),  nullable=True),
    Column("recorded_at",       DateTime,    default=datetime.utcnow),

    Index("ix_sla_breaches_agency",  "agency"),
    Index("ix_sla_breaches_created", "created_date"),
)


def create_tables(engine: Engine) -> None:
    """Create all tables if they don't already exist."""
    metadata.create_all(engine)
    print("[database] Tables created (or already exist)")


def drop_tables(engine: Engine) -> None:
    """Drop all tables — use carefully, destroys all data."""
    metadata.drop_all(engine)
    print("[database] Tables dropped")


# ---------------------------------------------------------------------------
# SLA thresholds per agency
# Based on NYC's published agency response time targets
# ---------------------------------------------------------------------------

# hours allowed to resolve, keyed by agency code
SLA_THRESHOLDS: dict[str, int] = {
    "DOT":   168,   # Dept of Transportation   — 7 days
    "NYPD":  72,    # Police Dept              — 3 days
    "DSNY":  24,    # Sanitation               — 1 day
    "DEP":   72,    # Env Protection           — 3 days
    "HPD":   336,   # Housing Preservation     — 14 days
    "DOB":   168,   # Buildings                — 7 days
    "DOHMH": 72,    # Health & Mental Hygiene  — 3 days
    "DPR":   120,   # Parks & Recreation       — 5 days
    "TLC":   72,    # Taxi & Limousine         — 3 days
    "DEFAULT": 120, # fallback — 5 days
}


def get_sla_threshold(agency: str) -> int:
    """Return SLA threshold in hours for a given agency code."""
    return SLA_THRESHOLDS.get(agency.upper(), SLA_THRESHOLDS["DEFAULT"])


# ---------------------------------------------------------------------------
# SQL query helpers (used by dashboard and API)
# ---------------------------------------------------------------------------

def query_sla_summary(engine: Engine) -> list[dict]:
    """
    SLA breach rate per agency.
    Only counts closed tickets (open ones can't be breached yet).
    """
    sql = text("""
        SELECT
            agency,
            agency_name,
            COUNT(*)                                        AS total_closed,
            SUM(CASE WHEN is_sla_breached THEN 1 ELSE 0 END) AS breached,
            ROUND(
                100.0 * SUM(CASE WHEN is_sla_breached THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0), 2
            )                                               AS breach_rate_pct,
            ROUND(AVG(resolution_hours)::numeric, 1)        AS avg_resolution_hours
        FROM service_events
        WHERE status = 'Closed'
          AND closed_date IS NOT NULL
        GROUP BY agency, agency_name
        ORDER BY breach_rate_pct DESC
    """)
    with engine.connect() as conn:
        result = conn.execute(sql)
        return [dict(row._mapping) for row in result]


def query_latency_trend(engine: Engine, agency: Optional[str] = None) -> list[dict]:
    """
    Weekly average resolution time trend.
    Optionally filtered by agency.
    """
    where = "WHERE status = 'Closed' AND closed_date IS NOT NULL"
    if agency:
        where += f" AND agency = :agency"

    sql = text(f"""
        SELECT
            DATE_TRUNC('week', created_date)    AS week,
            agency,
            ROUND(AVG(resolution_hours)::numeric, 1) AS avg_resolution_hours,
            COUNT(*)                            AS ticket_count
        FROM service_events
        {where}
        GROUP BY week, agency
        ORDER BY week ASC
    """)
    params = {"agency": agency} if agency else {}
    with engine.connect() as conn:
        result = conn.execute(sql, params)
        return [dict(row._mapping) for row in result]


def query_success_rate(engine: Engine) -> list[dict]:
    """
    Daily ticket resolution success rate (closed on time / total closed).
    """
    sql = text("""
        SELECT
            DATE_TRUNC('day', created_date)     AS day,
            COUNT(*)                            AS total,
            SUM(CASE WHEN status = 'Closed' AND NOT is_sla_breached
                     THEN 1 ELSE 0 END)         AS resolved_on_time,
            ROUND(
                100.0 * SUM(CASE WHEN status = 'Closed' AND NOT is_sla_breached
                                 THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0), 2
            )                                   AS success_rate_pct
        FROM service_events
        GROUP BY day
        ORDER BY day ASC
    """)
    with engine.connect() as conn:
        result = conn.execute(sql)
        return [dict(row._mapping) for row in result]


def query_quality_history(engine: Engine, limit: int = 20) -> list[dict]:
    """Most recent data quality check results."""
    sql = text("""
        SELECT *
        FROM quality_checks
        ORDER BY checked_at DESC
        LIMIT :limit
    """)
    with engine.connect() as conn:
        result = conn.execute(sql, {"limit": limit})
        return [dict(row._mapping) for row in result]


def query_open_tickets_by_borough(engine: Engine) -> list[dict]:
    """Count of currently open tickets by borough."""
    sql = text("""
        SELECT
            borough,
            COUNT(*) AS open_tickets
        FROM service_events
        WHERE status = 'Open'
        GROUP BY borough
        ORDER BY open_tickets DESC
    """)
    with engine.connect() as conn:
        result = conn.execute(sql)
        return [dict(row._mapping) for row in result]


# ---------------------------------------------------------------------------
# Smoke test
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    engine = get_engine()
    create_tables(engine)
    print("[database] Schema ready")