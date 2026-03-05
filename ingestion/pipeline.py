"""
ingestion/pipeline.py
---------------------
Loads, cleans, and ingests NYC 311 service request data into PostgreSQL.

Reframing:
  - 311 service requests  →  data pipeline events
  - Agencies              →  pipeline / service owners
  - Resolution time       →  SLA compliance metric
  - Status lifecycle      →  event lifecycle (Open → Closed)

Design decisions:
-----------------
1. Chunked ingestion (default 5000 rows per batch)
   Loading 100k rows in one shot risks OOM on the pandas side and a
   single massive INSERT on the Postgres side. Chunking keeps memory
   flat and lets us log progress per batch.

2. SLA breach computed at ingestion time, not query time
   Computing is_sla_breached in SQL on every dashboard query would be
   expensive at scale. We compute it once during ingestion and store it
   as a boolean column — dashboard queries just filter on it.

3. Late-arriving event detection
   A record is "late-arriving" if the ingestion timestamp is more than
   24 hours after the created_date. In a real streaming pipeline this
   catches events that were delayed in transit. Here we simulate it by
   checking if created_date is more than 24h before the file's min date
   — a proxy for records that arrived in a later data dump.

4. Upsert on unique_key
   The NYC dataset can have duplicates across export runs. We use
   INSERT ... ON CONFLICT DO NOTHING so re-running the pipeline is safe.
"""

import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import text

sys.path.append(str(Path(__file__).resolve().parents[1]))
from database.models import (
    create_tables,
    get_engine,
    get_sla_threshold,
    quality_checks,
    service_events,
    sla_breaches,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
CHUNK_SIZE      = 5_000
LATE_THRESHOLD  = 24   # hours


# ---------------------------------------------------------------------------
# Step 1 — Load raw CSV
# ---------------------------------------------------------------------------

def load_raw(filepath: str | Path) -> pd.DataFrame:
    filepath = Path(filepath)
    if not filepath.exists():
        raise FileNotFoundError(f"Dataset not found: {filepath}")

    print(f"[ingestion] Loading {filepath.name} ...")
    df = pd.read_csv(filepath, low_memory=False)
    print(f"[ingestion] Raw shape: {df.shape}")
    return df


# ---------------------------------------------------------------------------
# Step 2 — Clean and normalise
# ---------------------------------------------------------------------------

def clean(df: pd.DataFrame) -> pd.DataFrame:
    print("[ingestion] Cleaning ...")

    # --- select and rename only the columns we need ---
    keep = {
        "unique_key":             "unique_key",
        "created_date":           "created_date",
        "closed_date":            "closed_date",
        "due_date":               "due_date",
        "agency":                 "agency",
        "agency_name":            "agency_name",
        "complaint_type":         "complaint_type",
        "descriptor":             "descriptor",
        "status":                 "status",
        "borough":                "borough",
        "open_data_channel_type": "open_data_channel_type",
    }
    df = df[[c for c in keep if c in df.columns]].rename(columns=keep)

    # --- parse dates ---
    for col in ["created_date", "closed_date", "due_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    # --- drop rows missing critical fields ---
    before = len(df)
    df = df.dropna(subset=["unique_key", "created_date", "agency"])
    print(f"[ingestion] Dropped {before - len(df)} rows missing key fields")

    # --- normalise strings ---
    df["agency"]   = df["agency"].str.strip().str.upper()
    df["status"]   = df["status"].str.strip().str.title()
    df["borough"]  = df["borough"].str.strip().str.title()
    df["unique_key"] = df["unique_key"].astype(str).str.strip()

    # --- compute resolution_hours ---
    df["resolution_hours"] = (
        (df["closed_date"] - df["created_date"])
        .dt.total_seconds() / 3600
    ).where(df["closed_date"].notna())

    # --- compute is_sla_breached ---
    # Use due_date if available, else fall back to agency SLA threshold
    def _breached(row):
        if pd.isna(row["closed_date"]):
            return None   # can't determine for open tickets
        if pd.notna(row.get("due_date")):
            return row["closed_date"] > row["due_date"]
        threshold = get_sla_threshold(row["agency"])
        return (row["resolution_hours"] or 0) > threshold

    print("[ingestion] Computing SLA breach flags ...")
    df["is_sla_breached"] = df.apply(_breached, axis=1)

    # --- compute is_late_arriving ---
    # Records created more than LATE_THRESHOLD hours before the dataset
    # min date are treated as late-arriving in a simulated batch context
    min_date = df["created_date"].min()
    df["is_late_arriving"] = (
        (min_date - df["created_date"]).dt.total_seconds() / 3600
        > LATE_THRESHOLD
    ).fillna(False)

    df["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None)

    print(f"[ingestion] Clean shape: {df.shape}")
    return df


# ---------------------------------------------------------------------------
# Step 3 — Data quality check
# ---------------------------------------------------------------------------

def run_quality_check(df: pd.DataFrame, batch_id: str) -> dict:
    """
    Run validation checks on the cleaned DataFrame before ingestion.

    Checks:
      - null closed_date     (open tickets — expected, not a failure)
      - null agency          (critical — should be 0 after cleaning)
      - duplicate unique_key (indicates upstream data issue)
      - late-arriving events (pipeline delay signal)
      - missing due_date     (SLA can't be computed from due_date)
      - overall completeness (% rows with all key fields populated)
    """
    total             = len(df)
    null_closed       = df["closed_date"].isna().sum()
    null_agency       = df["agency"].isna().sum()
    duplicate_keys    = df["unique_key"].duplicated().sum()
    late_arriving     = df["is_late_arriving"].sum()
    missing_due_date  = df["due_date"].isna().sum() if "due_date" in df.columns else total

    # completeness = rows where all critical fields are non-null
    critical_cols = ["unique_key", "created_date", "agency", "status"]
    complete_rows = df[critical_cols].notna().all(axis=1).sum()
    completeness  = round(complete_rows / total * 100, 2) if total else 0

    # fail if duplicates exist or agency nulls sneak through
    passed         = (duplicate_keys == 0) and (null_agency == 0)
    failure_reason = None
    if duplicate_keys > 0:
        failure_reason = f"{duplicate_keys} duplicate unique_keys detected"
    if null_agency > 0:
        failure_reason = (failure_reason or "") + f" | {null_agency} null agency values"

    result = {
        "batch_id":         batch_id,
        "checked_at":       datetime.now(timezone.utc).replace(tzinfo=None),
        "total_records":    int(total),
        "null_closed_date": int(null_closed),
        "null_agency":      int(null_agency),
        "duplicate_keys":   int(duplicate_keys),
        "late_arriving":    int(late_arriving),
        "missing_due_date": int(missing_due_date),
        "completeness_pct": float(completeness),
        "pass":             bool(passed),
        "failure_reason":   failure_reason,
    }

    print("\n[quality] ── Check results ─────────────────────────────────")
    for k, v in result.items():
        print(f"  {k:<22} {v}")
    print(f"  {'result':<22} {'✓ PASS' if passed else '✗ FAIL'}")

    return result


# ---------------------------------------------------------------------------
# Step 4 — Ingest to PostgreSQL
# ---------------------------------------------------------------------------

def ingest(df: pd.DataFrame, engine) -> int:
    """
    Insert cleaned records into service_events in chunks.
    Uses ON CONFLICT DO NOTHING so re-runs are safe.
    Returns total rows inserted.
    """
    cols = [
        "unique_key", "created_date", "closed_date", "due_date",
        "agency", "agency_name", "complaint_type", "descriptor",
        "status", "borough", "open_data_channel_type",
        "resolution_hours", "is_sla_breached", "is_late_arriving",
        "ingested_at",
    ]

    # only keep columns that exist
    cols      = [c for c in cols if c in df.columns]
    total_in  = 0
    n_chunks  = (len(df) // CHUNK_SIZE) + 1

    print(f"\n[ingestion] Inserting {len(df):,} rows in chunks of {CHUNK_SIZE:,} ...")

    for i, start in enumerate(range(0, len(df), CHUNK_SIZE)):
        chunk = df[cols].iloc[start : start + CHUNK_SIZE]

        # convert NaT to None explicitly for datetime columns
        date_cols = ["created_date", "closed_date", "due_date", "ingested_at"]
        for col in date_cols:
            if col in chunk.columns:
                chunk[col] = chunk[col].astype(object).where(chunk[col].notna(), None)
        records = chunk.where(pd.notna(chunk), None).to_dict(orient="records")

        with engine.begin() as conn:
            conn.execute(
                text(f"""
                    INSERT INTO service_events
                        ({', '.join(cols)})
                    VALUES
                        ({', '.join(':' + c for c in cols)})
                    ON CONFLICT (unique_key) DO NOTHING
                """),
                records,
            )

        total_in += len(chunk)
        print(f"  Chunk {i+1}/{n_chunks} — {total_in:,} rows processed", end="\r")

    print(f"\n[ingestion] Done — {total_in:,} rows processed")
    return total_in


def ingest_sla_breaches(df: pd.DataFrame, engine) -> None:
    """
    Write breached records to the sla_breaches table for fast dashboard queries.
    """
    breached = df[df["is_sla_breached"] == True].copy()
    if breached.empty:
        print("[ingestion] No SLA breaches found in this batch")
        return

    breached["breach_hours"] = (
        (breached["closed_date"] - breached["due_date"])
        .dt.total_seconds() / 3600
    ).where(breached["due_date"].notna())

    cols = [
        "unique_key", "agency", "complaint_type", "created_date",
        "due_date", "closed_date", "breach_hours", "borough"
    ]
    cols    = [c for c in cols if c in breached.columns]
    date_cols = ["created_date", "closed_date", "due_date"]
    for col in date_cols:
        if col in breached.columns:
            breached[col] = breached[col].astype(object).where(breached[col].notna(), None)
    records = breached[cols].where(pd.notna(breached[cols]), None).to_dict(orient="records")


    with engine.begin() as conn:
        conn.execute(
            text(f"""
                INSERT INTO sla_breaches
                    ({', '.join(cols)})
                VALUES
                    ({', '.join(':' + c for c in cols)})
                ON CONFLICT DO NOTHING
            """),
            records,
        )
    print(f"[ingestion] Logged {len(breached):,} SLA breaches")


# ---------------------------------------------------------------------------
# Master pipeline
# ---------------------------------------------------------------------------

def run_pipeline(filepath: str | Path, database_url: str | None = None) -> None:
    engine   = get_engine(database_url)
    create_tables(engine)

    # load
    raw_df   = load_raw(filepath)

    # clean
    clean_df = clean(raw_df)

    # quality check
    batch_id = str(uuid.uuid4())[:8]
    qc       = run_quality_check(clean_df, batch_id)

    # write quality check result
    with engine.begin() as conn:
        conn.execute(quality_checks.insert(), [qc])

    if not qc["pass"]:
        print(f"\n[ingestion] ✗ Quality check FAILED — {qc['failure_reason']}")
        print("[ingestion] Aborting ingestion. Fix upstream data issues first.")
        return

    # ingest events
    ingest(clean_df, engine)

    # ingest breach records
    ingest_sla_breaches(clean_df, engine)

    print("\n[ingestion] Pipeline complete ✓")
    print(f"  Batch ID      : {batch_id}")
    print(f"  Total records : {qc['total_records']:,}")
    print(f"  Completeness  : {qc['completeness_pct']}%")
    print(f"  SLA breaches  : {(clean_df['is_sla_breached']==True).sum():,}")
    print(f"  Late arriving : {qc['late_arriving']:,}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Run SLA monitoring ingestion pipeline")
    parser.add_argument("data_path", help="Path to 311_requests.csv")
    parser.add_argument("--db",      help="PostgreSQL connection URL (optional)", default=None)
    args = parser.parse_args()
    run_pipeline(args.data_path, args.db)