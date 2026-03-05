# Data Reliability & SLA Monitoring Platform

Event-driven data platform for monitoring pipeline SLA compliance, data quality,
and resolution latency — built on NYC 311 service requests reframed as pipeline events.

---

## Background

Most data reliability projects either use synthetic data or monitor toy pipelines.
This one uses a real, messy, high-volume dataset — 100k+ NYC 311 service requests —
and reframes it as a B2B data pipeline monitoring problem.

The mapping:
- 311 service requests → data pipeline events
- Agencies (DSNY, DOT, NYPD...) → pipeline / service owners
- Resolution time → SLA compliance metric
- Status lifecycle (Open → In Progress → Closed) → event lifecycle

The result is a platform that ingests, validates, and monitors real event streams
the same way you'd monitor production data pipelines — with SLA breach detection,
data quality checks, and a live dashboard.

---

## What it monitors

**SLA compliance**
Each agency has a different SLA threshold based on NYC's published response targets
— DOT gets 168 hours (road repairs), DSNY gets 24 hours (sanitation), NYPD gets 72.
A single global threshold would be wrong. Breach detection respects this per-agency
contract, falling back to the due_date column where available.

**Data quality validations**
Every ingestion batch runs automated checks before any data touches the database:
- Null detection on critical fields (agency, created_date, unique_key)
- Duplicate unique_key detection (upstream data integrity signal)
- Late-arriving event detection (records arriving in a later dump than their created_date suggests)
- Missing due_date coverage (affects SLA computability)
- Overall completeness score (% rows with all critical fields populated)

The pipeline aborts if duplicates or null agencies are found — quality gates
ingestion rather than letting bad data propagate silently.

**Latency trends**
Weekly average resolution time per agency. Spikes indicate either volume surges
(e.g. DSNY during a snowstorm) or genuine pipeline degradation worth investigating.

**Success rate**
Daily on-time resolution rate with a 7-day rolling average to smooth noise.
A 90% SLA target line is overlaid so degradation events are immediately visible.

---

## Dataset

NYC 311 Service Requests (2025–present)
Source: https://data.cityofnewyork.us/resource/erm2-nwe9.csv

Download 100k recent rows:
```
https://data.cityofnewyork.us/resource/erm2-nwe9.csv?$limit=100000&$where=created_date>'2025-01-01T00:00:00'
```

Save as `data/311_requests.csv`. The dataset is gitignored — download it fresh.

---

## Project structure

```
sla_monitoring/
├── data/                        # raw dataset goes here (gitignored)
├── database/
│   └── models.py                # PostgreSQL schema, SLA thresholds, query helpers
├── ingestion/
│   └── pipeline.py              # load → clean → validate → ingest
├── dashboard/
│   └── app.py                   # Streamlit monitoring dashboard (5 pages)
├── requirements.txt
└── .gitignore
```

---

## Setup

```bash
git clone <repo>
cd sla_monitoring
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

**PostgreSQL setup**
```bash
createdb sla_monitoring
```

Create a `.env` file in the project root:
```
DATABASE_URL=postgresql://YOUR_USERNAME@localhost:5432/sla_monitoring
```
Replace `YOUR_USERNAME` with the output of `whoami`.

---

## Running it

**1. Run the ingestion pipeline**
```bash
python -m ingestion.pipeline data/311_requests.csv
```

This will:
1. Load and clean the raw CSV
2. Compute resolution hours and SLA breach flags per agency threshold
3. Run automated quality checks — aborts if critical issues found
4. Insert records in chunks of 5,000 (keeps memory flat on large datasets)
5. Log breach records to a separate table for fast dashboard queries

**2. Start the dashboard**
```bash
streamlit run dashboard/app.py
```

Open `http://localhost:8501`

---

## Dashboard pages

**Overview** — total closed tickets, SLA breaches, breach rate by agency,
avg resolution time. DSNY consistently leads breach rate during winter months
due to snow complaint volume overwhelming 24h SLA targets.

**Latency Trends** — weekly avg resolution time filterable by agency.
Spikes in DSNY during February 2026 correlate directly with snowstorm events
visible in the complaint_type distribution.

**Success Rate** — daily on-time resolution with 7-day rolling average.
90% target line overlaid. Drops below target are immediately visible
without needing to query the database manually.

**Data Quality** — batch-level quality check history, completeness over time,
validation breakdown for the most recent batch. Built so you can tell at a
glance whether a degradation in success rate is a real SLA issue or a data
quality artifact from a bad ingestion run.

**Open Tickets** — currently unresolved events by borough. Proxy for active
pipeline backlog — useful for capacity planning conversations.

---

## Sample output

**Pipeline SLA Overview:**

![Overview](screenshots/overview.png)

**Latency Trends:**

![Latency](screenshots/latency_trends.png)

**Data Quality:**

![Quality](screenshots/data_quality.png)

---

## Design decisions

**SLA computed at ingestion, not query time**
Computing breach flags on every dashboard query would be expensive at scale.
Computing once during ingestion and storing as a boolean means dashboard queries
just filter on a column — no recalculation needed.

**Chunked inserts (5,000 rows per batch)**
Loading 100k rows in one INSERT risks OOM on the pandas side and locks the table
longer than necessary. Chunking keeps memory flat and lets us log progress.

**ON CONFLICT DO NOTHING**
Re-running the pipeline on the same dataset is safe by design. No duplicate
records, no errors, just idempotent ingestion.

**Per-agency SLA thresholds**
A global 72-hour SLA threshold would make DSNY look catastrophically bad
(24h target) and DOT look fine (168h target) even when the inverse is true.
Thresholds are based on NYC's published agency response time contracts.

**Quality gates ingestion**
The pipeline checks data quality before writing anything. If duplicates or
null agencies are detected, the run aborts with a clear message rather than
letting bad data propagate into the dashboard silently.

---

## What's not in here

- **FastAPI layer** — the dashboard queries PostgreSQL directly. A production
  version would sit a REST API between the dashboard and the database so
  multiple consumers can query the same data without direct DB access.
- **Streaming ingestion** — currently batch. A production version would use
  Kafka or Kinesis to ingest events in real time rather than CSV dumps.
- **Alerting** — the quality check results are stored but nothing fires a
  notification when a batch fails. PagerDuty or Slack webhook integration
  would be the next step.

---

## Dependencies

| Package        | Why                                               |
|----------------|---------------------------------------------------|
| pandas         | Ingestion, cleaning, feature computation          |
| sqlalchemy     | PostgreSQL connection, query helpers              |
| psycopg2       | PostgreSQL driver                                 |
| fastapi        | REST API layer (wired up for future use)          |
| streamlit      | Monitoring dashboard                              |
| plotly         | Interactive charts in Streamlit                   |
| python-dotenv  | Load DATABASE_URL from .env                       |