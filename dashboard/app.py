"""
dashboard/app.py
----------------
Streamlit monitoring dashboard for the Data Reliability & SLA Platform.

Pages:
  1. Overview        — key metrics, SLA breach rate by agency
  2. Latency Trends  — weekly resolution time trend per agency
  3. Success Rate    — daily on-time resolution rate
  4. Data Quality    — quality check history, completeness over time
  5. Open Tickets    — currently open tickets by borough

Run:
  streamlit run dashboard/app.py
"""

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.append(str(Path(__file__).resolve().parents[1]))
from database.models import (
    get_engine,
    query_latency_trend,
    query_open_tickets_by_borough,
    query_quality_history,
    query_sla_summary,
    query_success_rate,
)

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title  = "SLA Monitoring Platform",
    page_icon   = "📊",
    layout      = "wide",
    initial_sidebar_state = "expanded",
)

# ---------------------------------------------------------------------------
# Database connection (cached so it doesn't reconnect on every interaction)
# ---------------------------------------------------------------------------
@st.cache_resource
def get_db_engine():
    return get_engine()


@st.cache_data(ttl=300)   # refresh every 5 minutes
def load_sla_summary():
    return pd.DataFrame(query_sla_summary(get_db_engine()))

@st.cache_data(ttl=300)
def load_latency_trend(agency=None):
    return pd.DataFrame(query_latency_trend(get_db_engine(), agency))

@st.cache_data(ttl=300)
def load_success_rate():
    return pd.DataFrame(query_success_rate(get_db_engine()))

@st.cache_data(ttl=300)
def load_quality_history():
    return pd.DataFrame(query_quality_history(get_db_engine(), limit=30))

@st.cache_data(ttl=300)
def load_open_tickets():
    return pd.DataFrame(query_open_tickets_by_borough(get_db_engine()))


# ---------------------------------------------------------------------------
# Sidebar
# ---------------------------------------------------------------------------
st.sidebar.title("📊 SLA Monitor")
st.sidebar.markdown("NYC 311 Service Requests — reframed as pipeline events")
st.sidebar.divider()

page = st.sidebar.radio(
    "Navigate",
    ["Overview", "Latency Trends", "Success Rate", "Data Quality", "Open Tickets"],
)

st.sidebar.divider()
if st.sidebar.button("🔄 Refresh data"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.caption("Data refreshes automatically every 5 minutes")


# ---------------------------------------------------------------------------
# Helper: empty state
# ---------------------------------------------------------------------------
def _no_data(msg="No data available. Run the ingestion pipeline first."):
    st.warning(msg)
    st.stop()


# ---------------------------------------------------------------------------
# Page 1 — Overview
# ---------------------------------------------------------------------------
if page == "Overview":
    st.title("Pipeline SLA Overview")
    st.caption("SLA breach rates and resolution performance by agency (pipeline owner)")

    df = load_sla_summary()
    if df.empty:
        _no_data()

    # ── top metrics ──
    col1, col2, col3, col4 = st.columns(4)
    total_closed   = df["total_closed"].sum()
    total_breached = df["breached"].sum()
    overall_breach = round(total_breached / total_closed * 100, 1) if total_closed else 0
    avg_resolution = round(df["avg_resolution_hours"].mean(), 1)

    col1.metric("Total Closed Tickets",  f"{total_closed:,}")
    col2.metric("SLA Breaches",          f"{total_breached:,}")
    col3.metric("Overall Breach Rate",   f"{overall_breach}%")
    col4.metric("Avg Resolution (hrs)",  f"{avg_resolution}h")

    st.divider()

    # ── breach rate by agency bar chart ──
    st.subheader("SLA Breach Rate by Agency")
    fig = px.bar(
        df.sort_values("breach_rate_pct", ascending=False),
        x="agency",
        y="breach_rate_pct",
        color="breach_rate_pct",
        color_continuous_scale="RdYlGn_r",
        labels={"breach_rate_pct": "Breach Rate (%)", "agency": "Agency"},
        text="breach_rate_pct",
    )
    fig.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
    fig.update_layout(coloraxis_showscale=False, height=400)
    st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # ── detailed table ──
    st.subheader("Agency Detail")
    display = df[["agency", "agency_name", "total_closed",
                  "breached", "breach_rate_pct", "avg_resolution_hours"]].copy()
    display.columns = ["Agency", "Agency Name", "Closed Tickets",
                       "Breaches", "Breach Rate (%)", "Avg Resolution (hrs)"]

    st.dataframe(
        display.sort_values("Breach Rate (%)", ascending=False),
        use_container_width=True,
        hide_index=True,
    )


# ---------------------------------------------------------------------------
# Page 2 — Latency Trends
# ---------------------------------------------------------------------------
elif page == "Latency Trends":
    st.title("Resolution Latency Trends")
    st.caption("Weekly average resolution time — spikes indicate pipeline slowdowns or volume surges")

    df_summary = load_sla_summary()
    if df_summary.empty:
        _no_data()

    agencies    = ["All"] + sorted(df_summary["agency"].tolist())
    selected    = st.selectbox("Filter by agency", agencies)
    agency_val  = None if selected == "All" else selected

    df = load_latency_trend(agency_val)
    if df.empty:
        _no_data("No closed tickets found for this agency.")

    df["week"] = pd.to_datetime(df["week"])

    fig = px.line(
        df,
        x="week",
        y="avg_resolution_hours",
        color="agency" if agency_val is None else None,
        markers=True,
        labels={
            "avg_resolution_hours": "Avg Resolution (hrs)",
            "week": "Week",
            "agency": "Agency",
        },
        title=f"Weekly Avg Resolution Time — {selected}",
    )
    fig.update_layout(height=450)
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("Weekly ticket volume")
    fig2 = px.bar(
        df,
        x="week",
        y="ticket_count",
        color="agency" if agency_val is None else None,
        labels={"ticket_count": "Tickets Closed", "week": "Week"},
    )
    fig2.update_layout(height=300)
    st.plotly_chart(fig2, use_container_width=True)


# ---------------------------------------------------------------------------
# Page 3 — Success Rate
# ---------------------------------------------------------------------------
elif page == "Success Rate":
    st.title("Daily Resolution Success Rate")
    st.caption("% of tickets resolved on time per day — drops indicate SLA degradation events")

    df = load_success_rate()
    if df.empty:
        _no_data()

    df["day"] = pd.to_datetime(df["day"])

    # rolling 7-day average to smooth noise
    df = df.sort_values("day")
    df["rolling_7d"] = df["success_rate_pct"].rolling(7, min_periods=1).mean()

    col1, col2 = st.columns(2)
    col1.metric("Overall Success Rate",
                f"{df['success_rate_pct'].mean():.1f}%")
    col2.metric("Last 7 Days",
                f"{df.tail(7)['success_rate_pct'].mean():.1f}%")

    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=df["day"], y=df["success_rate_pct"],
        mode="lines", name="Daily", opacity=0.4,
        line=dict(color="#4C9BE8"),
    ))
    fig.add_trace(go.Scatter(
        x=df["day"], y=df["rolling_7d"],
        mode="lines", name="7-day rolling avg",
        line=dict(color="#E84C4C", width=2),
    ))
    fig.add_hline(y=90, line_dash="dash", line_color="green",
                  annotation_text="90% SLA target")
    fig.update_layout(
        height=450,
        xaxis_title="Date",
        yaxis_title="Success Rate (%)",
        yaxis_range=[0, 105],
    )
    st.plotly_chart(fig, use_container_width=True)


# ---------------------------------------------------------------------------
# Page 4 — Data Quality
# ---------------------------------------------------------------------------
elif page == "Data Quality":
    st.title("Data Quality Check History")
    st.caption("Results of automated validation checks run at each ingestion batch")

    df = load_quality_history()
    if df.empty:
        _no_data("No quality checks found. Run the ingestion pipeline first.")

    df["checked_at"] = pd.to_datetime(df["checked_at"])

    # ── pass/fail summary ──
    col1, col2, col3 = st.columns(3)
    passed = df["pass"].sum()
    col1.metric("Batches Run",    len(df))
    col2.metric("Passed",         int(passed))
    col3.metric("Failed",         int(len(df) - passed))

    st.divider()

    # ── completeness over time ──
    st.subheader("Dataset Completeness Over Time")
    fig = px.line(
        df.sort_values("checked_at"),
        x="checked_at",
        y="completeness_pct",
        markers=True,
        labels={"completeness_pct": "Completeness (%)", "checked_at": "Batch Time"},
    )
    fig.add_hline(y=95, line_dash="dash", line_color="orange",
                  annotation_text="95% completeness threshold")
    fig.update_layout(height=350, yaxis_range=[0, 105])
    st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # ── validation breakdown ──
    st.subheader("Validation Breakdown")
    latest = df.iloc[0]
    metrics = {
        "Total Records":    latest["total_records"],
        "Null Closed Date": latest["null_closed_date"],
        "Null Agency":      latest["null_agency"],
        "Duplicate Keys":   latest["duplicate_keys"],
        "Late Arriving":    latest["late_arriving"],
        "Missing Due Date": latest["missing_due_date"],
    }
    m_cols = st.columns(len(metrics))
    for col, (label, val) in zip(m_cols, metrics.items()):
        col.metric(label, f"{int(val):,}")

    st.divider()

    # ── raw batch log ──
    st.subheader("Recent Batch Log")
    display = df[["batch_id", "checked_at", "total_records", "completeness_pct",
                  "duplicate_keys", "late_arriving", "pass", "failure_reason"]].copy()
    display["pass"] = display["pass"].map({True: "✓ Pass", False: "✗ Fail"})
    st.dataframe(display, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# Page 5 — Open Tickets
# ---------------------------------------------------------------------------
elif page == "Open Tickets":
    st.title("Open Tickets by Borough")
    st.caption("Currently unresolved service requests — proxy for active pipeline backlog")

    df = load_open_tickets()
    if df.empty:
        _no_data("No open tickets found.")

    col1, col2 = st.columns([1, 1])

    with col1:
        fig = px.pie(
            df,
            names="borough",
            values="open_tickets",
            title="Distribution by Borough",
            hole=0.4,
        )
        fig.update_layout(height=400)
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        fig2 = px.bar(
            df.sort_values("open_tickets", ascending=True),
            x="open_tickets",
            y="borough",
            orientation="h",
            title="Open Ticket Count",
            labels={"open_tickets": "Open Tickets", "borough": "Borough"},
            color="open_tickets",
            color_continuous_scale="Blues",
        )
        fig2.update_layout(height=400, coloraxis_showscale=False)
        st.plotly_chart(fig2, use_container_width=True)

    st.subheader("Detail")
    st.dataframe(
        df.sort_values("open_tickets", ascending=False),
        use_container_width=True,
        hide_index=True,
    )