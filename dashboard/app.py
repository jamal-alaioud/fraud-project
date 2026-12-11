"""
Step 7 - Live dashboard (Streamlit).

Reads the tables that Spark fills in PostgreSQL and shows them as KPI cards,
charts and tables. The data part refreshes itself every few seconds, so you
can watch the stream arrive.

Open it at http://localhost:8501
"""

import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

# ---------------- Connection to PostgreSQL ----------------
PG_URL = (
    f"postgresql+psycopg2://{os.getenv('PG_USER', 'fraud')}:{os.getenv('PG_PASSWORD', 'fraud')}"
    f"@{os.getenv('PG_HOST', 'postgres')}:{os.getenv('PG_PORT', '5432')}/{os.getenv('PG_DB', 'fraud')}"
)
REFRESH_SECONDS = 5
MINUTES_SHOWN = 30          # charts show the last 30 minutes of stream


@st.cache_resource
def get_engine():
    """One shared connection pool for the whole app (created once)."""
    return create_engine(PG_URL, pool_pre_ping=True)


def query(sql: str) -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn)


# ---------------- The SQL behind each part of the page ----------------
SQL_TOTALS = """
    SELECT count(*)                          AS transactions,
           coalesce(sum(amt), 0)             AS amount,
           coalesce(sum(is_fraud), 0)        AS frauds,
           count(*) FILTER (WHERE event_time > now() - interval '1 minute') AS last_minute
    FROM transactions_clean
"""

SQL_AMOUNT_PER_MINUTE = f"""
    SELECT window_start, sum(total_amount) AS amount, sum(tx_count) AS transactions
    FROM kpi_category_minute
    WHERE window_start > now() - interval '{MINUTES_SHOWN} minutes'
    GROUP BY window_start ORDER BY window_start
"""

SQL_BY_CATEGORY = f"""
    SELECT category, sum(total_amount) AS amount, sum(tx_count) AS transactions,
           sum(fraud_count) AS frauds
    FROM kpi_category_minute
    WHERE window_start > now() - interval '{MINUTES_SHOWN} minutes'
    GROUP BY category ORDER BY amount DESC
"""

SQL_BY_STATE = f"""
    SELECT state, sum(tx_count) AS transactions, round(sum(total_amount), 2) AS amount,
           sum(fraud_count) AS frauds
    FROM kpi_state_minute
    WHERE window_start > now() - interval '{MINUTES_SHOWN} minutes'
    GROUP BY state ORDER BY transactions DESC LIMIT 10
"""

SQL_LATEST = """
    SELECT event_time, category, amt, state, city, age, distance_km, is_fraud
    FROM transactions_clean ORDER BY event_time DESC LIMIT 15
"""

SQL_MODEL_STATS = """
    SELECT count(*)                         AS scored,
           coalesce(sum(predicted), 0)      AS alerts,
           coalesce(sum(predicted * actual), 0) AS correct_alerts,
           coalesce(sum(actual), 0)         AS real_frauds
    FROM fraud_predictions
"""

SQL_ALERTS = """
    SELECT event_time, trans_num, category, state, amt,
           round(fraud_probability::numeric, 3) AS probability, actual
    FROM fraud_predictions WHERE predicted = 1
    ORDER BY event_time DESC LIMIT 15
"""


# ---------------- Page layout ----------------
st.set_page_config(page_title="Fraud detection - live", layout="wide")
st.title("Credit card transactions - live monitoring")
st.caption(f"Kafka -> Spark -> PostgreSQL. Refreshes every {REFRESH_SECONDS} s. "
           f"Charts show the last {MINUTES_SHOWN} minutes of the stream.")


@st.fragment(run_every=REFRESH_SECONDS)
def live_section():
    """Everything in here re-runs every few seconds (the rest of the page does not)."""
    try:
        totals = query(SQL_TOTALS).iloc[0]
    except Exception as exc:
        st.error(f"Can't reach PostgreSQL yet: {exc}")
        return

    # 1. KPI cards
    c1, c2, c3, c4 = st.columns(4)
    tx = int(totals["transactions"])
    frauds = int(totals["frauds"])
    c1.metric("Transactions processed", f"{tx:,}")
    c2.metric("Total amount", f"${float(totals['amount']):,.0f}")
    c3.metric("Real frauds in stream", f"{frauds:,}",
              f"{(frauds / tx * 100 if tx else 0):.2f}% of transactions", delta_color="off")
    c4.metric("Arrived in the last minute", f"{int(totals['last_minute']):,}")

    if tx == 0:
        st.info("No data yet: start the Spark job and the producer.")
        return

    # 2. Amount per minute
    st.subheader("Amount per minute")
    per_minute = query(SQL_AMOUNT_PER_MINUTE)
    if not per_minute.empty:
        st.line_chart(per_minute.set_index("window_start")["amount"], height=260)

    # 3. By category and by state, side by side
    left, right = st.columns(2)
    with left:
        st.subheader("Amount by category")
        by_cat = query(SQL_BY_CATEGORY)
        if not by_cat.empty:
            st.bar_chart(by_cat.set_index("category")["amount"], height=320, horizontal=True)
    with right:
        st.subheader("Top 10 states")
        st.dataframe(query(SQL_BY_STATE), hide_index=True, use_container_width=True)

    # 4. Latest transactions
    st.subheader("Latest transactions")
    st.dataframe(query(SQL_LATEST), hide_index=True, use_container_width=True)

    # 5. Model alerts (step 9): the ML model scores every live transaction
    st.subheader("Fraud alerts from the model (live)")
    stats = query(SQL_MODEL_STATS).iloc[0]
    scored, alerts_n = int(stats["scored"]), int(stats["alerts"])
    correct, real = int(stats["correct_alerts"]), int(stats["real_frauds"])
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Transactions scored", f"{scored:,}")
    m2.metric("Alerts raised", f"{alerts_n:,}")
    m3.metric("Real frauds caught", f"{correct:,} / {real:,}",
              f"recall {correct / real:.0%}" if real else None, delta_color="off")
    m4.metric("Alerts that were real fraud", f"{correct / alerts_n:.0%}" if alerts_n else "-",
              "precision", delta_color="off")

    alerts = query(SQL_ALERTS)
    if alerts.empty:
        st.caption("No alerts yet. They appear once the Spark job runs with the saved model (step 9).")
    else:
        alerts["really fraud?"] = alerts["actual"].map({1: "yes", 0: "no (false alarm)"})
        st.dataframe(alerts.drop(columns=["actual"]), hide_index=True, use_container_width=True)


live_section()
