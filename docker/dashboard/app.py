"""REES46 business dashboard: the three business questions, data quality, performance
and the live stream. Reads only SQL Server (gold / ops / stream). Credentials come
from environment variables (set from .env by docker compose)."""
import os

import altair as alt
import pandas as pd
import pymssql
import streamlit as st

st.set_page_config(page_title="REES46 dashboard", layout="wide")

CART_NOTE = ("Cart events are incomplete in the source (for example apparel: 13 carts vs 2,014 "
             "purchases in October). Funnel rates therefore use views -> purchases; cart numbers "
             "are shown for information only. See docs/data.md, Known data issues.")


def query(sql: str) -> pd.DataFrame:
    with pymssql.connect(server=os.environ["DW_HOST"], port=os.environ.get("DW_PORT", "1433"),
                         user=os.environ["DW_USER"], password=os.environ["DW_PASSWORD"],
                         database=os.environ["DW_DATABASE"], login_timeout=10) as conn:
        return pd.read_sql(sql, conn)


@st.cache_data(ttl=600, show_spinner="Reading the warehouse...")
def cached(sql: str) -> pd.DataFrame:
    return query(sql)


def money(x) -> str:
    return f"${x:,.0f}"


st.title("REES46 eCommerce: October 2019 (25% user sample)")
st.caption("Source: SQL Server gold star schema built by dbt. Times are UTC.")

try:
    kpi = cached("""
        SELECT SUM(views) views, SUM(carts) carts, SUM(purchases) purchases,
               SUM(revenue_usd) revenue_usd, SUM(revenue_eur) revenue_eur,
               (SELECT COUNT(*) FROM gold.dim_user) users,
               (SELECT COUNT(*) FROM gold.fct_sessions) sessions,
               (SELECT COUNT(*) FROM gold.dim_date) days
        FROM gold.agg_daily_product""").iloc[0]
except Exception as exc:  # the dashboard is usable only after the pipeline has run
    st.error(f"Cannot read the warehouse yet: {exc}")
    st.stop()

c = st.columns(6)
c[0].metric("Events", f"{int(kpi.views + kpi.carts + kpi.purchases):,}")
c[1].metric("Users", f"{int(kpi.users):,}")
c[2].metric("Sessions", f"{int(kpi.sessions):,}")
c[3].metric("Purchases", f"{int(kpi.purchases):,}")
c[4].metric("Revenue", f"${kpi.revenue_usd / 1e6:,.1f} M")
c[4].caption(f"€{kpi.revenue_eur / 1e6:,.1f} M at the daily ECB rate")
c[5].metric("View -> purchase", f"{kpi.purchases / kpi.views:.2%}")

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "1. Funnel", "2. Revenue drivers", "3. Timing and missed demand",
    "Data quality and performance", "Live stream"])

# ------------------------------------------------------------------ 1. funnel
with tab1:
    st.subheader("Where do shoppers drop out?")
    s = cached("""SELECT COUNT(*) sessions,
                         SUM(CASE WHEN views > 0 THEN 1 ELSE 0 END) with_view,
                         SUM(reached_cart) with_cart, SUM(converted) converted
                  FROM gold.fct_sessions""").iloc[0]
    left, right = st.columns([1, 2])
    with left:
        funnel = pd.DataFrame({"step": ["1 sessions", "2 with a view", "3 with a cart*", "4 with a purchase"],
                               "sessions": [s.sessions, s.with_view, s.with_cart, s.converted]})
        st.altair_chart(alt.Chart(funnel).mark_bar().encode(
            x=alt.X("sessions:Q", title="sessions"), y=alt.Y("step:N", sort=None, title=None),
            tooltip=["step", alt.Tooltip("sessions:Q", format=",")]), width="stretch")
        st.metric("Sessions that end in a purchase", f"{s.converted / s.sessions:.2%}")
        st.caption("Note (*): " + CART_NOTE)
    with right:
        cat = cached("""SELECT category_l1, SUM(views) views, SUM(carts) carts, SUM(purchases) purchases,
                               SUM(revenue_usd) revenue_usd
                        FROM gold.agg_daily_category_funnel GROUP BY category_l1""")
        cat["view_to_purchase"] = cat.purchases / cat.views
        cat["carts_less_than_purchases"] = cat.carts < cat.purchases
        st.altair_chart(alt.Chart(cat).mark_bar().encode(
            x=alt.X("view_to_purchase:Q", axis=alt.Axis(format="%"), title="views -> purchases"),
            y=alt.Y("category_l1:N", sort="-x", title="category"),
            tooltip=["category_l1", alt.Tooltip("view_to_purchase:Q", format=".2%"),
                     alt.Tooltip("views:Q", format=","), alt.Tooltip("purchases:Q", format=",")]),
            width="stretch")
        st.dataframe(cat.sort_values("view_to_purchase", ascending=False), hide_index=True,
                     column_config={"view_to_purchase": st.column_config.NumberColumn(format="%.4f")})
        st.caption("carts_less_than_purchases = True marks categories where the cart data is clearly incomplete.")

# ------------------------------------------------------------------ 2. revenue drivers
with tab2:
    st.subheader("Which categories and brands bring the revenue?")
    a, b = st.columns(2)
    with a:
        top_cat = cached("""SELECT TOP 10 p.category_l1 + ' / ' + p.category_l2 category, SUM(a.revenue_usd) revenue_usd
                            FROM gold.agg_daily_product a JOIN gold.dim_product p ON p.product_id = a.product_id
                            GROUP BY p.category_l1, p.category_l2 ORDER BY revenue_usd DESC""")
        st.altair_chart(alt.Chart(top_cat).mark_bar().encode(
            x=alt.X("revenue_usd:Q", title="revenue (USD)"), y=alt.Y("category:N", sort="-x", title=None),
            tooltip=["category", alt.Tooltip("revenue_usd:Q", format="$,.0f")]).properties(title="Top 10 categories"),
            width="stretch")
    with b:
        top_brand = cached("""SELECT TOP 10 p.brand, SUM(a.revenue_usd) revenue_usd, SUM(a.purchases) purchases
                              FROM gold.agg_daily_product a JOIN gold.dim_product p ON p.product_id = a.product_id
                              WHERE p.brand <> 'unknown'
                              GROUP BY p.brand ORDER BY revenue_usd DESC""")
        st.altair_chart(alt.Chart(top_brand).mark_bar().encode(
            x=alt.X("revenue_usd:Q", title="revenue (USD)"), y=alt.Y("brand:N", sort="-x", title=None),
            tooltip=["brand", alt.Tooltip("revenue_usd:Q", format="$,.0f"), "purchases"]).properties(title="Top 10 brands"),
            width="stretch")
    daily = cached("""SELECT d.full_date, SUM(a.revenue_usd) revenue_usd, SUM(a.purchases) purchases
                      FROM gold.agg_daily_product a JOIN gold.dim_date d ON d.date_key = a.date_key
                      GROUP BY d.full_date ORDER BY d.full_date""")
    st.altair_chart(alt.Chart(daily).mark_line(point=True).encode(
        x=alt.X("full_date:T", title="day"), y=alt.Y("revenue_usd:Q", title="revenue (USD)"),
        tooltip=["full_date:T", alt.Tooltip("revenue_usd:Q", format="$,.0f"), "purchases"]).properties(
        title="Revenue per day"), width="stretch")

# ------------------------------------------------------------------ 3. timing and missed demand
with tab3:
    st.subheader("When do people buy, and what do they look at but not buy?")
    hours = cached("""SELECT d.day_of_week, LEFT(d.day_name, 3) day, h.event_hour, SUM(h.events) purchases
                      FROM gold.agg_hourly_activity h JOIN gold.dim_date d ON d.date_key = h.date_key
                      WHERE h.event_type = 'purchase'
                      GROUP BY d.day_of_week, LEFT(d.day_name, 3), h.event_hour""")
    order = hours.sort_values("day_of_week")["day"].unique().tolist()
    st.altair_chart(alt.Chart(hours).mark_rect().encode(
        x=alt.X("event_hour:O", title="hour of day (UTC)"), y=alt.Y("day:N", sort=order, title=None),
        color=alt.Color("purchases:Q", scale=alt.Scale(scheme="blues")),
        tooltip=["day", "event_hour", alt.Tooltip("purchases:Q", format=",")]).properties(
        title="Purchases by weekday and hour"), width="stretch")
    min_views = st.slider("Only products with at least this many views", 100, 5000, 500, step=100)
    missed = cached(f"""SELECT TOP 20 p.product_id, p.category_code, p.brand, p.latest_price_usd,
                               SUM(a.views) views, SUM(a.purchases) purchases,
                               CAST(SUM(a.purchases) * 1.0 / NULLIF(SUM(a.views), 0) AS DECIMAL(9,4)) view_to_purchase
                        FROM gold.agg_daily_product a JOIN gold.dim_product p ON p.product_id = a.product_id
                        GROUP BY p.product_id, p.category_code, p.brand, p.latest_price_usd
                        HAVING SUM(a.views) >= {int(min_views)}
                        ORDER BY view_to_purchase ASC, views DESC""")
    st.markdown("**Missed demand:** much-viewed products that are rarely bought "
                "(candidates for price, stock or product-page checks).")
    st.dataframe(missed, hide_index=True)

# ------------------------------------------------------------------ quality and performance
with tab4:
    q = cached("""SELECT SUM(raw_rows) raw_rows, SUM(silver_rows) silver_rows, SUM(rejected_rows) rejected,
                         SUM(duplicate_rows) duplicates, SUM(tests_pass) tests_pass, SUM(tests_fail) tests_fail,
                         COUNT(*) runs FROM ops.v_daily_quality WHERE run_id LIKE 'scheduled__%'""").iloc[0]
    c = st.columns(5)
    c[0].metric("Raw rows", f"{int(q.raw_rows or 0):,}")
    c[1].metric("Clean rows (silver)", f"{int(q.silver_rows or 0):,}")
    c[2].metric("Duplicates removed", f"{int(q.duplicates or 0):,}")
    c[3].metric("Rejected (quarantine)", f"{int(q.rejected or 0):,}")
    c[4].metric("dbt tests passed / failed", f"{int(q.tests_pass or 0):,} / {int(q.tests_fail or 0)}")
    perf = cached("SELECT label, task_id, runs, avg_sec, max_sec FROM ops.v_perf_by_task")
    if len(perf):
        perf = perf[perf.task_id.isin(["dbt_build", "__whole_run__", "raw_to_silver", "silver_to_warehouse"])]
        st.altair_chart(alt.Chart(perf).mark_bar().encode(
            x=alt.X("avg_sec:Q", title="average seconds per daily run"),
            y=alt.Y("label:N", title=None), color="label:N", row=alt.Row("task_id:N", title=None),
            tooltip=["task_id", "label", "avg_sec", "max_sec", "runs"]).properties(
            title="Performance before / after incremental gold", height=40), width="content")
    st.markdown("**Per day** (from `ops.v_daily_quality`)")
    st.dataframe(cached("SELECT * FROM ops.v_daily_quality WHERE run_id LIKE 'scheduled__%' ORDER BY run_id"),
                 hide_index=True)

# ------------------------------------------------------------------ live stream
with tab5:
    @st.fragment(run_every=10)
    def live():
        try:
            m = query("""SELECT window_start, event_type, events, revenue_usd FROM stream.event_metrics_minute
                         WHERE window_start >= DATEADD(minute, -30, SYSUTCDATETIME())""")
            h = query("""SELECT TOP 1 processed_at, rows_in, avg_latency_sec FROM ops.stream_batches
                         ORDER BY processed_at DESC""")
        except Exception as exc:
            st.info(f"No stream data yet ({exc}).")
            return
        if h.empty:
            st.info("The streaming job has not processed anything yet. Run scripts/day6.ps1 or start "
                    "stream-processor and the producer.")
            return
        c = st.columns(3)
        c[0].metric("Last batch (UTC)", str(h.processed_at[0])[:19])
        c[1].metric("Rows in last batch", int(h.rows_in[0]))
        c[2].metric("Kafka -> SQL Server latency", f"{h.avg_latency_sec[0]} s")
        if m.empty:
            st.info("No events in the last 30 minutes.")
        else:
            st.altair_chart(alt.Chart(m).mark_line(point=True).encode(
                x=alt.X("window_start:T", title="minute (UTC)"), y=alt.Y("events:Q"), color="event_type:N",
                tooltip=["window_start:T", "event_type", "events", "revenue_usd"]).properties(
                title="Live events per minute (last 30 minutes, refreshes every 10 s)"), width="stretch")
    live()
