"""Check for scripts/day7.ps1 (run inside the airflow-scheduler container).

  python -m jobs.bi_check

Counts the rows of every bi.* view (what Power BI imports) and of the two new
gold tables. Every one must have rows. Prints RESULT=PASS or RESULT=FAIL and
exits 0 or 1.
"""
import sys

from jobs.common import warehouse

OBJECTS = [
    "gold.agg_daily_product", "gold.agg_hourly_activity",
    "bi.v_kpi", "bi.v_session_funnel", "bi.v_category_funnel", "bi.v_category_revenue",
    "bi.v_brand_revenue", "bi.v_daily_revenue", "bi.v_hourly_purchases", "bi.v_missed_demand",
    "bi.v_quality", "bi.v_performance",
]


def main() -> int:
    empty = []
    with warehouse.connect() as conn:
        cur = conn.cursor()
        for name in OBJECTS:
            try:
                rows = int(cur.execute(f"SELECT COUNT_BIG(*) FROM {name}").fetchone()[0])
            except Exception as exc:  # missing view, permission, ...
                print(f"  {name:28} ERROR {str(exc)[:120]}")
                empty.append(name)
                continue
            print(f"  {name:28} {rows:>12,} rows")
            if rows == 0:
                empty.append(name)
        kpi = cur.execute("SELECT events, purchases, revenue_usd, view_to_purchase FROM bi.v_kpi").fetchone()
        if kpi:
            print(f"Headline: {kpi[0]:,} events, {kpi[1]:,} purchases, "
                  f"${float(kpi[2]):,.0f} revenue, view to purchase {float(kpi[3]):.2%}")
    if empty:
        print("Empty or missing: " + ", ".join(empty))
        print("RESULT=FAIL")
        return 1
    print("RESULT=PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
