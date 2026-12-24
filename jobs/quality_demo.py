"""Rows for the quality demo (rees46_quality_demo DAG): good rows, one row per
broken silver rule, exact duplicates and an unknown new column (coupon_code)."""
import csv
import io

DEMO_DATE = "2099-12-31"
GOOD = {
    "event_time": f"{DEMO_DATE} 10:00:00 UTC", "event_type": "view", "product_id": "1004856",
    "category_id": "2053013555631882655", "category_code": "electronics.smartphone",
    "brand": "samsung", "price": "130.76", "user_id": "541312140",
    "user_session": "72d76fde-8bb3-4e00-8c23-a032dfed738c", "coupon_code": "",
}
# (what is wrong, changes to a good row). The silver job must reject each one with this reason.
BAD_ROWS = [
    ("bad_event_time", {"event_time": "31/12/2099 10:00"}),
    ("wrong_day", {"event_time": "2099-12-30 23:59:59 UTC"}),
    ("bad_event_type", {"event_type": "click"}),
    ("missing_product_id", {"product_id": ""}),
    ("missing_user_id", {"user_id": "abc"}),
    ("missing_price", {"price": ""}),
    ("negative_price", {"price": "-5.00"}),
    ("zero_price_purchase", {"event_type": "purchase", "price": "0"}),
]
GOOD_ROWS = 20
DUPLICATES = 3


def demo_csv() -> bytes:
    columns = list(GOOD)  # the last column, coupon_code, is new: schema evolution
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=columns)
    writer.writeheader()
    for i in range(GOOD_ROWS):
        row = dict(GOOD, event_time=f"{DEMO_DATE} 10:{i:02d}:00 UTC", user_id=str(541312140 + i),
                   coupon_code="XMAS10" if i % 4 == 0 else "")
        writer.writerow(row)
    for _ in range(DUPLICATES):                      # exact copies of the first good row
        writer.writerow(dict(GOOD, event_time=f"{DEMO_DATE} 10:00:00 UTC", coupon_code="XMAS10"))
    for _, changes in BAD_ROWS:
        writer.writerow(dict(GOOD, **changes))
    return out.getvalue().encode()
