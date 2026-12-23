"""Unit tests for the silver transformations (local Spark, no cluster needed)."""
import pytest

from jobs.silver import transformations as T

HEADER = T.EXPECTED_COLUMNS
DAY = "2019-10-01"


def raw_row(**overrides):
    row = {
        "event_time": "2019-10-01 10:00:00 UTC", "event_type": "view", "product_id": "100",
        "category_id": "2053013555631882655", "category_code": "electronics.smartphone",
        "brand": "Samsung", "price": "199.999", "user_id": "5", "user_session": " s1 ",
    }
    row.update(overrides)
    return row


def make_df(spark, rows, columns=HEADER):
    return spark.createDataFrame([tuple(r.get(c) for c in columns) for r in rows],
                                 ", ".join(f"{c} string" for c in columns))


def silver(spark, rows):
    df, _ = T.align_schema(make_df(spark, rows))
    return T.standardize(df)


# ------------------------------------------------------------ schema evolution
def test_align_schema_adds_missing_and_packs_new_columns(spark):
    cols = [c for c in HEADER if c != "brand"] + ["Discount_Pct"]
    row = raw_row(Discount_Pct="10")
    row["discount_pct"] = "10"
    df = make_df(spark, [row], cols)
    aligned, report = T.align_schema(df)
    assert report == {"missing_columns": ["brand"], "new_columns": ["discount_pct"]}
    assert aligned.columns == HEADER + ["_extra"]
    out = aligned.first()
    assert out["brand"] is None
    assert out["_extra"] == '{"discount_pct":"10"}'


def test_align_schema_no_change(spark):
    aligned, report = T.align_schema(make_df(spark, [raw_row()]))
    assert report == {"missing_columns": [], "new_columns": []}
    assert aligned.first()["_extra"] is None


# ------------------------------------------------------------ standardize
def test_standardize_types_and_defaults(spark):
    out = silver(spark, [raw_row(brand=" ", category_code=None, event_type=" VIEW ")]).first()
    assert str(out["event_ts"]) == "2019-10-01 10:00:00"
    assert out["event_type"] == "view"
    assert out["price"] == 200.0
    assert out["product_id"] == 100 and out["user_id"] == 5
    assert out["brand"] == "unknown"
    assert (out["category_code"], out["category_l1"], out["category_l2"], out["category_l3"]) == \
        ("unknown", "unknown", "unknown", "unknown")
    assert out["user_session"] == "s1"


def test_standardize_splits_category(spark):
    out = silver(spark, [raw_row(category_code="appliances.kitchen.washer")]).first()
    assert (out["category_l1"], out["category_l2"], out["category_l3"]) == ("appliances", "kitchen", "washer")


# ------------------------------------------------------------ quality rules
@pytest.mark.parametrize("overrides, reason", [
    ({"event_time": "not a date"}, "bad_event_time"),
    ({"event_time": "2019-10-02 00:00:01 UTC"}, "wrong_day"),
    ({"event_type": "click"}, "bad_event_type"),
    ({"product_id": "abc"}, "missing_product_id"),
    ({"user_id": None}, "missing_user_id"),
    ({"price": ""}, "missing_price"),
    ({"price": "-1"}, "negative_price"),
    ({"event_type": "purchase", "price": "0"}, "zero_price_purchase"),
])
def test_rejection_reasons(spark, overrides, reason):
    valid, rejected = T.split_valid_rejected(silver(spark, [raw_row(**overrides)]), DAY)
    assert valid.count() == 0
    assert rejected.first()["reject_reason"] == reason


def test_valid_row_passes_and_zero_price_view_is_ok(spark):
    valid, rejected = T.split_valid_rejected(silver(spark, [raw_row(price="0")]), DAY)
    assert (valid.count(), rejected.count()) == (1, 0)


def test_drop_duplicates(spark):
    rows = [raw_row(), raw_row(), raw_row(event_type="cart")]
    assert T.drop_duplicates(silver(spark, rows)).count() == 2


def test_silver_columns(spark):
    out = T.silver_columns(silver(spark, [raw_row()]))
    assert "event_time" not in out.columns and "category_l1" in out.columns


# ------------------------------------------------------------ exchange rates
def test_parse_fx_list_shape():
    record = {"requested_date": "2019-10-05", "base": "USD", "response": [
        {"date": "2019-10-04", "base": "USD", "quote": "EUR", "rate": 0.91},
        {"date": "2019-10-04", "base": "USD", "quote": "GBP", "rate": 0.81},
    ]}
    rows = T.parse_fx_record(record)
    assert [(r["quote"], r["rate"], r["effective_date"]) for r in rows] == \
        [("EUR", 0.91, "2019-10-04"), ("GBP", 0.81, "2019-10-04")]
    assert all(r["rate_date"] == "2019-10-05" for r in rows)


def test_parse_fx_object_shape():
    record = {"requested_date": "2019-10-01", "base": "USD",
              "response": {"base": "USD", "date": "2019-10-01", "rates": {"EUR": 0.92}}}
    assert T.parse_fx_record(record) == [{"rate_date": "2019-10-01", "effective_date": "2019-10-01",
                                          "base": "USD", "quote": "EUR", "rate": 0.92}]


def test_parse_fx_time_series_shape():
    record = {"requested_date": "2019-10-06", "base": "USD", "response": {
        "base": "USD", "rates": {"2019-10-03": {"EUR": 0.90}, "2019-10-04": {"EUR": 0.91}}}}
    rows = T.parse_fx_record(record)
    assert rows[0]["effective_date"] == "2019-10-04" and rows[0]["rate"] == 0.91


def test_parse_fx_unknown_shape():
    with pytest.raises(ValueError):
        T.parse_fx_record({"requested_date": "2019-10-01", "response": {"oops": 1}})


# ------------------------------------------------------------ warehouse key
def test_add_event_id_is_stable_and_distinct(spark):
    df = silver(spark, [raw_row(), raw_row(event_type="cart"), raw_row(price="5")])
    ids = [r["event_id"] for r in T.add_event_id(df).collect()]
    again = [r["event_id"] for r in T.add_event_id(df).collect()]
    assert ids == again
    assert len(set(ids)) == 3
