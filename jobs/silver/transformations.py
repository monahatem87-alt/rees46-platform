"""Pure transformation functions for the silver layer (unit-tested).

Order used by jobs/raw_to_silver.py:
  align_schema -> standardize -> split_valid_rejected -> drop_duplicates
"""
import json

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

EXPECTED_COLUMNS = [
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
]
VALID_EVENT_TYPES = ["view", "cart", "purchase"]
DEDUP_KEYS = ["event_time", "event_type", "product_id", "user_id", "user_session", "price"]


# ---------------------------------------------------------------- schema evolution
def align_schema(df: DataFrame) -> tuple[DataFrame, dict]:
    """Make any raw file fit the expected columns without failing.

    - expected column missing in the file -> added as null
    - unknown new column in the file -> kept as JSON text in `_extra`
    Returns the aligned frame and a report of what changed.
    """
    actual = [c.strip().lower() for c in df.columns]
    df = df.toDF(*actual)
    missing = [c for c in EXPECTED_COLUMNS if c not in actual]
    extra = [c for c in actual if c not in EXPECTED_COLUMNS and not c.startswith("_")]

    for col in missing:
        df = df.withColumn(col, F.lit(None).cast("string"))
    if extra:
        df = df.withColumn("_extra", F.to_json(F.struct(*[F.col(c) for c in extra])))
    else:
        df = df.withColumn("_extra", F.lit(None).cast("string"))
    df = df.select(*EXPECTED_COLUMNS, "_extra")
    return df, {"missing_columns": missing, "new_columns": extra}


# ---------------------------------------------------------------- standardization
def _clean_text(col: str) -> Column:
    """trim + lower case; empty string -> null."""
    value = F.lower(F.trim(F.col(col)))
    return F.when(value == "", None).otherwise(value)


def standardize(df: DataFrame) -> DataFrame:
    """Types and consistent values. Casting never fails here: a value that
    does not fit becomes null and is caught by split_valid_rejected."""
    category = _clean_text("category_code")
    parts = F.split(F.coalesce(category, F.lit("unknown")), r"\.")
    return (
        df.withColumn("event_ts", F.to_timestamp(F.regexp_replace(F.trim("event_time"), r"\s*UTC$", ""),
                                                 "yyyy-MM-dd HH:mm:ss"))
        .withColumn("event_type", _clean_text("event_type"))
        .withColumn("product_id", F.col("product_id").cast("long"))
        .withColumn("category_id", F.col("category_id").cast("long"))
        .withColumn("user_id", F.col("user_id").cast("long"))
        .withColumn("price", F.round(F.col("price").cast("double"), 2))
        .withColumn("brand", F.coalesce(_clean_text("brand"), F.lit("unknown")))
        .withColumn("category_code", F.coalesce(category, F.lit("unknown")))
        .withColumn("category_l1", parts.getItem(0))
        .withColumn("category_l2", F.coalesce(parts.getItem(1), F.lit("unknown")))
        .withColumn("category_l3", F.coalesce(parts.getItem(2), F.lit("unknown")))
        .withColumn("user_session", F.trim("user_session"))
    )


# ---------------------------------------------------------------- validation
def rejection_reason(expected_date: str | None) -> Column:
    """First rule a row breaks, or null when the row is valid.
    expected_date=None (streaming) skips the wrong_day rule: live events have no fixed day."""
    rule = F.when(F.col("event_ts").isNull(), "bad_event_time")
    if expected_date is not None:
        rule = rule.when(F.to_date("event_ts").cast("string") != F.lit(expected_date), "wrong_day")
    return (
        rule
        .when(F.col("event_type").isNull() | ~F.col("event_type").isin(VALID_EVENT_TYPES), "bad_event_type")
        .when(F.col("product_id").isNull(), "missing_product_id")
        .when(F.col("user_id").isNull(), "missing_user_id")
        .when(F.col("price").isNull(), "missing_price")
        .when(F.col("price") < 0, "negative_price")
        .when((F.col("event_type") == "purchase") & (F.col("price") == 0), "zero_price_purchase")
    )


def split_valid_rejected(df: DataFrame, expected_date: str | None) -> tuple[DataFrame, DataFrame]:
    tagged = df.withColumn("reject_reason", rejection_reason(expected_date))
    valid = tagged.where(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = tagged.where(F.col("reject_reason").isNotNull())
    return valid, rejected


# ---------------------------------------------------------------- duplicates
def drop_duplicates(df: DataFrame) -> DataFrame:
    """Exact repeats of the same event (same time, type, product, user, session, price)."""
    return df.dropDuplicates(DEDUP_KEYS)


def add_event_id(df: DataFrame) -> DataFrame:
    """Stable 64-bit key of a silver event: hash of the de-duplication columns.
    The same event always gets the same id, so reloads keep keys stable."""
    keys = ["event_ts" if c == "event_time" else c for c in DEDUP_KEYS]
    return df.withColumn("event_id", F.xxhash64(*[F.col(c).cast("string") for c in keys]))


def silver_columns(df: DataFrame) -> DataFrame:
    return df.select(
        "event_ts", "event_type", "product_id", "category_id", "category_code",
        "category_l1", "category_l2", "category_l3", "brand", "price",
        "user_id", "user_session", "_extra",
    )


# ---------------------------------------------------------------- exchange rates
def parse_fx_record(record: dict) -> list[dict]:
    """Turn one raw Frankfurter answer into rows (rate_date, base, quote, rate).

    Accepts both answer shapes: a list of {date, base, quote, rate}
    and an object {date, base, rates: {EUR: 0.9, ...}}. The ECB publishes no
    rates on weekends and holidays; the API then returns the last working day,
    which is kept as effective_date.
    """
    requested = record["requested_date"]
    payload = record["response"]
    rows = []
    if isinstance(payload, list):
        for item in payload:
            rows.append({
                "rate_date": requested,
                "effective_date": item.get("date", requested),
                "base": item.get("base", record.get("base")),
                "quote": item["quote"],
                "rate": float(item["rate"]),
            })
    elif isinstance(payload, dict) and "rates" in payload:
        rates = payload["rates"]
        if isinstance(rates, dict) and rates and all(isinstance(v, dict) for v in rates.values()):
            # time-series shape {date: {EUR: x}}: take the latest date
            latest = max(rates)
            effective, rates = latest, rates[latest]
        else:
            effective = payload.get("date", requested)
        for quote, rate in rates.items():
            rows.append({
                "rate_date": requested,
                "effective_date": effective,
                "base": payload.get("base", record.get("base")),
                "quote": quote,
                "rate": float(rate),
            })
    else:
        raise ValueError(f"Unknown Frankfurter answer shape: {json.dumps(payload)[:200]}")
    if not rows:
        raise ValueError("Frankfurter answer has no rates")
    return rows
