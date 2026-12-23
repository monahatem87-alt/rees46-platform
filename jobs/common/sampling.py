"""User-based sampling: keep every event of a fixed share of users.

Sampling whole users (not single events) keeps each user's
view -> cart -> purchase journey complete, so funnel and conversion
rates stay true to the full data.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def user_bucket(user_col: str = "user_id", modulus: int = 4) -> Column:
    """Deterministic bucket 0..modulus-1 for a user (same user -> same bucket)."""
    return F.pmod(F.xxhash64(F.col(user_col)), F.lit(modulus))


def sample_users(df: DataFrame, modulus: int = 4, keep_bucket: int = 0) -> DataFrame:
    """Keep about 1/modulus of the users, with all of their events."""
    if modulus < 1:
        raise ValueError("modulus must be >= 1")
    if modulus == 1:
        return df
    return df.where(F.col("user_id").isNotNull() & (user_bucket("user_id", modulus) == keep_bucket))


def add_event_date(df: DataFrame, time_col: str = "event_time") -> DataFrame:
    """event_date (yyyy-MM-dd) from the first 10 characters of the UTC timestamp text."""
    return df.withColumn("event_date", F.substring(F.col(time_col), 1, 10))
