"""Source schemas. Declared explicitly (no inferSchema) so a surprise in the
file can never silently change column types."""
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Columns of the REES46 monthly CSV, in file order.
REES46_EVENTS_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),  # "2019-10-01 00:00:00 UTC"
        StructField("event_type", StringType(), True),  # view | cart | purchase
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
    ]
)
