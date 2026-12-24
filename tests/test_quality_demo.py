"""The quality demo file must trigger every silver rule exactly once."""
import csv
import io

from jobs import quality_demo as demo
from jobs.silver import transformations as T


def test_demo_rows_hit_every_rule(spark):
    rows = list(csv.DictReader(io.StringIO(demo.demo_csv().decode())))
    columns = list(rows[0])
    df = spark.createDataFrame([tuple(r[c] or None for c in columns) for r in rows],
                               ", ".join(f"{c} string" for c in columns))
    aligned, report = T.align_schema(df)
    assert report["new_columns"] == ["coupon_code"]
    valid, rejected = T.split_valid_rejected(T.standardize(aligned), demo.DEMO_DATE)
    reasons = sorted(r["reject_reason"] for r in rejected.collect())
    assert reasons == sorted(reason for reason, _ in demo.BAD_ROWS)
    assert T.drop_duplicates(valid).count() == demo.GOOD_ROWS
