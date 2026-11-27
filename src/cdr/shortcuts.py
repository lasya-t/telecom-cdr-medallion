"""What each silver step is worth: rebuild calls with one step skipped and compare with the truth."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from cdr.silver import unify, validate


def _calls(spark, root: Path, days: list[str], tz: str = "proper", dedup: bool = True, stitch: bool = True):
    frames = []
    for d in days:
        df = unify(spark, root, d)
        if tz == "fixed_minus_5":  # 'New York is UTC-5': true in winter only
            a_local = spark.read.parquet(str(root / "bronze" / "vendor_a")).filter(F.col("load_date") == d) \
                .select(F.col("RECORD_ID").alias("rid"), F.col("START_LOCAL"))
            df = df.join(a_local, df.record_id == a_local.rid, "left").withColumn(
                "start_utc", F.when(F.col("START_LOCAL").isNotNull(),
                                    F.to_timestamp("START_LOCAL") + F.expr("INTERVAL 5 HOURS")).otherwise(F.col("start_utc"))
            ).drop("rid", "START_LOCAL")
        if dedup:
            df = df.dropDuplicates(["record_id"])
        df = validate(spark, df).filter(F.col("reject_reason").isNull())
        if stitch:
            df = df.groupBy("_vendor", "call_ref").agg(F.min("start_utc").alias("start_utc"),
                                                       F.sum("duration_s").alias("duration_s"))
        frames.append(df.select("call_ref", "start_utc", "duration_s").toPandas())
    return pd.concat(frames)


def compare(spark, root: Path, days: list[str], truths: dict) -> list[dict]:
    t = pd.DataFrame([c for tr in truths.values() for c in tr["calls"]])
    t["start_t"] = pd.to_datetime(t.start).dt.tz_convert(None).dt.floor("s")
    true_min = t.duration_s.sum() / 60
    rows = []
    for name, kw in [("all silver steps", {}), ("fixed UTC-5 instead of the time zone", {"tz": "fixed_minus_5"}),
                     ("no dedup of resent records", {"dedup": False}),
                     ("no stitching of partial records", {"stitch": False})]:
        c = _calls(spark, root, days, **kw)
        first = c.sort_values("start_utc").drop_duplicates("call_ref")
        m = first.merge(t, on="call_ref")
        rows.append({"variant": name, "rows_as_calls": len(c), "true_calls": len(t),
                     "billed_minutes_vs_true_%": round(100 * c.duration_s.sum() / 60 / true_min, 2),
                     "start_hour_wrong_%": round(100 * (m.start_utc.dt.floor("h") != m.start_t.dt.floor("h")).mean(), 2)})
    return rows
