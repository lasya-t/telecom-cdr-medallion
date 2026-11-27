"""Gold: what analysts and billing use. Rebuilt per day from silver."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F


def build_gold(spark, root: Path, day: str) -> dict:
    calls = spark.read.parquet(str(root / "silver" / "calls")).filter(F.col("load_date") == day)
    sub = (calls.groupBy("msisdn", "call_date").agg(
        F.count("*").alias("calls"), F.round(F.sum("duration_s") / 60, 2).alias("minutes"),
        F.round(F.sum(F.when(F.col("roaming"), F.col("duration_s")).otherwise(0)) / 60, 2).alias("roaming_minutes"),
        F.sum((~F.col("complete")).cast("int")).alias("incomplete_calls"))
        .withColumn("load_date", F.lit(day)))
    site = (calls.withColumn("hour", F.date_trunc("hour", "start_utc")).groupBy("site_id", "hour").agg(
        F.count("*").alias("calls_started"), F.round(F.sum("duration_s") / 3600, 3).alias("erlang_hours"))
        .withColumn("load_date", F.lit(day)))
    sub.write.mode("overwrite").partitionBy("load_date").parquet(str(root / "gold" / "subscriber_daily"))
    site.write.mode("overwrite").partitionBy("load_date").parquet(str(root / "gold" / "site_hourly"))
    return {"subscriber_rows": sub.count(), "site_hour_rows": site.count()}
