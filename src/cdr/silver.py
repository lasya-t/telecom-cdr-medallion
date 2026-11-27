"""Silver: one schema for both vendors, UTC times, validated, deduplicated, and partial records stitched.

Invalid records go to a quarantine table with a reason, never silently away. Stitching turns vendor A's
30-minute partial records back into one row per call.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from cdr.reference import known_sites

LOCAL_TZ = "America/New_York"


def unify(spark, root: Path, day: str):
    a = spark.read.parquet(str(root / "bronze" / "vendor_a")).filter(F.col("load_date") == day).select(
        F.col("RECORD_ID").alias("record_id"), F.col("CALL_REFERENCE").alias("call_ref"),
        F.col("SEQ").cast("int").alias("seq"), (F.col("RECORD_TYPE") == "F").alias("is_final"),
        F.col("CALLING_NUMBER").alias("msisdn"), F.col("CALLED_NUMBER").alias("called"),
        F.col("CELL_ID").alias("site_id"),
        # local wall-clock text -> UTC; this is where daylight saving time is handled
        F.to_utc_timestamp(F.to_timestamp("START_LOCAL"), LOCAL_TZ).alias("start_utc"),
        F.col("DURATION_SEC").cast("long").alias("duration_s"), (F.col("ROAMING_FLAG") == "Y").alias("roaming"),
        "_vendor", "_source_file")
    b = spark.read.parquet(str(root / "bronze" / "vendor_b")).filter(F.col("load_date") == day).select(
        F.col("recId").alias("record_id"), F.col("callRef").alias("call_ref"), F.lit(1).alias("seq"),
        F.lit(True).alias("is_final"), F.col("aParty").alias("msisdn"), F.col("bParty").alias("called"),
        F.col("cellGlobalId").alias("site_id"),
        F.timestamp_millis(F.col("startEpochMs").cast("long")).alias("start_utc"),
        (F.col("durationMs").cast("long") / 1000).cast("long").alias("duration_s"),
        (F.col("roaming") == "true").alias("roaming"), "_vendor", "_source_file")
    return a.unionByName(b)


def validate(spark, df):
    sites = known_sites(spark).withColumn("_known", F.lit(True))
    df = df.join(F.broadcast(sites), "site_id", "left")
    reason = (F.when(~F.col("msisdn").rlike(r"^1\d{10}$"), "bad_number")
              .when(F.col("duration_s").isNull() | (F.col("duration_s") <= 0), "non_positive_duration")
              .when(F.col("start_utc").isNull(), "bad_timestamp")
              .when(F.col("_known").isNull(), "unknown_site"))
    return df.withColumn("reject_reason", reason).drop("_known")


def build_silver(spark, root: Path, day: str) -> dict:
    raw = unify(spark, root, day)
    # resent records first, so a resent broken record is quarantined once, not twice
    unique = raw.dropDuplicates(["record_id"])
    checked = validate(spark, unique)
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    deduped = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    # stitch: all pieces of one call into one row
    calls = (deduped.groupBy("_vendor", "call_ref").agg(
        F.first("msisdn").alias("msisdn"), F.first("called").alias("called"),
        F.min_by("site_id", "seq").alias("site_id"), F.min("start_utc").alias("start_utc"),
        F.sum("duration_s").alias("duration_s"), F.max("roaming").alias("roaming"),
        F.count("*").alias("records"), F.max(F.col("is_final").cast("int")).alias("has_final"),
        F.max("seq").alias("max_seq"))
        .withColumn("complete", (F.col("has_final") == 1) & (F.col("records") == F.col("max_seq")))
        .withColumn("call_date", F.to_date("start_utc")).withColumn("load_date", F.lit(day)))
    rejected.withColumn("load_date", F.lit(day)).write.mode("overwrite").partitionBy("load_date") \
        .parquet(str(root / "silver" / "quarantine"))
    calls.write.mode("overwrite").partitionBy("load_date").parquet(str(root / "silver" / "calls"))
    n_raw, n_unique, n_rej, n_dedup = raw.count(), unique.count(), rejected.count(), deduped.count()
    stats = calls.agg(F.count("*"), F.sum((~F.col("complete")).cast("int"))).first()
    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    return {"records_in": n_raw, "duplicates_removed": n_raw - n_unique, "quarantined": n_rej,
            "records_kept": n_dedup, "balanced": n_raw == (n_raw - n_unique) + n_rej + n_dedup, "calls": stats[0],
            "incomplete_calls": stats[1], "quarantine_reasons": reasons}
