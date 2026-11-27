"""Bronze: land every record as it came, as strings, with where and when it was loaded.

Nothing is dropped or fixed here. If silver logic is wrong, bronze lets us rebuild silver without asking
the vendors to resend anything.
"""
from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import functions as F

A_COLS = ["RECORD_ID", "CALL_REFERENCE", "SEQ", "RECORD_TYPE", "CALLING_NUMBER", "CALLED_NUMBER", "CELL_ID",
          "START_LOCAL", "DURATION_SEC", "ROAMING_FLAG"]
B_COLS = ["recId", "callRef", "aParty", "bParty", "cellGlobalId", "startEpochMs", "durationMs", "roaming"]


def load_bronze(spark, root: Path, day: str) -> dict:
    land = root / "landing" / day
    meta = lambda df, vendor: (df.withColumn("_vendor", F.lit(vendor))
                               .withColumn("_source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
                               .withColumn("_ingested_at", F.current_timestamp()).withColumn("load_date", F.lit(day)))
    a = spark.read.option("header", True).schema(", ".join(f"{c} string" for c in A_COLS)).csv(str(land / "vendorA_*.csv"))
    b = spark.read.schema(", ".join(f"{c} string" for c in B_COLS)).json(str(land / "vendorB_*.jsonl"))
    meta(a, "A").write.mode("overwrite").partitionBy("load_date").parquet(str(root / "bronze" / "vendor_a"))
    meta(b, "B").write.mode("overwrite").partitionBy("load_date").parquet(str(root / "bronze" / "vendor_b"))
    return reconcile_bronze(spark, root, day)


def reconcile_bronze(spark, root: Path, day: str) -> dict:
    """Compare what landed in bronze with each vendor's control file (records and total seconds)."""
    out = {}
    for vendor, table, dur, scale in (("A", "vendor_a", "DURATION_SEC", 1), ("B", "vendor_b", "durationMs", 1000)):
        ctl = json.loads((root / "landing" / day / f"vendor{vendor}_{day}.ctl").read_text())
        df = spark.read.parquet(str(root / "bronze" / table)).filter(F.col("load_date") == day)
        n, secs = df.agg(F.count("*"), F.sum(F.col(dur).cast("long"))).first()
        out[vendor] = {"control_records": ctl["records"], "bronze_records": n,
                       "control_seconds": ctl["total_seconds"], "bronze_seconds": int(secs // scale),
                       "match": n == ctl["records"] and int(secs // scale) == ctl["total_seconds"]}
    return out
