"""Run bronze -> silver -> gold one day at a time, and check the layers against each other and the truth."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from cdr.bronze import load_bronze
from cdr.generate import write_day
from cdr.gold import build_gold
from cdr.silver import build_silver


def run_day(spark, root: Path, day: str) -> dict:
    return {"day": day, "bronze": load_bronze(spark, root, day), "silver": build_silver(spark, root, day),
            "gold": build_gold(spark, root, day)}


def table_counts(spark, root: Path) -> dict:
    out = {}
    for layer, names in (("bronze", ["vendor_a", "vendor_b"]), ("silver", ["calls", "quarantine"]),
                         ("gold", ["subscriber_daily", "site_hourly"])):
        for n in names:
            out[f"{layer}.{n}"] = spark.read.parquet(str(root / layer / n)).count()
    return out


def check_against_truth(spark, root: Path, truths: dict) -> dict:
    calls = spark.read.parquet(str(root / "silver" / "calls")).toPandas()
    t = pd.DataFrame([c for tr in truths.values() for c in tr["calls"]])
    m = calls.merge(t, on="call_ref", suffixes=("", "_t"))
    true_minutes = t.duration_s.sum() / 60
    gold_minutes = spark.read.parquet(str(root / "gold" / "subscriber_daily")).agg(F.sum("minutes")).first()[0]
    return {"true_calls": len(t), "silver_calls": len(calls),
            "start_time_correct_%": round(100 * (m.start_utc.dt.floor("s") == pd.to_datetime(m.start).dt.tz_convert(None)
                                                  .dt.floor("s")).mean(), 3),
            "duration_correct_%": round(100 * (m.duration_s == m.duration_s_t).mean(), 3),
            "gold_minutes_vs_true_%": round(100 * gold_minutes / true_minutes, 3)}


def generate(root: Path, days: list[str], calls_per_day: int = 40_000) -> dict:
    return {d: write_day(root, d, calls_per_day) for d in days}
