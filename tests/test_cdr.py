from pathlib import Path

import pytest

from cdr.generate import PARTIAL_EVERY, vendor_a_rows
from cdr.pipeline import check_against_truth, generate, run_day, table_counts
from cdr.shortcuts import compare
from cdr.spark import session

DAYS = ["2025-03-09"]


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    root = Path(tmp_path_factory.mktemp("lake"))
    truths = generate(root, DAYS, calls_per_day=6000)
    spark = session()
    results = [run_day(spark, root, d) for d in DAYS]
    return spark, root, truths, results


def test_long_calls_are_split_into_partials():
    from datetime import datetime, timezone
    rows = vendor_a_rows({"call_ref": "x", "msisdn": "1", "called": "2", "site": "S001", "roaming": False,
                          "start": datetime(2025, 3, 9, tzinfo=timezone.utc), "duration_s": PARTIAL_EVERY * 2 + 10})
    assert [r["RECORD_TYPE"] for r in rows] == ["P", "P", "F"] and sum(r["DURATION_SEC"] for r in rows) == 3610


def test_bronze_matches_control_files(lake):
    _, _, _, results = lake
    assert all(r["bronze"][v]["match"] for r in results for v in ("A", "B"))


def test_silver_balances_and_quarantines_exactly_the_broken_records(lake):
    _, _, truths, results = lake
    s = results[0]["silver"]
    assert s["balanced"]
    planted = truths[DAYS[0]]["broken"]
    assert s["quarantine_reasons"].get("bad_number", 0) == planted["bad_number"]
    assert s["quarantine_reasons"].get("unknown_site", 0) == planted["unknown_site"]
    assert s["quarantine_reasons"].get("non_positive_duration", 0) == planted["negative_duration"]


def test_silver_times_survive_daylight_saving(lake):
    spark, root, truths, _ = lake
    r = check_against_truth(spark, root, truths)
    assert r["start_time_correct_%"] > 99.9 and r["duration_correct_%"] > 99.9


def test_rerunning_a_day_changes_nothing(lake):
    spark, root, _, _ = lake
    before = table_counts(spark, root)
    run_day(spark, root, DAYS[0])
    assert table_counts(spark, root) == before


def test_each_silver_step_matters(lake):
    spark, root, truths, _ = lake
    r = {x["variant"]: x for x in compare(spark, root, DAYS, truths)}
    assert r["fixed UTC-5 instead of the time zone"]["start_hour_wrong_%"] > 20
    assert r["no dedup of resent records"]["billed_minutes_vs_true_%"] > 101
    assert r["no stitching of partial records"]["rows_as_calls"] > r["all silver steps"]["rows_as_calls"]
