"""python -m cdr [--root lake] [--days 2025-03-08 2025-03-09 2025-03-10]"""
import argparse
import shutil
from pathlib import Path

import pandas as pd

from cdr.pipeline import check_against_truth, generate, run_day, table_counts
from cdr.shortcuts import compare
from cdr.spark import session

pd.set_option("display.width", 180)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="lake")
    ap.add_argument("--days", nargs="+", default=["2025-03-08", "2025-03-09", "2025-03-10"])
    args = ap.parse_args()
    root = Path(args.root)
    shutil.rmtree(root, ignore_errors=True)
    truths = generate(root, args.days)
    spark = session()
    print("== daily runs (9 March is the US spring-forward day)")
    for d in args.days:
        r = run_day(spark, root, d)
        s = r["silver"]
        print(f"{d}  bronze matches control files: A={r['bronze']['A']['match']} B={r['bronze']['B']['match']}  "
              f"records {s['records_in']:,} = duplicates {s['duplicates_removed']} + quarantined {s['quarantined']} "
              f"+ kept {s['records_kept']:,} ({'balanced' if s['balanced'] else 'NOT balanced'})  calls {s['calls']:,} "
              f"(incomplete {s['incomplete_calls']})  reasons {s['quarantine_reasons']}")
    before = table_counts(spark, root)
    run_day(spark, root, args.days[1])
    print("\n== table sizes", before, "\n   unchanged after rerunning", args.days[1], ":", table_counts(spark, root) == before)
    print("\n== silver vs the true calls", check_against_truth(spark, root, truths))
    print("\n== skipping one silver step\n" + pd.DataFrame(compare(spark, root, args.days, truths)).to_string(index=False))


if __name__ == "__main__":
    main()
