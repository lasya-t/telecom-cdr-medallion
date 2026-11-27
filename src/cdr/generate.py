"""Call detail records from two switch vendors, plus the true list of calls they describe.

Vendor A (Ericsson-style) - CSV, local time 'America/New_York' as text, duration in seconds,
  long calls split into partial records every 30 minutes (record_type P = partial, F = final).
Vendor B (Nokia-style)    - JSON lines, epoch milliseconds (UTC), duration in milliseconds, different names.
Both resend ~2% of records, and a few rows are broken (bad numbers, negative durations, unknown sites).
Each file comes with a control file: record count and total seconds as the switch counted them.
"""
from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
SITES = [f"S{i:03d}" for i in range(1, 121)]
PARTIAL_EVERY = 1800  # vendor A cuts a record every 30 minutes of a call


def make_calls(day: str, n: int, rng: random.Random) -> list[dict]:
    start = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    calls = []
    for i in range(n):
        t = start + timedelta(seconds=rng.uniform(0, 86_400))
        dur = int(rng.choice([rng.expovariate(1 / 180), rng.expovariate(1 / 180), rng.uniform(1800, 7200)])
                  if rng.random() < 0.03 else rng.expovariate(1 / 180)) + 1
        calls.append({"call_ref": f"{day.replace('-', '')}-{i:06d}", "msisdn": f"1215{rng.randint(1_000_000, 9_999_999)}",
                      "called": f"1{rng.randint(2_000_000_000, 9_899_999_999)}", "site": rng.choice(SITES),
                      "start": t, "duration_s": dur, "roaming": rng.random() < 0.04,
                      "vendor": "A" if rng.random() < 0.6 else "B"})
    return calls


def vendor_a_rows(c: dict) -> list[dict]:
    rows, left, offset, seq = [], c["duration_s"], 0, 1
    while left > 0:
        piece = min(left, PARTIAL_EVERY)
        left -= piece
        local = (c["start"] + timedelta(seconds=offset)).astimezone(NY)
        rows.append({"RECORD_ID": f"A-{c['call_ref']}-{seq}", "CALL_REFERENCE": c["call_ref"], "SEQ": seq,
                     "RECORD_TYPE": "F" if left == 0 else "P", "CALLING_NUMBER": c["msisdn"],
                     "CALLED_NUMBER": c["called"], "CELL_ID": c["site"],
                     "START_LOCAL": local.strftime("%Y-%m-%d %H:%M:%S"), "DURATION_SEC": piece,
                     "ROAMING_FLAG": "Y" if c["roaming"] else "N"})
        offset += piece
        seq += 1
    return rows


def vendor_b_row(c: dict) -> dict:
    return {"recId": f"B-{c['call_ref']}", "callRef": c["call_ref"], "aParty": c["msisdn"], "bParty": c["called"],
            "cellGlobalId": c["site"], "startEpochMs": int(c["start"].timestamp() * 1000),
            "durationMs": c["duration_s"] * 1000, "roaming": c["roaming"]}


def write_day(root: Path, day: str, n: int = 40_000, seed: int = 0) -> dict:
    """Write one day's vendor files and control files; return the truth for that day."""
    rng = random.Random(seed * 1000 + int(day.replace("-", "")))
    calls = make_calls(day, n, rng)
    a_rows = [r for c in calls if c["vendor"] == "A" for r in vendor_a_rows(c)]
    b_rows = [vendor_b_row(c) for c in calls if c["vendor"] == "B"]
    broken = {"bad_number": 0, "negative_duration": 0, "unknown_site": 0}
    for rows, num_key, dur_key, site_key, scale in ((a_rows, "CALLING_NUMBER", "DURATION_SEC", "CELL_ID", 1),
                                                    (b_rows, "aParty", "durationMs", "cellGlobalId", 1000)):
        for r in rng.sample(rows, max(1, len(rows) // 500)):
            kind = rng.choice(list(broken))
            broken[kind] += 1
            if kind == "bad_number":
                r[num_key] = "N/A"
            elif kind == "negative_duration":
                r[dur_key] = -5 * scale
            else:
                r[site_key] = "S999"
    a_out = a_rows + rng.sample(a_rows, len(a_rows) // 50)  # resent duplicates
    b_out = b_rows + rng.sample(b_rows, len(b_rows) // 50)
    rng.shuffle(a_out)
    rng.shuffle(b_out)
    land = root / "landing" / day
    land.mkdir(parents=True, exist_ok=True)
    with open(land / f"vendorA_{day}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(a_out[0]))
        w.writeheader()
        w.writerows(a_out)
    (land / f"vendorA_{day}.ctl").write_text(json.dumps({"records": len(a_out),
                                                         "total_seconds": sum(int(r["DURATION_SEC"]) for r in a_out)}))
    with open(land / f"vendorB_{day}.jsonl", "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in b_out)
    (land / f"vendorB_{day}.ctl").write_text(json.dumps({"records": len(b_out),
                                                         "total_seconds": sum(r["durationMs"] for r in b_out) // 1000}))
    return {"calls": calls, "broken": broken, "a_records": len(a_rows), "b_records": len(b_rows)}
