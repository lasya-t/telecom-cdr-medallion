# telecom-cdr-medallion

A bronze → silver → gold pipeline in PySpark for **call detail records (CDRs)** from two switch vendors that
disagree on almost everything: file format, column names, time zone, units, and how they record a long call.
A generator also writes the **true list of calls**, so every layer is checked against reality, not just
against itself. The three days include 9 March 2025, when US clocks spring forward.

## The sources

| | Vendor A | Vendor B |
|---|---|---|
| format | CSV | JSON lines |
| start time | local New York time as text | epoch milliseconds, UTC |
| duration | seconds | milliseconds |
| long calls | cut into **partial records** every 30 min (`P`, `P`, …, `F`) | one record |
| control file | record count + total seconds | same |

Both vendors resend about 2% of records, and about 0.2% are broken: a calling number of `N/A`, a negative
duration, or an unknown cell site.

## Layers

- **Bronze** keeps every record as text, with `_vendor`, `_source_file`, `_ingested_at` and a `load_date`
  partition, and reconciles each file against its control file. Nothing is fixed here, so silver can always
  be rebuilt without a resend.
- **Silver** unifies both vendors into one schema and converts vendor A's local times to UTC through the
  `America/New_York` time zone (not a fixed offset). It then deduplicates by `record_id`, validates, and
  moves rejects to `silver.quarantine` with a reason. Finally it **stitches** partial records into one row
  per call, flagging calls whose chain has a gap.
- **Gold** builds `subscriber_daily` (calls, minutes, roaming minutes) and `site_hourly` (calls started,
  Erlang-hours).

Every write overwrites only its own `load_date` partition (dynamic partition overwrite), so a day can be
rerun.

## Results (`PYTHONPATH=src python -m cdr`, 3 days × 40,000 calls)

**Every day balances.** For example, 9 March: 41,313 records = 809 duplicates + 80 quarantined + 40,424
kept, which become 39,922 calls, 2 of them flagged incomplete. The quarantine holds exactly the 80 records
the generator broke, with the right reasons. Bronze matched every control file, and rerunning a day left
every table's row count unchanged.

**Against the true calls**: 99.999% of start times and 99.997% of durations are exactly right, including
all 2,094 vendor-A calls in the hours around the clock change. Gold minutes are 99.82% of the true
minutes; the gap is the quarantined records.

**What each silver step is worth**, by rebuilding with one step removed:

| Variant | Rows counted as calls | Billed minutes vs truth | Calls in the wrong hour |
|---|---|---|---|
| all steps | 119,763 | 99.82% | 0% |
| fixed UTC−5 instead of the time zone | 119,763 | 99.82% | **34.19%** |
| no dedup of resent records | 119,763 | **101.80%** | 0% |
| no stitching of partial records | **121,172** | 99.82% | 0% |

- "New York is UTC−5" is only true in winter. After the switch on 9 March, every vendor-A call lands an hour
  off. That breaks hourly network reports and any join on time.
- Resent records would **overbill customers by 1.8%**.
- Without stitching, 1,409 extra rows look like calls, so long calls inflate call counts and per-call
  averages.

## Two of my own bugs

- **Quarantine counted a broken record twice.** Validating *before* deduplicating meant a broken record that
  had also been resent was quarantined twice (81 rows for 80 broken records). Deduplicating first fixed the
  count, and the layer balance now includes duplicates as their own term.
- **Comparing times at different precision.** Vendor B's millisecond timestamps looked 40% wrong until both
  sides were rounded to the second. The pipeline was right; my check wasn't.

## Run

```bash
pip install -r requirements.txt       # needs Java 17+
PYTHONPATH=src python -m cdr          # ~1.5 minutes, writes ./lake (git-ignored)
pytest -q
```
