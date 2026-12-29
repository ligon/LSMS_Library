# GH #2197 · Currency dates across cache reads

Search used ripgrep and git history through 60ea6d443, with the standing
ledger and the #2557 conversion-date ledger.

## §1 Task

Verify the as-of rate for each household with or without an interview
date. Liberia 2018–19 fails the join before it can report either count.

## §2 Existing machinery

- `lsms_library/conversion.py:104–128` parses factor dates as period
  starts and caches the table. The finest declared period is a day.
- `conversion.py:402–439,605–620` chooses query dates, keeps provenance
  and looks up the most recent applicable rate. The two keys in the
  backward join must have the same datetime resolution.
- `tests/test_conversion_interview_dates.py` tests both interview date
  columns and the turn of the year. Its time-of-day fixture uses
  microseconds. Extend it with the other timestamp resolutions.

## §3 Definitions

See `fw27-currency-conversion-dates.md` §§5–6 on date precedence,
the special Ethiopia rule, and the prior 148-wave census. See
`Liberia/_/CONTENTS.org`, “Interview-date cache precision”, for the
seconds returned by a fresh read and milliseconds on rereading Parquet.
That survey covers households near forests. This check concerns served
records and makes no national population estimate.

## §4 Invariants

Keep query timestamps, missing dates, explicit maps and the cached factor
table intact. Reuse the existing precedence and backward direction. A rate
at midnight must never be applied to an earlier instant. Do not infer
time zones or round either side of the join. See `STANDING.md` §4.

## §5 Reuse

Align only the temporary copy of the dated factor column with the query
unit before `merge_asof`. Factor period starts have exact representations
in all four pandas units. The conversion stays after the cache read.

## §6 Open questions

No new date, currency or weighting choice is required. Missing source
periods and the collection dates of community quotes remain separate.

### Phase 3 verification

Compare four timestamp units around midnight, cold and warm automatic
lookups, and all six conversion targets in the existing census.
