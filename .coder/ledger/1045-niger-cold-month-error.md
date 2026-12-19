# Prior-Art Ledger — Niger #1045 strict bare cold month result

**Search tier:** git + ripgrep. Inherits STANDING.md, CLAUDE.md and
1045-niger-harvest-month-receipts.md. Exact option base is ccb8659ce053.

## §1 Task
Complete the private Niger ECVMA2 crop receipt option's typed strict error
for a normal bare 2014-15 Wave with no L2 output and an invalid start month.
At ccb the child raises DatetimeParseError before writing but the caller sees
CalledProcessError. A warm strict read raises DatetimeParseError.

## §2 Existing machinery
- `country._build_wave_script_target`: existing runner and direct Python
  fallback, excluded from build fingerprints (test_windows_portability).
  The legacy Niger Country producer calls it with force=True.
- `datetime_parse._require_crop_month_reports`, `_record_datetime_report`,
  `wave_datetime_audit`: exact owner/partition validation, typed refusal
  and cold report (test_gh1045_niger_month_receipt_scope).
- `country._replay_wave_stamp`: validates exact previously opened warm
  descriptor. Do not route a rejected build through publication to use it.
- `country._run_retained_wave_leaf`: retains successful output for a
  caller, but local_tools._publish_parquet first installs the public copy.
  Do not use it to transport a rejection.

## §3 Authority
Niger/_/CONTENTS.org, "2014-15 harvest-start month": own v02 AS02EQ06A is
a civil month 1–12 and 00 means no/not-yet-started. Adjacent unwired
AS02EQ06B uses 99 for unfinished harvest. No source or term changes.

## §4 Invariants
Only the exact bare strict cold invocation may hand off its specific failed
parser report. Success, unrelated subprocess errors, no valid handoff,
unsupported Make settings/platforms, foreign request context and Country
prepared/legacy routes retain their existing runners and outcomes.
No output is written on refusal. Use only the existing report and parser
criteria, no stderr interpretation or derived evidence.

## §5 Decision
Reuse the runner, cold report and normal typed reporter. Extend the exact
child catch and parent runner with a bounded anonymous one-invocation result
descriptor because a child exception cannot cross Make as a Python object.
Do not alter the calendar parser, warm replay, Country policy or output.

## §6 Open decisions
This is an isolated opt-in donor relative to ccb; no release or cross-platform
contract. Measure incremental closures separately from the prior phase cost.
