# Prior-art ledger for #2275, Tanzania wage jobs

Search tier used was ripgrep and Git. GitNexus was unavailable. The shared
baseline is [STANDING.md](STANDING.md).

## §1 Task

Expose NPS wage jobs in `Country('Tanzania').labor()` and `Feature('labor')`
in all six rounds. Retain the main and secondary jobs, their own reported
amounts, periods, status evidence and contradictions. Keep own-account
amounts separate. Leave activity indicators and agricultural work unchanged.

## §2 Existing machinery

| Symbol | Source | Evidence and decision |
|---|---|---|
| `labor`, `_job`, `_response` | Ethiopia/_/ethiopia_employee_pay.py lines 104, 41, 32 | Reuse the tested conventions in test_gh2275_ethiopia_employee_pay.py. The Ethiopian gate is annual and its allowance has no independent gate. |
| `format_id`, `get_dataframe`, `get_formatting_functions`, `to_parquet` | local_tools.py lines 4797, 2418, 5551, 4554 | Reuse the script and explicit helper loading pattern in Uganda/2009-10/_/private_transfers.py. |
| `household_roster` | Tanzania/2008-15/_/household_roster.py lines 9–39 | Reuse UPD round and person identifiers. |
| `_join_v_from_sample` | country.py line 4978 | Leave the sample join, including its missing clusters, and the household identifier walk to Country. |
| `labor_recent` | Tanzania/2020-21/_/labor_recent.py | Unregistered. Neither this nor `people_last7days` supplies these two jobs over all releases. |
| `total_labor_days` | transformations.py around line 8440 | Plot work has a different grain and cannot supply employee pay. |

## §3 Definitions

See STANDING.md §3, `lsms_library/data_info.yml` under `Index Info` and
`Columns → labor`, and Tanzania/_/CONTENTS.org #114 and #2425. Follow #2480
on labor currency. Section E asks about the last or expected payment.
Payment periods and job reference windows are independent.

## §4 Invariants

See STANDING.md §4. UPD already includes both 2014–15 cohorts. Never append
the separate Extended copy. Check the one-person key before expanding jobs.
Keep the original payment unit even if its amount is blank. Preserve zeros
and contradictions, never turn a missing payment into zero. Use each job's
own status. No monthly rates, implied hours, salary totals or time caps.

## §5 Reuse decision

Use the existing job index, native currency column and response vocabulary.
Wave scripts supply literal source paths. A new Tanzania helper is needed
because one UPD file dispatches four different screens, and the wage section
contains independent payment gates and even self-employment. Do not change
the common schema or infer a status from the person's separate activities.

## §6 Decisions

The maintainer approved the six rounds on 27 December 2026, including 76
affirmative screens without routed detail, conflicting answers, the most
recent affirmative job window and separate own-account payments. The
unstated window on later secondary jobs remains unknown. No open decision.

### Phase 3 — verification

- `_fields`, `source_columns` and the three wave scripts — OK (§§2–5).
  The released Section E fields reproduce the screens, schedules, employers,
  no-pay reasons and unit codes on every job. Neither general self-employment
  nor the separate Extended file adds a job.
- `labor`, `TanzaniaLaborError` — OK (§§2, 4). Reject unidentified people and
  duplicate person keys before expanding slots. All 16,443 jobs join the
  served roster, including 79 where the sample supplies no cluster.
- `_job`, `_response` — OK (§§3–6). There are 16,046 primary amounts including
  26 zeros, 16,028 with a period and 16,023 with both a period and a status
  category. The last count includes combined employee or apprentice status.
  The separate own-account columns hold 91 primary and eight additional
  payments. The two payment flags overlap on four of the ten R1 jobs with
  contradictions. The 39 and 37 unmatched Yes answers keep blank pay.
- `data_scheme.yml` — OK (§§2–5). Single-round, expanded, warm, trusted and
  Feature reads agree. The normal labor API keeps TZS. Explicit conversion
  with all four amount columns agrees with FX and PPP-2017 factors. The
  sanity checks and Tanzania Feature audit have no failures. Warnings
  include missing clusters, cluster identity, population and constant fields.
- `test_gh2275_tanzania_pay.py` and `test_gh2275_tanzania_pay_live.py` — OK
  (§§2–6). Synthetic and source reconciliation tests pass together with the
  Ethiopia pay, monetary-column, schema, participation and panel-link checks
  (450 tests). The strict API audit passes.
