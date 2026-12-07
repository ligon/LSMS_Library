# Prior-Art Ledger — #1045 Nigeria W5 interview clocks

**Search tier used:** exact Git and ripgrep at hosted development
`881d9bb0d07ea0af1f80825422c20930fcfe8063`. Inherits repository
`STANDING.md`, calendar charter, and source/identity conventions.

## §1 Task, restated

Declare Nigeria W5's existing cover interview clocks for the same
`interview_date` table, preserving the distinct 2023Q3 and 2024Q1
cover identities, the recorded clock and result label, and established
missing-date plus audit behavior. Do not change a different date
producer, design a new status/clock policy, or choose a timezone.

## §2 Existing machinery

| Symbol or contract | Exact path | Decision |
|---|---|---|
| Own-cover physical and logical mapping | `Nigeria/_/nigeria.py:21–33,276–284`; `Nigeria/2023-24/_/data_info.yml:10–17`; country notes | Use the PP and PH household covers under their existing physical folder and logical tags. |
| `interview_result_label` and `df_data_grabber` | `Nigeria/_/nigeria.py:3791–3840`; `Nigeria/2018-19/_/interview_date.py`; `tests/test_gh1096_nigeria_interview_result.py` | Reuse labelled result decoding and ordinary explicit raw literals. Leave W1–W3 numeric vocabulary separate. |
| `assign_datetime`, `wave_datetime_audit` | `lsms_library/datetime_parse.py:540–577,723–727,829–852`; `tests/test_gh1045_nigeria_w4_clock.py`; W3 warm-replay generated receipt | Reuse explicit Gregorian text format, default microsecond storage, per-logical-quarter reports and Wave footer. No day-only resolution. |
| Wave dependency and country concat | `Nigeria/_/Makefile:128–145`; `Nigeria/_/interview_date.py:6–12`; scheme `_:263–270` | Add one Wave Make target and one physical folder to the existing legacy concat. Scheme is already declared. |
| Strict Make date transport | `country.py:6277–6294,7352–7393,8389–8459` | Reuse prepared-Wave footer collection plus normal Country coverage validation. Do not add a competing concat stamper. |
| Sidecar and schema fingerprint | `local_tools.py:3648–3671`; `country.py:1878–1917,5383–5389,6401–6435` | Keep literal raw paths and existing .dvc metadata. Measure the Nigeria-local footprint of the Make/producer change. |

## §3 Definitions & conventions in force

- W5's own held World Bank v02 cover headers both bind
  `InterviewStart` to Stata `str19/%9s`, not W4's decoded `%tc`.
  Exact result receipt manifest `7f28a725cf9cf31634703173ad7a1edd156d491281ecae43e5f80ccbb1050b6a`
  is stored at the previously accepted header terminal (see handoff).
- The two-cover count-only receipt
  `caa1b860d882c58b92da0021a6504f74793e5e0937ebd2a8caf16071e1a64562`
  found 4,779 nonblank PP and 4,718 nonblank PH values with the
  Gregorian `YYYY-MM-DDTHH:MM:SS` shape and legal civil/clock parts.
  The other 288 PP and 53 PH selected slots were blank. No values,
  IDs or response status were exported or cross-linked. This qualifies
  an explicit format, not an exact public row count after key/index
  rules or a timezone.
- [Producer collection notes](https://microdata.worldbank.org/index.php/catalog/6410#data_collection)
  document additional Oct–Nov and Apr–May tracking following the
  nominal quarters. t is the own cover visit. Do not move dates
  between visits or gate on a nominal-quarter date window.

## §4 Invariants & assumptions

- Preserve full recorded time and seconds, with no timezone offset,
  timezone assignment, status filtering, smoothing or imputation.
  Use the physical cover's tag regardless of a late calendar date.
- A valid timestamp is an attempted visit even with refusal;
  a blank clock must not be retained solely by `InterviewResult`.
  Keep all eight labelled W5 outcome choices distinct.
- Preserve Wave audit ownership and default / strict Make pathways.
  Warm logical filtering is distinct from a cold shared physical
  subprocess under `LSMS_DATE_STRICT`, which can reject a malformed sibling
  before a footer exists. Do not broaden framework behavior here.
- No shared caches/data, change to W4, source, .dvc, clock-policy decisions,
  or footprint modifications outside those implied by the Nigeria files.
  No raw examples in public native validation.

## §5 Reuse decision

- Explicit parser with `calendar='gregorian'` and format
  `%Y-%m-%dT%H:%M:%S`, `assign_datetime` aligned to the producer frame;
  use ordinary report and registry paths.
- Reuse Wave and strict Make source/coverage machinery. Test real generated
  default and strict transactions, fresh warm replay, both logical visits
  sharing one physical writer, dependency/fingerprint controls and historical
  W1–4 regressions. Keep the previous W1–4 native oracle exact.
- Update `test_gh1096_nigeria_interview_result.py` scope intentionally
  (historical assertions cannot require absence of W5 once enabled). Add an
  independent own-cover W5 oracle or clearly separate its tests. Do not
  turn the verified raw grammar totals into unmeasured public result totals.

## §6 Open questions and verification boundary

Device-clock origin/timezone remains unknown and no normalization is proposed.
Real public W5 row/value/dtype validation has not been run by the clock
grammar counter and needs separate scoped verification. The wider calendar
phases, global read-time switch, frozen 77-path batch and CI authority remain
unchanged. Complete Phase 3 notes only after the differential and exact
generated route checks.
