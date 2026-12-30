# Prior-Art Ledger — GH #2278 (Uganda 2018-19 `GSEC8` under-16 omission)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `lsms_library/countries/Uganda/_/CONTENTS.org`,
> and `.coder/ledger/sweep-agw-uganda-20261221.md`.
> Base commit: `1bc2b537f1af0e9704d4c975f12bf5f996e5e716` (`github/development`).

**Search tier used:** ripgrep + git floor (GitNexus not used in headless worker).

## §1 Task, restated

Issue `#2278` follows up on `.coder/ledger/sweep-agw-uganda-20261221.md` §6 Q4
(`people_last7days`, GH `#2183`) and Q2 (`earnings`, GH `#2182`). Section 8 of
the Uganda 2018-19 UNPS household questionnaire (`unps_hhq.pdf`, pp. 27–32) is
addressed to "all household members 10 years and above (usual and regular)",
matching `2013-14`, `2015-16`, and `2019-20`. In the held `2018-19` release
(`UGA_2018_UNPS_v02_M`, World Bank catalog 3795), `Uganda/2018-19/Data/GSEC8.dta`
(`8,723` rows) contains zero members with `GSEC2` stated age under `16`.

This task:
1. Audits **every** held `.dta` file (`108` of `108`) in `Uganda/2018-19/Data/`
   and the held `Uganda/2018-19/Documentation/` (`unps_hhq.pdf`, `SOURCE.org`)
   to establish whether any other held 2018-19 file carries Section 8 household
   labour responses for ages `10..15`, or whether the release omits them.
2. Verifies the exact cross-wave empirical breakdown (`2013-14`, `2015-16`,
   `2018-19`, `2019-20`) comparing `GSEC2` stated age against `GSEC8`,
   `people_last7days`, `labor`, and the `#2182` `earnings` `gate-zero`
   households (including the exact `10..14` vs `10..15` vs `>=16` split).
3. Records the verified findings in `lsms_library/countries/Uganda/_/CONTENTS.org`
   and adds a pure diagnostic helper (`lsms_library/_uganda_2018_gsec8_audit.py`)
   plus offline synthetic and `@pytest.mark.requires_s3` regression tests
   (`tests/test_gh2278_uganda_2018_gsec8_age_floor.py`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `PEOPLE_LAST7DAYS_SOURCES` | `lsms_library/countries/Uganda/_/uganda.py:338` | Per-wave `GSEC8`/`GSEC2` ID, activity, age columns and module age floor (`5` to `2011-12`, `10` from `2013-14`) | `tests/test_gh2183_uganda_people_last7days.py` | reuse |
| `_stated_ages` | `lsms_library/countries/Uganda/_/uganda.py:377` | `GSEC2` stated age keyed by `format_id` `(i, pid)` (handles 2011-12 U14 age-99 rule, drops ambiguous roster keys) | `tests/test_gh2183_uganda_people_last7days.py`, `tests/test_gh2182_uganda_earnings_gate.py` | reuse |
| `people_last7days_for_wave` | `lsms_library/countries/Uganda/_/uganda.py:398` | Builds `(t, i, pid)` seven-day work flags (`wage_work`, `SOB_work`, `farm_work`, `working_age`) | `tests/test_gh2183_uganda_people_last7days.py` | reuse |
| `EARNINGS_SOURCES`, `EARNINGS_FILES`, `GSEC2_FILES` | `lsms_library/countries/Uganda/_/uganda.py:6544-6578` | Per-wave `GSEC8`/`GSEC2` file names and `#2182` earnings columns | `tests/test_gh2182_uganda_earnings_gate.py` | reuse |
| `earnings_household_rule` | `lsms_library/countries/Uganda/_/uganda.py:6750` | Classifies each `GSEC8` household (`reported`, `estimated`, `gate-zero`, `unrecorded`) | `tests/test_gh2182_uganda_earnings_gate.py`, `tests/test_gh2182_uganda_earnings_set_rate.py` | reuse |
| `labor_for_wave` | `lsms_library/countries/Uganda/_/uganda.py` | Per-person-and-job pay terms and last-week hours (`2018-19`, `2019-20`) from `GSEC8` | `tests/test_gh2182_uganda_earnings_set_rate.py` | reuse (audit only) |
| `format_id` | `lsms_library/transformations.py` | Canonical string ID formatting used by Uganda roster / `GSEC8` joins | widely tested | reuse |
| `get_dataframe` | `lsms_library/local_tools.py` | Sanctioned data reader (L1 DVC cache / local / remote) | widely tested | reuse |
| `audit_gsec8_age_floor`, `classify_dta_for_section8_labor`, `scan_release_for_section8_labor` | `lsms_library/_uganda_2018_gsec8_audit.py` | Pure roster-vs-`GSEC8` age-floor + gate-zero exposure audit and held-release `.dta` scanner | `tests/test_gh2278_uganda_2018_gsec8_age_floor.py` | new (pure diagnostic module; unimported by runtime builders so zero table cache hashes move) |

## §3 Definitions & conventions in force

- **Table naming**: Uganda's household wage-earnings table is `earnings` (not
  `non_ag_earnings`; `Uganda/_/data_scheme.yml`), its person-level 7-day work
  table is `people_last7days` (`(t, i, pid)`, GH `#2183`), and its per-job pay
  terms / hours table is `labor` (`(t, i, pid, job)`, GH `#2182` stage 2).
- **Section 8 module age floor**: "10 years and above" from `2013-14` onward
  (`Uganda/_/CONTENTS.org:10042-10049`, `10378-10409`; `2018-19/Documentation/unps_hhq.pdf`
  pp. 27–32; `2019-20/Documentation/Uganda 2019-20 Questionnaire.pdf` pp. 27–32).
- **Stated age (`_stated_ages`)**: `GSEC2` `h2q8` (2009-10 onward), used by
  both `people_last7days` (`working_age`, ruled 2026-12-21 on Q5) and `earnings`
  (age-floor filter, ruled 2026-12-21 on Q1). `household_roster.Age` adds
  birth-date-derived ages where `h2q8` is blank (+2 rows aged `>=10` in 2018-19).
- **Rulings in force (`Uganda/_/CONTENTS.org:10084-10090`, `10404-10408`)**:
  - Q2 (`#2182`): `earnings` gate reads the members `GSEC8` holds; households
    with an omitted roster member are kept as `gate-zero`.
  - Q4 (`#2183`): `people_last7days` serves no synthetic NA rows for the
    omitted `2018-19` members aged `10..15`.
  - Release inquiry policy (`Uganda/_/CONTENTS.org:6131-6134`): maintainer has
    ruled that no request is sent to UBOS or the World Bank by automated agents.
- **IO & cache hygiene**: per `STANDING.md §4`, read source files only through
  `get_dataframe`, never `pd.read_stata` or `pyreadstat` in library/test code,
  and never invoke the `dvc` CLI.

## §4 Invariants & assumptions

- **Zero hash movement**: Neither `Uganda/_/uganda.py`, `data_scheme.yml`,
  `data_info.yml`, nor any wave script is edited, and
  `lsms_library/_uganda_2018_gsec8_audit.py` is not imported by any build path,
  so zero `Country._table_cache_hash` / `Wave._input_hash` / fingerprint values
  move.
- **No undeclared runtime skips**: `tests/test_gh2278_uganda_2018_gsec8_age_floor.py`
  uses `@pytest.mark.requires_s3` (handled at collection time by
  `tests/conftest.py:pytest_collection_modifyitems`) and never calls runtime
  `pytest.skip(...)`, complying with `scripts/private_ci_check.py:_undeclared_skips`.
- **Gate-zero exposure precision (`2018-19`)**: In `2018-19`, `1,095` of
  `1,953` `earnings` `gate-zero` households hold at least one omitted `GSEC2`
  member aged `>= 10` (`1,930` members, all `h2q7` in `1..4`). Splitting by age:
  `1,092` hold at least one omitted `10..15`-year-old (`1,921` members; `1,026`
  households / `1,633` members aged `10..14`), and `7` hold at least one
  omitted `>= 16`-year-old (`9` members; `4` overlap, `3` hold only `>= 16`).
- **Held release completeness**: `Uganda/2018-19/Data/` holds `108` `.dta.dvc`
  files (`108` of `108` present in node-local L1 cache); `2018-19/Documentation/`
  holds questionnaires only (no BID/DDI locally, per `Uganda/_/CONTENTS.org:1394`).
  World Bank catalog 3795 (`UGA_2018_UNPS_v02_M`) lists 109 files, the single
  unheld file being `pov2018_19` (`Uganda/_/CONTENTS.org:6100-6106`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Per-wave `GSEC2`/`GSEC8` column specs & floors | reuse `ug.PEOPLE_LAST7DAYS_SOURCES`, `ug.EARNINGS_SOURCES`, `ug.GSEC2_FILES`, `ug.EARNINGS_FILES` | Single source of truth in `Uganda/_/uganda.py` |
| Stated age by `(i, pid)` | reuse `ug._stated_ages` + `format_id` | Matches `people_last7days` and `earnings` exactly |
| `#2182` household classification | reuse `ug.earnings_household_rule` | Avoids reimplementing the gate-zero rule |
| Source `.dta` reading | reuse `local_tools.get_dataframe` | Sanctioned IO invariant (`STANDING.md §4`) |
| Age-floor & gate-zero exposure audit + release scanner | new (`lsms_library/_uganda_2018_gsec8_audit.py`) | Pure diagnostic/verification helper for `#2278` offline + held-data tests; no existing audit helper covers this |

## §6 Open questions for the human

- **No blocking code/config question**: All `108` held `2018-19/Data/*.dta`
  files were scanned; none other than `GSEC8.dta` carries Section 8 household
  labour responses, so there is nothing to wire into `people_last7days`,
  `earnings`, or `labor`. Issue `#2278` ("If they are in the release, wire
  them; if not, record it in `Uganda/_/CONTENTS.org`") is therefore resolved by
  the audit, `CONTENTS.org` record, and regression suite.
- **Optional Tier D inquiry (not sent)**: A clean draft note to UBOS / World
  Bank LSMS asking whether `UGA_2018_UNPS_v02_M` `GSEC8.dta` intentionally
  truncated Section 8 at age 16 (matching `GSEC7_4.dta`'s `16+` eligibility) or
  dropped 10–15-year-olds during CAPI/dissemination is included in the worker
  report for maintainer discretion.

---
### Phase 3 — verification (fill at task end)

- `Gsec8AgeFloorSummary`, `audit_gsec8_age_floor` (`lsms_library/_uganda_2018_gsec8_audit.py`) — `OK (anchored on §2, §3, §5)`: reuses `uganda.PEOPLE_LAST7DAYS_SOURCES`, `uganda._stated_ages`, `uganda.earnings_household_rule`, and `transformations.format_id`; no runtime builder imports this module so zero cache hashes move.
- `ReleaseFileLaborScan`, `roster_keys_in_age_band`, `classify_dta_for_section8_labor`, `scan_release_for_section8_labor` (`lsms_library/_uganda_2018_gsec8_audit.py`) — `OK (anchored on §3, §4, §5)`: reads held `.dta` files strictly via `local_tools.get_dataframe`; distinguishes `s8q*`/`h8q*` household labour variables from `AGSEC8A/B/C` livestock-product `s8aq*`/`s8bq*`/`s8cq*`.
- `lsms_library/countries/Uganda/_/CONTENTS.org` (`GH #2278` entry + cross-reference on `people_last7days`) — `OK (anchored on §3, §4)`: records the 108-file release scan, exact `10..14` / `15` / `10..15` / `>=16` breakdown across `2013-14`, `2015-16`, `2018-19`, `2019-20`, and the `1,095` (`>=10`) vs `1,092` (`10..15`) gate-zero household split without contradicting existing Q2/Q4 rulings.
- `tests/test_gh2278_uganda_2018_gsec8_age_floor.py` — `OK (anchored on §4)`: 4 offline synthetic/documentation tests pass under `-m "not requires_s3"`, 5 held-data tests carry `@pytest.mark.requires_s3` with 0 runtime `pytest.skip` calls and pass against the projected node-local L1 cache (`9.98s`).
