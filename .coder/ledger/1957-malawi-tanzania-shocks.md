# Prior art for Malawi and Tanzania shock dates and follow-ups (GH #1957)

Search used git history and ripgrep at `da7448a7f`. GitNexus was unavailable.
Inherits [STANDING.md](STANDING.md) and [1957-shock-events.md](1957-shock-events.md).

## §1 Task

Apply the [December 13 ruling](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363)
to both countries' existing `shocks` routes. Reconcile the surviving rows,
dates and audit findings to the release, including the 2024–25 Malawi
refreshment copies and the 2008–15 Tanzania UPD back-casts.

## §2 Existing machinery

| Under lsms_library at the pin | Purpose and tests |
| --- | --- |
| `shock_events.py:37,63,89,159`, `datetime_parse.py:566,591` | Raw evidence, component classification, per-wave filing and replay. `test_gh1957_shock_events.py`. |
| `countries/Malawi/_/malawi_shocks.py:137–199`, `2024-25/_/mapping.py:26–67` | AB/U rank mapping, A3 selection after IHS6 precedence. `test_gh1834_unranked_shocks.py`, `test_gh1275_malawi_shocks.py`. |
| `countries/Tanzania/_/tanzania_shocks.py:136–181`, `2008-15/_/shocks.py:102–155` | Pooled R answers by round and interviewed household, checked duplicate agreement. `test_gh637_tanzania_shocks_household_id.py`, `test_gh1917_shock_dates.py`. |
| `countries/Tanzania/2020-21/_/shocks.py:50–63` and `_/data_info.yml:92` | Modern script and YAML raw Q3 evidence diverge. See the 2019–20 script, `test_gh1742_no_cache_country_schema.py` and `test_gh1288_shocks_leaf_generation.py`. |
| `local_tools.py:4125,4355`, `country.py:13659` | Calendar footer and logical-wave replay. `test_gh1045_parse_datetime.py`. |
| `countries/Tanzania/_/Makefile:46–53,106–117`, `country.py:449,10653–10721,13330` | Country Make consumes prepared Wave outputs and merges their calendar reports. The livestock command-line gate protects the prepared leaves. `test_gh1288_tanzania_livestock_prepared_make.py`. |
| `coping.py`, `country.py` finalizer and grain audit | Existing post-collapse all-null drop, then coping normalization. `test_gh1562_coping_build.py`, `test_gh1917_malawi_tanzania_followups.py`. |

## §3 Definitions and conventions

Use STANDING §3, CLAUDE.md, `lsms_library/data_info.yml:807` and #1917 A3.
`Experienced` retains the occurrence answer, `Rank` is 1–3 or missing.
A filler is evidence even when its value decodes to missing. Ignore blank
text. Malawi U01 records the last occurrence. U02's twelve-month ranking
window does not date it. See Malawi CONTENTS.org §§ #1834, #1917 and #1562.
Tanzania CONTENTS.org §§ Survey design, WAITING #114, #637 and #1917 define
the UPD key as (round, r_hhid, hr_00) before the household ID walk.

## §4 Invariants

Follow STANDING §4 and the current scheme. Keep all IHS6 answers on the
815 shared interviews. Compare both date components including missingness.
UPHI lines must agree before counting dates. Unknown labels must surface.
Retain early years, counting only those before the earliest defensible year
from the questionnaire. Never turn elapsed AB06 into a date. Retain independent
components, the existing sentinels, audit boundaries and grain behavior.
Measure the full output against `41b106c9f` and report any change.

## §5 Reuse decisions

Reuse the common `any_recorded`, `serve_shock_dates`, `ShockDateWarning`
and calendar footer machinery. Extend Malawi's evidence check to the raw
rank and Tanzania's 2020–21 script to the raw effect. Extend UPD's agreement
check to the raw values before date classification and use per-round reports.
Keep the existing mappings, formatter leaf loading, finalizer and ID rules.
Reuse the private livestock Make convention for the exact three shock
producers. Explicit Country Make at the hosted base otherwise overwrites
the modern YAML inputs and refuses the changed 2019–20 file. Preserve the
direct recipes and recheck the five existing shared Make enrollments.

## §6 Decisions and verification

The December rulings settle the behavior. No further country decisions.

### Phase 3 — verification

- Malawi `experienced_shocks` and `_EARLIEST` — OK (§§3–5). IHS5 p. 74
  and IHS6/IHPS p. 85 give the three- and five-year windows. All 26,080
  paired date observations agree, including 5,449 with both components.
  The 46 rank-only records add 10 grain drops and 36 finalizer drops.
  Three keys also have Yes rows. The existing selection still chooses
  the same three rows from the four Yes answers at those keys.
  The selected values, group counts and joins are unchanged. One unused
  household label remains in the index levels.
- Tanzania `experienced_shocks`, `_EARLIEST` and both wave scripts — OK
  (§§3–5). The Universal Panel Questionnaire pp. 127–129 and pooled
  labels give five years for R1–R3. At all 39,725 UPD event keys the
  two components agree with the release under the ruling. The script
  counts one 2090, preserves September and keeps 45, 24 and 34 early
  years. Strict R4 served 8,527 rows cold and warm. An unknown month
  produced `CalledProcessError` with the offending label on stderr.
  Modern Q3 membership agrees across script and YAML.
- Tanzania `shocks_parquet` — OK (§§2,5) under the explicit command-line
  selector. The three prepared files remained byte-identical. The five
  enrolled tables retained their recipes under both ordinary and flagged
  commands. All five rejected a further Makefile mutation.
- The hosted base and these country edits served identical cold and warm
  frames for Malawi (268,220) and Tanzania (45,656). The combined
  Feature also matched (313,876). The two generated subset regressions in
  `test_gh1957_malawi_tanzania_shocks.py` expose duplicate replay in
  `country.py` at the §2 pin. They require the shared reader change.
