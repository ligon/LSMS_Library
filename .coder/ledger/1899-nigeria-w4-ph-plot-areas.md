# GH1899 -- Nigeria W4 `plot_features` 2019Q1: the 1,066 fresh post-harvest plot areas

**Search tier used:** ripgrep/grep + git floor (gitnexus not invoked). Base
`4412dbc44` (development). Inherits `STANDING.md`; cites `CLAUDE.md` and
`lsms_library/data_info.yml` rather than re-copying them. Line anchors are at
the base.

## §1 Task, restated

Ruling (@ligon, 2026-12-01, split from #587): under `t = '2019Q1'`, Nigeria W4
`plot_features` serves only the own post-harvest A1 rows whose GPS measurement
at that visit succeeded with a positive area (1,066: 493 with no prior area,
573 flagged remeasurements). It never serves the 6,254 rows whose only area is
the previous-visit preload `prefilled_gps_area`. W5 `2024Q1` stays parked
(#1900). W1-W3 keep serving every PH record; W4's narrower rule is a
deliberate difference that the code and documentation must say. The moved
post-planting area stays the default yield area for W1-W5 (#1701 ruling); W4
PH area becomes an alternative like W1-W3's.

Blast radius: one wave script (`2018-19/_/plot_features.py`), the PH adapter
module (`_/nigeria_ph_plot_features.py`), the Nigeria `data_scheme.yml`
declaration, `CONTENTS.org`, one docstring in `transformations.py`, two test
files, and the coverage snapshot row `latest.csv:1955`.

## §2 Existing machinery

| symbol | path:line | what it does | tested? | decision |
|---|---|---|---|---|
| `_SOURCES` | `Nigeria/_/nigeria_ph_plot_features.py:22-127` | W1-W3 PH A1 bindings: path, md5, bytes, raw operands, unit/acquisition cards | `tests/test_gh587_nigeria_ph_plot_features.py:66-78` | **extend** with a W4 entry |
| `admit_ph_plot_source` | same `:135-149` | refuses an unreviewed path or sidecar (md5/size/name) before any read | same `:81-102` | **reuse** unchanged |
| `ph_plot_features_for_wave` | same `:164-220` | key validation, metric area policy, `NativePH_<role>_<field>` operands | same `:105-180, :287-295` | **extend**: a W4 branch selects the fresh measurements; W1-W3 path unchanged |
| 1,000 ha cap | same `:196` | existing PP plausibility policy | same `:151` | **reuse** (no W4 row exceeds 6.23 ha) |
| `append_ph_plot_features` | same `:223-230` | appends PH rows after the PP block, refuses an unexpected PP quarter | via `_run_wave` `:183-232` | **reuse** unchanged |
| `SQM_PER_HECTARE` | `Nigeria/_/nigeria.py:2360` | 10,000 m^2 per ha | as above | **reuse** |
| `PH_QUARTER['2018-19']` | `Nigeria/_/nigeria.py:614-620` | `'2019Q1'` | -- | **reuse** |
| `plot_features_for_wave` | `Nigeria/_/nigeria.py:2446` | the PP block | per-wave builds | **unchanged** |
| W4 wave script | `Nigeria/2018-19/_/plot_features.py:1-45` | PP only, `t = 2018Q3` | -- | **extend**: append the W4 PH block exactly as W1-W3 do (`2015-16/_/plot_features.py:41-46`) |
| country concatenator | `Nigeria/_/plot_features.py` | reads each declared folder once and concatenates | `test_gh587...:298-324` | **unchanged** |
| managed Make target | `Nigeria/_/Makefile:152-169` | wave parquet depends on its own script | `.coder/ledger/587-nigeria-plot-managed-make-targets.md` | **unchanged** |
| `pp_ph_area_t` docstring | `lsms_library/transformations.py:6271-6300` | the default (moved PP area) and the direct PH alternative, run as printed | `tests/test_gh1460_yield_area_t.py:155-194` | **edit** prose and the `ph` list |
| `_area_on_harvest_rounds` | `transformations.py:6326-6347` | refuses an `area_t` target already served | `test_gh1460...:57-61, :190-194` | **unchanged**; its refusal now names 2019Q1 too |
| `bench/matrix.py --countries --features` | `bench/matrix.py`; `.coder/ledger/1898-1901-coverage-verdicts.md` §2 | feature-scoped additive regrade | `tests/test_coverage_matrix.py` | **reuse** |

## §3 Definitions and conventions in force

- PP/PH: one wave directory, two rounds, two `t`; PH = `PH_QUARTER`
  (`.claude/skills/add-feature/pp-ph/SKILL.md`; `Nigeria/_/nigeria.py:614`).
- `Area` is hectares; GPS m^2 / 10,000; >1,000 ha blanked
  (`Nigeria/_/CONTENTS.org` "Area conversion", `:2037-2049`).
- PH rows are own PH A1 records, not PP copies; raw operands survive as
  `NativePH_<role>_<field>` (`CONTENTS.org:4673-4705`; ledger
  `587-nigeria-ph-plot-features-repair.md` §4).
- W4 A1 unit authority: W4 PH interviewer manual §11M Q9-Q11 (success,
  reason, area read from the GPS device in square metres), BID p. 47, WB
  release dictionary F94 (#587 body, "Nigeria W4 post-harvest plot-area
  checkpoint, November 25"). The numeric range is not used to infer the unit.
- Default yield area for W1-W5 is the moved PP area (`CONTENTS.org:5356-5368`;
  #1701 ruling).
- `v` is joined from `sample()` at API time; not baked in (STANDING §4).

## §4 Invariants

- 2018Q3 (11,072 rows) and every W1-W3 block are frame-equal to base on the
  base columns; new `NativePH_W4_*` columns are NA outside 2019Q1.
- 2024Q1 serves nothing.
- No `Area` value comes from `prefilled_gps_area`; the preload is not carried
  as an operand either (the ruling bars serving it).
- Admission by path, md5 `403cdaf7873753d9ddcda41629c85778` and 6,197,653
  bytes precedes the read.
- Key validation covers all 10,961 source keys before the selection.
- Cache: any `_/*.py` or `_/data_scheme.yml` edit moves every Nigeria
  L2-wave and L2-country hash (`CLAUDE.md`, the `binp:` loop); a docstring
  edit in `transformations.py` moves no fingerprint (`_build_registry._norm`).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| W4 binding | **extend** `_SOURCES` | the admission and operand machinery are the tested path; the issue names it |
| fresh-measurement selection | **new**, inside `ph_plot_features_for_wave`, keyed by the W4 spec | W1-W3 have no such selection by design (`:167`); the ruling makes W4 differ |
| area conversion | **reuse** `SQM_PER_HECTARE` and the 1,000 ha cap | no local factor |
| W4 wave append | **reuse** the W1-W3 three-line block | same writer and concatenator |
| tests | **extend** `test_gh587...` and `test_gh1460...` | invented data; the real call is `requires_s3` |
| regrade | **reuse** `bench/matrix.py` feature-scoped, private `--snapshot` | as for #1901 |

## §6 Open questions for the human

- The issue's "other 2,640 keys" is an arithmetic slip: 10,961 - 1,066 -
  6,254 = 3,641 keys have neither a fresh nor a previous-visit positive area
  (887 failed attempts with no prior area, 2,754 not attempted). 114 of the
  6,254 preload-only rows are failed remeasurement attempts.
- `AreaUnit` for W4 PH rows: set to `square metres`, the unit of `sa1q11` by
  the manual; there is no native unit field, so `PHReportedAreaUnit` is NA.
- The new-plot caveat stays open: the published summary and manual disagree
  about whether genuinely new plots could be added, and the A1 file alone does
  not authenticate prior roster membership.

---
### Phase 3 -- verification

Checked against §2-§4, at `cf78ce291` (code) / `eeb45ecd6` (regrade), private
roots under `/home/coder/tmp/isa-agents/1899`:

- Reuse held: the W4 rows go through `admit_ph_plot_source`,
  `append_ph_plot_features`, the unchanged country concatenator and Make
  target; `Area` uses `SQM_PER_HECTARE` and the existing cap (blanks 0).
- Selection reproduces the A1 projection: 10,961 keys; 2,067 attempted;
  1,066 success, all positive; 1,001 failures, none with an area; 493 / 573
  split by `sa1q1a`; 6,254 preload-only; 3,641 neither (§6 correction).
- §4 invariants, measured base `4412dbc44` (non-git export) vs candidate
  (worktree), cold then warm: 2019Q1 serves 1,066 rows with keys equal to
  the fresh A1 keys and `Area == sa1q11 / 10000` exactly; other rounds equal
  to base on the base columns, new columns all NA there; 2024Q1 absent;
  `crop_production`, moved yields and W1-W3 direct yields frame-equal;
  refusal names 2019Q1; `Feature` assembles 57,469 rows, `v` missing 0; warm
  equals cold for every output.
- Cache: 24/24 Nigeria `_table_cache_hash`, 116/116 `Wave._input_hash`, 0/24
  btf; Uganda, Ethiopia, GhanaLSS 0.
- Tests: 81 pass on the candidate in the two edited files; 11 of them fail on
  base. Neighbouring source-only set 797 pass. `test_nigeria_yields_appear`
  (requires_s3) passes on the warm candidate root.
- Regrade: exactly `latest.csv:1955` moves, dropped -> sane 1,066.
