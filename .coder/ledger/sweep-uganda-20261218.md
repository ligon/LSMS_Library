# Prior-Art Ledger — Uganda ISA backlog sweep, 2026-12-18 (#1987, #1988, #1989, #2122, #2142, #2149, #2151, #2103, #2092)

> Per-task ledger. Inherits `STANDING.md` (§0), `CLAUDE.md` and
> `lsms_library/data_info.yml`; cites them rather than copying.
> Base: GitHub development `af21638a8` (merge of #2154). Branch
> `sweep/uganda-20261218`, one commit per issue.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server failed to
connect this session (`CONNECTION_CLOSED`); call-site sweeps are `rg`, change
scope is `git diff --stat`, per the CLAUDE.md substitution table.

## §1 Task, restated
Uganda's script-path plot tables (`crop_production`, `plot_inputs`,
`plot_labor`; all `materialize: make`, wave scripts
`Uganda/{wave}/_/{table}.py` calling builders in `Uganda/_/uganda.py`) leave
recorded answers unread or mislabelled:

- #1987: 2010-11 `CROP_COLMAPS` declares `month: None` for both visits although
  AGSEC5A/5B carry `a5aq6f` / `a5bq6f` (harvest END month, Jan..Dec labels).
- #1988: `plot_inputs_for_wave` reads seed from AGSEC4A only (season 'A'
  hard-coded); AGSEC4B (the B-visit plot-crop roster) is held in every wave.
- #1989: AGSEC4A seed-purchase Q10 (`a4aq10` / `s4aq10`, 1 Yes / 2 No) is
  wired only for 2009-10 / 2010-11; the header comment says no such question.
- #2122: 2019-20 organic / inorganic blocks carry a 1 Kg / 2 Lts unit column
  (`s3aq04a`, `s3aq14a`, `s3bq04a`, `s3bq13a`); the builder serves `u='Kg'`.
- #2142: 2019-20 family labour lives in two per-member rosters
  `Data1/Agric/AGSEC3A_1.dta` / `AGSEC3B_1.dta` (held, same release as
  `Data/Agric`); no family rows are served for that wave.
- #2149: `pd.api.types.is_categorical_dtype` (deprecated) in `_map_codes` and
  `_to_int_code`.
- #2151 / #2103 / #2092: documentation and a test deadline.
No derived table is touched; `_FOOD_DERIVED` / `_ROSTER_DERIVED` are not in
scope.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|------------------|--------------|---------|----------------------|
| `crop_production_for_wave` / `CROP_COLMAPS` | `uganda.py:2031` / `:2615` | reads AGSEC5A/5B per visit; `month` → `harvest_month` (1-12 mask) | `test_gh1204_*`, `test_uganda_crop_*` | reuse (config only) |
| `_require` / `CropColmapError` | `uganda.py:1957-1984` | a named-but-absent crop column raises | yes | precedent for #2122 unit guard |
| `plot_inputs_for_wave` / `INPUT_COLMAPS` | `uganda.py:2935` / `:3271` | 3A/3B fertilizer+pesticide blocks, 4A seed block, legacy de-dup reducer, #1119 crop relabel | `test_gh637_*`, `test_uganda_crop_markers.py` | extend (seed block over A and B) |
| `_missing_plot_observations` | `uganda.py:2918` | `row:<ref>:<pos>` for `unknown_plot`, else `unresolved_observation` | `test_gh637_*` | reuse for 4B |
| `_recode_yes` | `uganda.py:~2880` | 1→True, 2→False, else NA | indirect | reuse (Q10, 4B Q10) |
| `_input_seed_crop_labels` | `uganda.py:~2890` | #1119 crop labels from raw answers | `test_uganda_crop_markers.py` | reuse for 4B |
| `plot_labor_for_wave` / `LABOR_COLMAPS` | `uganda.py:4033` / `:3901` | per-source rows, known plots max-reduced | `test_uganda_plot_labor_flag.py`, `test_gh1120_*` | extend (roster input) |
| `_labor_persondays` | `uganda.py:3966` | rowtotal(missing) of one question's cells; flag==No → 0 only where positively No (#1250) | yes | reuse at member grain |
| `_labor_source_reference` | `uganda.py:3999` | sidecar-bound ref, called only when an `unknown_plot` row is eligible (lazy) | `test_gh1120_*` | not reached by roster rows (they raise instead) |
| `_format_agsec_hhid` | `uganda.py:984` | 2013-14 integer `HHID` → `H…` panel form; identity elsewhere | yes | reuse; #2103 comment cites it |
| `total_*_labor_days` | `transformations.py:7260-7331` | sum `PersonDays` to `(t, i)` | yes | downstream, measured; docstring "hired-only" goes stale (not edited: out of country scope) |
| `nitrogen_kg` | `transformations.py:7831` | `volume_as_mass=True` default counts a Litre as a kg | yes | downstream residual for #2122 |

Build-time consumers of the three tables: none (`rg` over `Uganda/_/*.py`;
`income.py` reads `earnings` / `enterprise_income`, `nutrition.py` reads
`food_quantities`). So every other Uganda table should be frame-equal to base.

## §3 Definitions & conventions in force
- `season` A/B is the VISIT (module) label, not a calendar season, in every wave:
  `Uganda/_/CONTENTS.org` "Other AGSEC5 2015-16 oddities" and the #1198 note
  ("A/B are module names, and the 2015-16 A module covers the second season of
  2014 while B covers the first season of 2015").
- `harvest_month` is the harvest END month, text carrier, optional:
  `lsms_library/data_info.yml` `crop_production` (≈ :1933-1954).
- `plot_labor` `PersonDays` for family in 2013-14 / 2015-16 is "the row-sum of
  the per-family-worker day cells of one question … NOT a cross-plot /
  cross-source aggregate": `Uganda/_/data_scheme.yml` plot_labor comment and
  the `_labor_persondays` docstring.
- Missing gate ≠ No (#1250): `_labor_persondays` docstring.
- Unknown plot keys: `_plot_key` → `unknown_plot`; `labor_obs` / `input_obs`
  carry the row coordinate (#1120 D3).
- Derived values: CLAUDE.md "Derived Values"; Uganda's registry
  `Uganda/_/derivations.yml` has no `plot_labor` / `plot_inputs` entries and
  canonical `data_info.yml` declares no `plot_labor.Derivation`.

## §4 Invariants & assumptions
- Any byte of `Uganda/_/uganda.py` or `data_scheme.yml` moves every Uganda
  table hash (`cmod=`, `cscheme=`); `CONTENTS.org` is excluded. Corpus outside
  Uganda must not move.
- `data_scheme.yml` "Independent Wave Leaves" sha256-pins the eight
  `plot_features.py` wave scripts (#1831). Editing `2013-14/_/plot_features.py`
  (#2103) requires repinning; a stale pin silently drops the wave from the
  publication path.
- The plot_inputs legacy de-dup reducer raises on distinct crop labels in one
  group (#1119); a new seed source must be run on all seven real frames.
- `test_gh1120_…::test_empty_axis_and_seven_driver_path_bindings` requires each
  wave's `_try` paths to equal its `source_refs` (keyed by the variable's last
  letter). Roster reads must not break it.
- 2019-20 roster keys are complete (0 null `hhid/parcelID/pltid`, probe
  `uga-probe2`), so no roster row reaches `_labor_source_reference`, whose
  `Uganda/{wave}/Data/` prefix check would reject a `Data1/` path.
- PR #2155 edits `CONTENTS.org` near :1246; do not touch that region.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 2010-11 harvest end month | reuse | config only; existing 1-12 mask resolves the one code 20 to NA |
| 4B seed rows | extend | same seed block, run per visit with its own map and source ref |
| 4A/4B seed `Purchased` | reuse `_recode_yes` | Q10 is 1/2 in every wave |
| 2019-20 fertilizer `u` | reuse the existing `unit` path + `harmonize_pesticide_unit` (1 Kg, 2 Litre) | codes match; a named-but-absent unit column raises like `CropColmapError` |
| 2019-20 family `PersonDays` | reuse `_labor_persondays` at member grain, then rowtotal(missing) per plot | mirrors the 2013-14 per-worker-cell sum and the #1250 gate; nothing new invented |
| visit → crop reference period | new (small dict + accessor) | #2151 asks for a tested mapping; no existing structure holds it |

## §6 Open questions for the human
- #2142: is a sum of the 2019-20 per-member roster answers a reported quantity
  (as the 2013-14 per-worker-cell sum is documented to be) or a registered
  derivation? Registering needs a canonical `Columns: plot_labor: Derivation`
  declaration (outside `countries/Uganda/`). Implemented as the former.
- #2122: on 2019-20 rows whose USE unit is litres, the purchase quantity
  (Q7/Q17, printed in kg) sits under the same `u`. Separate purchase-unit
  provenance needs a schema column (maintainer).
- #2151: 2009-10 and 2011-12 label both visits "first season"; mapping left
  unset there.

---
### Phase 3 — verification (fill at task end)
(pending)
