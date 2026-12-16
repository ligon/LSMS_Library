# Prior art for Malawi plot area, other livestock and seven-day hours (GH #1967)

Search used git and ripgrep at `41b106c9f`. Inherits [STANDING.md](STANDING.md).

## §1 Task

Apply the [2026-12-13 rulings B, C, E and F](https://github.com/ligon/LSMS_Library/issues/1967#issuecomment-7679931575)
to the five IHS3+ waves in one Malawi cache change. Keep the interpretation
of explicitly coded area units fixed pending #1977.

## §2 Existing machinery

Paths for local functions are under `lsms_library/countries/Malawi/_/`.

| Source at the base | Use and tests | Decision |
|---|---|---|
| `malawi.py:887–1112`, `plot_features_for_wave` | GPS-first hectares, farmer estimate and clamps. `test_gh1275_malawi_plot_features.py`, `test_gh637_malawi_first_sites.py` | Extend unit selection and disclose the blank-unit estimate |
| `categorical_mapping.org:914`, `malawi.py:5053–5164` | Code lookup, keep-filter and stock/flow reducer. `test_gh1435_malawi_livestock_blanks.py`, `test_gh1275_malawi_livestock.py` | Extend the shared 318 label. Keep all filters and sums |
| `malawi.py:5410,5670–5780` | `_sum_cols`, `_dummy_from_hours`, `_people_last7days_block` and `assemble_people_last7days`. `test_gh1275_malawi_people_last7days.py` | Reuse the sums and flags, make the age comparison nullable |
| `malawi.py:2899–2937,6523`, `2024-25/_/{plot_features,people_last7days}.py` | Retain IHS6 ownership and panel keys. Input reconstruction precedent in `test_gh1577_malawi_ihps_carried_strata.py` | Reuse cover and participant handling, return source names and native IDs |
| `lsms_library/derivations.py:383,615,728` | Registry, row summaries and raw-input API. `test_derivations.py` | Add two country records and optional canonical columns |
| `lsms_library/quantity_audit.py:551,2161` | Site Q includes named columns, per-wave references and the existing strict lever. `test_quantity_screen.py` | Add the three hours columns to the upper screen only |

## §3 Definitions and conventions

See STANDING §3, AGENTS.md “Derived Values” and “Site Q”, and
`lsms_library/data_info.yml:707–713`. `Area` is hectares. `AreaUnit` is
the “original survey unit before conversion to hectares”. The units of
`ag_c04c` are acres. `ag_c04b` qualifies `ag_c04a` only. Per
`CONTENTS.org:7311–7442`, the 2024–25 panel keys people on `id_code`,
IHS6 on `PID`, and IHS6 owns the 815 refreshment interviews.

## §4 Invariants

STANDING §4 governs access and ID conversion. Preserve measured GPS zero,
the 2,500-acre and 1,000-hectare upper clamps, explicit Other/invalid units,
cross-sectional prefixes, the R01/R02/R10/R16 keep-filter and missing
head counts. The legacy work eligibility marker is `hh_e02`, whereas
modern eligibility uses roster `hh_b05a >= 5`. An all-blank set of inputs
has a missing total. A recorded zero counts as an answer. Industry and
work indicators keep their own rules. No window, threshold or hours changes.

## §5 Reuse decisions

Reuse `ACRES_TO_HECTARES`, `_sum_cols`, `format_id`, the 2024 cover selectors,
shared mapping and table assembly. Neither the blank-unit acre assumption
nor the answered-activity sums had a registry key. Expose both operations
with resolvable functions and inputs indexed as the wave scripts index them,
leaving household re-keying to `Country.derivation_inputs`. A direct singleton
answer is not itself a multi-activity sum. Reuse Site Q’s positive-p90 rule,
without clipping hours or adding a 168-hour veto.

## §6 Open questions

The four decisions are settled. #1977 remains separate.

### Phase 3 — verification

- `derive_blank_area_unit_acres`, `BLANK_AREA_UNIT_KEY` and
  `plot_features_for_wave` — OK (§§2–5). All 64 assumptions join to Module C.
  GPS supplies 27 areas, the estimate supplies 37 and one estimate is zero.
  The declared source unit corrects 143 labels.
- `harmonize_species` and `_WAVE_SPECIES` — OK (§§2, 4). The shared 318 label
  admits 458 additional rows with the stock gate. All 461 Other records
  match the raw R1 fields.
- `_hours_fields`, `derive_partial_sum_hours`, `_summed_hours_rows`,
  `PARTIAL_SUM_HOURS_KEY`, `_people_last7days_block`,
  `assemble_people_last7days` and the 2024 `_half` — OK (§§2, 4, 5).
  The existing sums and indicators match the base. Unknown age survives
  on 674 people with hours. Stock finalization omits 264 additional
  all-null records.
- `_PLOT_HOURS_SOURCES`, `_plot_hours_sources`,
  `inputs_blank_area_unit_acres`, `inputs_partial_sum_hours`,
  the two registry entries and optional schema declarations — OK (§§2–5).
  Keyed inputs match the served rows for all five waves. With no derivation
  a synthetic write and read through the country cache gate keeps the
  original schemas.
- Site Q `_SCREENED_COLUMNS`, `audit_quantities`, `_reports_for`,
  `_format_offender` and `_format_quantity_report` — OK (§§2, 4, 5).
  The existing high-tail rule reports 86,333 farm and 7,000 wage hours.
  The strict audit summary includes no household or person key.

### Independent review of 6c46bae07

The modern roster halves in `2016-17` and `2019-20` supply Module B
directly (`_/people_last7days.py:34–46`). A guard on the entire age
column would silently convert a schema failure in one half to missing
eligibility, even when the other half supplies the column. The 2024–25
driver already checks its fields. Retain the direct `hh_b05a` lookup
from the base and apply the nullable comparison to its values. Exercise
both halves with blank cells and with the column removed.

The hours diagnostic applies across countries. Niger's `_/CONTENTS.org`
(GH #877) documents average weekly hours for 2011–12 and 2014–15.
Use the survey's reference period in the warning and keep the
comparison within each activity, country and wave.

The generic upper comparison can name positive infinity as an outlier
even though `_cell_references` excludes it from the reference. The new
hours screen must exclude nonfinite answers from both steps, as
documented in `audit_quantities`. Keep a finite high value beside
the infinities to verify that the report still identifies it.

### Plot trace and the first usable estimate

The held Module C keys with a plot ID are unique (GH #637 and the
native checks above). With a repeated key, `plot_features_for_wave`
takes the first usable estimate. Filtering the raw rows for blank
units first can return an input from a later row when a coded answer
already won. Share the estimate conversion and select that first
usable raw row before checking the unit. Keep the GPS from the same
source row in the trace. The independently selected GPS field can
still supply the plot's `Area`.

### Distinguish a missing hours question from a skipped answer

The 2024–25 driver checks all seven modern hours fields. Older
drivers rely on `_sum_cols`, a shared reducer that skips absent
columns. In review, removing one activity column could leave a
tagged total that `inputs_partial_sum_hours` could never replay.
Use `_hours_fields` to check each layout before summing. Leave the
shared reducer and its other callers alone. A missing answer within
a present column still permits a partial sum.

### Preserve the GH #1190 source comparison

The full source comparison in `test_gh1190_selected_farm_carrier.py`
failed after the independent Module C and E changes. The diff against
`dc2144c84` has eight new helpers, three new constants and three changed
function bodies. Reuse the test's signature checks for the helpers,
require single literal assignments for the constants and project just
the three bodies back to the fixture. Keep the fixture, shared reducers,
seed carrier and livestock comparison intact. See
[`1190-selected-farm-carrier.md`](1190-selected-farm-carrier.md) §4.
