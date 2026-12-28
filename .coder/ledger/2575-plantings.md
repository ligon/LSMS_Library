# GH #2575 · Planting questions across surveys

**Search tier used** — ripgrep and git history. This ledger covers the shared
feature, tests and guide. Country ledgers cover source files, keys and decisions.

## §1 Task, restated

Extend Uganda's registered `plantings` table to cover crop lines with direct
questions on planted area, stand or coverage. Add the table to the shared
feature vocabulary when three countries declare it. Keep a field's total area,
area devoted to a particular crop and ordinal coverage answers distinct.

## §2 Existing machinery

| Symbol | File | Use and existing checks |
|---|---|---|
| `plantings` | `lsms_library/data_info.yml`, Index, sentinels and Columns | Preserve the full key and required area columns. See `tests/test_gh2293_uganda_plantings.py`. |
| `Feature.__call__` | `lsms_library/feature.py` | Use the country index and union of provider columns. See `tests/test_feature.py` and the Feature audit. |
| `_harmonize_country_frame` | `lsms_library/feature.py` | Extend retention of structural blanks alongside the consumption convention fields. See [#2471](2471-required-columns.md). |
| `feature_vocabulary` and `build_matrix` | `lsms_library/coverage_matrix.py` | Use the existing three-country rule in `tests/test_feature_vocabulary.py`. |
| `audit_uneven_plot_areas` | `lsms_library/quantity_audit.py` | Retain the existing scope for measured whole plots. See `tests/test_gh2354_site_q_aggregate_text.py`. |
| `plantings_for_wave` | `lsms_library/countries/Uganda/_/uganda.py` | Retain plot reading, visit, line identity and omissions. See [#2293](2293-uganda-plantings.md). |

## §3 Definitions and conventions in force

See [STANDING.md](STANDING.md) §3, [plot keys](crop-production-plot-id.md),
`lsms_library/data_info.yml` under `plantings` and the three countries'
`_/CONTENTS.org` entries. The Uganda visit lettering changes between rounds.
The Ethiopian post-planting field roster has a different key and reference
period from household Section 12C. Malawi records rainy and dimba seasons
and has a separate panel component.

## §4 Invariants and assumptions

- Preserve the canonical `(t, v, i, plot_id, j, season, planting_obs)`
  index and the leading country level on `Feature`. Account for unavailable
  identity using the existing index rules. Never aggregate unknown plots.
- A mixed stand can have a missing percentage. A pure stand can list several
  crops. Keep the recorded stand, whole-plot response, percentage or category
  separately. Retain contradictory, blank and zero answers.
- Preserve Uganda's existing outputs and checks. Surveys that ask about stand
  alone must still expose typed, empty `PlotAreaPlanted` and `AreaUnit`.
- As in [STANDING.md](STANDING.md) §4, compare both cached and fresh results
  and report the cost of a change in build inputs.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Country and pooled roster | Extend the existing table | The key already separates multiple crop lines per plot and visit. |
| Stand and percent | Reuse `intercropped` and `percent_planted` | These support direct mixed or pure responses and actual percentages. |
| Coverage category and screen | Add optional fields | A category, a routing question and a percentage answer different questions. |
| Area | Keep the whole-plot fields and units | A parcel held, field occupied or crop harvested gives no direct measure of an entire plot planted. |
| Empty area columns | Extend the retention set for `plantings` alone | Mark the local questions optional per `tests/test_table_structure.py`. The country reader supplies typed blanks and `Feature` keeps both even with no measured country in the selection. |
| Discovery | Register `plantings` in the vocabulary | The three providers meet the existing coverage threshold. |

## §6 Open questions for the human

None for this shared change. The maintainer approved the coverage expansion
and preservation of survey-specific responses on 28 December 2026.

### Phase 3 — verification

Verify the original country tables, single-wave calls, reversed country order,
missing columns, every provider wave and the undeclared cells. Confirm the
unchanged Uganda examples and source-line results in the country tests.
