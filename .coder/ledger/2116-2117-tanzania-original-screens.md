# Tanzania original NPS plot shares, harvest areas and family days (#2117, #2116)

Search tier used was ripgrep and Git at `60ea6d443`. Country paths start at
`lsms_library/countries/Tanzania`. This review inherits [STANDING.md](STANDING.md),
[the source ledger](2097-tanzania-nps-agriculture.md), [plantings](2575-tanzania-plantings.md),
[plot labor](2097-tanzania-plot-labor.md) and [Tier A](2158-tanzania-tier-a.md).

## §1 Task

Check what the original 2A/B, 3A/B and 4A/B questionnaires support in
rounds 1–4, separately for Refresh and Extended. Distinguish counts of
answers, section 1 worker links, source rows and served observations.
Protect the published treatments while the meaning of a day answer and the disposition of
extreme acreage ratios are open.

## §2 Existing machinery

| Symbol and location | What it checks | Existing tests |
|---|---|---|
| `WaveSources.read`, `lsms_library/source_access.py:369`, `examples/tanzania_nps_agriculture.py:41,200,305` | Native release, reported acres, example share and worker slots | `test_gh2097_tanzania_nps_agriculture.py` |
| `_answers`, `_/tanzania_plantings.py:52`, `_/categorical_mapping.org:584–597` | Original codes, categories, off-route and missing responses | `test_gh2575_tanzania_plantings.py` |
| `derive_plot_area`, `round_plot_features`, `_/tanzania_nps_plots.py:369,500` | Screened hectares and their one roster season | `test_gh2097_tanzania_nps_plot_features.py` |
| `_round_columns`, `_round_columns_needed`, `_/tanzania_nps_crops.py:111,538` | Seasonal harvest gate and kg, excluding harvested area | `test_gh2097_tanzania_nps_crop_production.py` |
| `round_questions`, `_usable`, `derive_worker_day_mismatch`, `_labor`, `_inputs`, `_/tanzania_nps_labor.py:58–171` | Worker, raw and usable day slots and row marks | `test_tanzania_nps_labor.py` |
| `decode`, `lsms_library/missing_codes.py:900`, `gate_days`, `lsms_library/labor_days.py:77` | Labelled nonresponse and sums with explicit gates | `test_missing_codes.py`, `test_plot_labor_derivations.py` |

## §3 Definitions in force

Use [STANDING.md](STANDING.md) §3, `CLAUDE.md` on missing codes, derived
values and sample joins, and `lsms_library/data_info.yml` under
`plot_features`, `plantings`, `crop_production` and `plot_labor`. The
[form map](../../examples/tanzania_nps/fields.md) gives the seasonal
questions. See `_/CONTENTS.org` under #114, #2097, #2158 and #2575,
`_/derivations.yml:322–365,1058–1125`, and
[the crop ledger](sweep-tanzania-nps-crop-20261222.md) I15 and S2-Q5.

## §4 Invariants

- Follow [STANDING.md](STANDING.md) §4 and the Tanzania panel and
  multi-round guides. Preserve source positions and the original
  interview and plot keys. A join to descendant tracking lines multiplies
  observations. Use the round 3 correction and one panel walk only at
  the bridge to the served keys. Retain missing clusters.
- Use 2A for 4A and the unique union of 2A and 2B for 4B. A continuing
  plot can lack a seasonal plot row or an area on that row. Count every
  coded crop, including repeats. Keep both the whole-plot and fraction
  answers, even where their route precludes a share estimate.
- Ruling 13 withholds individual day reports of exactly 99 in round 1.
  Test worker pairing against recorded days before withholding.
  A zero can be a partial sum.
  Keep worker codes, hours, hired days and wages distinct. Count all
  source slots before the 3B population restriction.
- Section 1 supplies attributes only for a unique match. A worker without
  a roster match can report days. Keep the first and second R1 hired
  positions separate without assigning sex (#2106, #2655).

## §5 Reuse decision

Reuse the registered readers, flags and example. Extend synthetic checks
across their boundaries. The original farmer-acre ratio and the crop
ledger's comparison using screened plot area have different denominators,
routes and cutoffs. An aggregate replay can compare them without adding a
served column, changing an answer or extending a common quantity screen.
The shared day reducer has no survey-specific interpretation of 99.
Keep that decision in the existing Tanzania producer. In the example,
an empty series of valid household keys can select columns in pandas.
Use an explicit boolean row mask to preserve the left join.

## §6 Open questions for the maintainer

What editing specification explains the first-round concentration at 99
days? Is there evidence for any correction or additional reporting rule
for harvested acres? Keep both decisions open until supported.

### Phase 3 — verification

- `family_work` — OK (§§2, 4, 5). Both synthetic R1 seasons lost the
  worker column when the roster had no complete key at the base revision.
  The corrected example retains every slot with no matched characteristics.
- `test_99_is_a_cell_decision_before_any_family_sum` — OK (§4). Checks
  every suffix, including an ordinary sum of 99, partial and blank totals.
- `test_tier_a_worker_labels_and_day_pairing_have_different_scopes` — OK
  (§§2–4). R2 worker positions 37–42 per season lack a Tier A label.
  The pairing rule still treats worker number 99 as unlisted.
- `test_planting_flags_and_example_areas_agree_by_route` — OK (§§2–4).
  Covers the five releases, both rosters, routed share labels, overlap,
  withheld estimates and the fields read by crop production.
- `test_farmer_denominator_is_independent_of_gps_and_the_published_area_limit`
  — OK (§§3–5). Separates native acres and the positive, at most 2,500
  acre inputs of the registered area derivation.

The checks above use synthetic data. Native counts require the separate
authorized replay. Neither scientific question is settled by these tests.
