# Prior-Art Ledger — Uganda seed use (GH #2252)

Search used git and ripgrep.

## §1 Task

Keep the crop-level AGSEC4A and AGSEC4B seed-use answer as the optional
`Applied` boolean on Uganda `plot_inputs` rows in 2011–12 through 2019–20.
Keep the existing input rows and quantities. Use the existing `seed_kg`
record of contributions, nil amounts and omissions.

## §2 Existing machinery

| Path | Decision |
|---|---|
| Uganda/_/uganda.py, `INPUT_COLMAPS`, `_recode_yes`, `plot_inputs_for_wave` | Reuse visit-specific reads, unknown-column errors and reported boolean decoding. |
| `_input_seed_crop_labels`, `_missing_plot_observations`, `_seed_visit_b_repeats` | Preserve labels, the observation key and the existing re-listing exclusion. |
| Uganda/_/data_scheme.yml, lsms_library/data_info.yml, `index_info.plot_inputs` use-answer notes | Declare the existing optional boolean locally. |
| transformations.py, `_partial_plot_record`, `seed_kg` | Reuse G11 as shipped. A converted quantity contributes even with a No answer. |
| tests/test_gh1988_uganda_seed_visit_b.py, test_gh637_uganda_seed_reducer.py, test_partial_input_plots.py | Preserve the literal column pin, distinct visits, unit and purchase reductions, eligibility and G11 counters. |

## §3 Definitions

See STANDING §3, Uganda/_/CONTENTS.org GH #872, #1988 and #637,
`sweep-input-partial-20261220` (G11) and `sweep-uganda-rulings-20261220`
(U4 and U7). The answer belongs to one crop on one visit. It says
nothing about intercropping or use of other inputs on the plot.

## §4 Invariants

See STANDING §4. The 2015–16 visit B quantity variable has an anomalous
name. The 2009–10 and 2010–11 seed rows have no measured quantity.
Unknown plot keys carry separate observations. Keep a No row even where
its quantity is positive. A missing answer never admits a row, and
neither does an explicit answer on its own.

## §5 Reuse decision

Add the flag beside the existing seed payload and require unanimous
answers on its exact group. Leave the `Purchased` consensus and the
`Improved` reduction independent. No change in the shared transformation.

## §6 Decisions

The 2026-12-27 approval retains both answers on eleven contradictions.
Mixed groups, including an answer alongside a blank, remain unrecorded.
Answers on non-seed and earlier-wave lines remain unrecorded.

### Phase 3 — verification

- `INPUT_COLMAPS` and `plot_inputs_for_wave` — OK (§§2–5). Direct reads
  of all ten question columns reproduce the answers on 93,212 retained seed
  lines. Opposite answers within one plot and across visits stay distinct.
  The 104 mixed groups include 102 with a blank.
- `Applied` — OK (§§1–4). Country and Feature agree on all 149,278 rows
  and seven columns. All six earlier columns and their index match the
  development build, as do the other Uganda tables.
- `seed_kg` and the guide — OK (§§5–6). The 29,593 totals are unchanged.
  Of 35,871 blank quantities, 35,075 have a No answer. Four positive
  quantities with No and no conversion also count as nil. The other seven
  positive quantities with No keep contributing.
