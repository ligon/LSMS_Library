# GH #2293: Uganda planted area and crop share by visit (`plantings`)

**Search tier used:** ripgrep + git. No GitNexus index here.

Requested by Sue for AgWelfare. Base: development 4c6257649.

## §1 Task, restated

Serve Uganda's plot-crop roster (AGSEC4A, AGSEC4B) for 2018-19 and 2019-20 as a new
registered table: the plot's planted area, its crop stand and the crop's share, by visit.

## §2 Existing machinery

| symbol | path | use |
|---|---|---|
| `_plot_key`, `_format_agsec_hhid`, `_crop_label_map`, `_to_int_code`, `_require` | `Uganda/_/uganda.py` | reused, so the keys join to `crop_production` |
| `CROP_VISIT_REFERENCE` | same | what `season` A and B mean |
| `inter_lookup` in `crop_production_for_wave` | same | the same stand question, joined to harvest lines. Unchanged |
| `_screen_cells`, `_SCREENED_COLUMNS` | `lsms_library/quantity_audit.py` | extended |
| `2018-19/_/plots.py` | Uganda | legacy, area times share. Unchanged |

## §3 Definitions in force

- `intercropped` and `percent_planted` keep the meaning they have on `crop_production`.
  Never renormalised (`lsms_library/data_info.yml`).
- `plot_features.Area` is hectares and its `AreaUnit` is the unit before conversion.
  `PlotAreaPlanted` and `AreaUnit` follow it, with the same constant (`HECTARES_PER_ACRE`).
- `season` is the visit (GH #2151).

## §4 Invariants

- One row per roster line. No reducer: a repeated line stops the build.
- `(t, i, plot_id, j, season)` is not unique, because Coffee has several codes. The code is
  in `planting_obs`.
- The area is the plot's. The screen judges it once per plot and visit.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| the table | new | `crop_production` has harvest lines only, `plot_features` parcels only |
| `planting_obs` | new level | one `*_obs` level per table (`production_obs`, `labor_obs`, `input_obs`), so one name means one thing |
| one area per plot | guide recipe | one `groupby().first()`; no function needed |

Registered in `index_info`, the level glossary and `missing_level_sentinels`, as the other
three are. No Python code names it outside `uganda.py`: the quantity screen judges plots, so
its report does not need the crop line.

## §6 Open questions for the human

How impossible areas are served. The maintainer decided the name `plantings`, hectares and the two waves
on 2026-12-23.

## §7 Verification (2026-12-23, savio3 node, private data roots, `8fd0fcd74` against development `490f2beb8`)

- Rows served: 8,776 and 7,063 in 2018-19, 8,429 and 9,356 in 2019-20, equal to the raw
  rosters. Cold, warm in the same process and warm in a new process are equal. The `make`
  backend, a one-wave request, `Feature` and `market='Region'` serve the same rows. A wave
  without the table gives 0 rows. `v` is never missing.
- Every other Uganda table built (31) is frame-equal to the base.
- The new Makefile rule moved the reviewed Makefile digest under `Independent Wave Leaves` in
  `data_scheme.yml`, which had turned off the direct one-wave build of `plot_features`.
  Renewed: the rule adds the `plantings` target and changes no `plot_features` recipe.
- Cache: 0 of 51 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`. All
  32 Uganda country hashes move, and no other country's (32 of 579 country, 256 of 2,436 wave).
- `LSMS_QUANTITY_STRICT=1` raises for 2018-19 and not for 2019-20.
- Ten code changes were tried on earlier commits of the branch: a lost code, swapped stands,
  pure stands filled with 100, a wrong unit factor, extremes dropped, a wrong share column, and four on the screen. The new tests fail on each.
- The area was first served in acres and moved to hectares on the maintainer's decision. The
  quantity screen names the same four plots. The 90th percentile (1.5 acres, 0.61 ha) is now
  under the screen's one-unit floor, so the bar is 100 ha (247 acres) and was 150 acres. No
  plot lies between the two; the next largest is 100 acres.

## Review follow-up (2026-12-23)

- The screen's warning counts plots, not crop lines. A `plantings` report carries
  `counted` and `n_judged` for this; `rows` keeps its meaning.
- Seven plots of 60 to 100 acres are served and not flagged: the guide and `CONTENTS.org`
  say so. No served value changed.

## 2011-12, 2013-14 and 2015-16 (2026-12-24, base development `e6b0f78b5`)

Built as planned for the coordinator; the three choices are the maintainer's to confirm.

| quantity | decision | reason |
|---|---|---|
| builder | `plantings_for_wave` extended with `source_refs` | without it (2018-19, 2019-20) every irregular line still stops the build |
| line without parcel or plot | `unknown_plot` (`_plot_key`) | canonical sentinel, used by `crop_production`, `plot_inputs`, `plot_labor`, `crop_disposition` |
| line without crop, or code 0 | `unknown_crop` | canonical sentinel; `crop_disposition` and, for code 0, `plot_inputs` use it |
| repeated identity | `/row:<source>:<position>` on every member | the `*_obs` rule in `data_info.yml`, and `crop_disposition_for_wave` |
| code 790 | `Watermelon` in `harmonize_crop` | the files' value label; the spelling of Uganda's food table, Nigeria, Ethiopia, Guatemala and Togo |
| uneven areas | served as recorded, `UnevenPlotAreaWarning` | nothing in the file says which is right; on the read path, so it is told on a warm read too |
| one area per plot | guide recipe: plots with one distinct answer, not `unknown_plot` | `first()` picks one of several answers by row order |

- `plot_inputs.j` moves on 11 seed rows, `790` to `Watermelon`. That is the one change to another table.
- The registry has no "not served" route for this table: `load_not_served` belongs to
  `farm_participation`. 2005-06's reason is in `CONTENTS.org` and the guide.

## 2009-10 and 2010-11 (2026-12-24, a commit of its own)

| quantity | decision | reason |
|---|---|---|
| codes 910 to 950 | left out, 1,678 lines, `Uganda::plantings::land-use-lines-left-out` | no crop; no later round lists them |
| codes 960, 990 | served | planted or other trees; the code list names natural forest trees apart |
| line with a crop and no answer | served, answers NA | 2018-19 and 2019-20 serve theirs; in 2009-10, 226 of the 253 have a harvest line. The plan had left them out |
| line with no crop and no answer | left out, 3,689 lines of 2009-10 | says nothing about a planting |
| codes no list has (2009-10 visit B only) | `unknown_crop`, code kept in `planting_obs` | as `crop_disposition`; `plot_inputs` serves the code itself |

To undo it on #2452, before 2005-06 was added: `git revert 4aa2dba87 0b4d75215`, the text correction
and this commit together. Since the merge of development `555f16471` that has one conflict, in
`.github/pr_data_shards.json`: keep the line of `test_gh2291_malawi_household_residence.py` and one
line of `test_gh2293_uganda_plantings.py`, with either time. The table then serves five rounds,
2011-12 to 2019-20, as before the commit.

## 2005-06, corrected after review (2026-12-24)

The first text left 2005-06 out because its area is "fallow included". That was wrong: the
manual gives fallow a line of its own, the file has those lines (1,792 and 1,759 with codes 910
to 950), and the manuals of 2005-06 to 2019-20 define the area in the same words. The real
differences are the form's question, two areas at visit B and a harvest without plots. They
are in `CONTENTS.org`.

## 2005-06 served (2026-12-24, approved by the maintainer that day)

| quantity | decision | reason |
|---|---|---|
| area of visit B | `a4bq3b`, the farmer's estimate | the holder's estimate is what every other round asks for |
| GPS area `a4bq3a` | not served | one visit of one round; on 12,667 of 15,408 crop lines |
| land-use lines | left out by code, as in 2009-10 and 2010-11 | one rule for every round |
| land use written out, code missing, not in the list, 0 or 890 | left out, 13 lines (7 of 2005-06, 6 of 2011-12), by a list of five texts | "Other Crop" says nothing against the text; none has a harvest. Five of the six of 2011-12 have a planting date, always January, and five a harvest line "still immature"; all six say no seed was used, so the dates look filled in |
| "forest" under 890, 2015-16 | served, 2 lines | a judgement: "forest" can mean planted trees, which the table keeps (960, 990); one line also has a sold harvest |
| codes no list has | `unknown_crop`, both visits | as 2009-10 visit B |
| 558 blank lines of visit B | left out and registered | no crop, area, stand or share to serve |

The builder needed a column map and two entries in `_PLANTING_UNLISTED_CODES`. The text rule is new and also takes six rows of 2011-12.
