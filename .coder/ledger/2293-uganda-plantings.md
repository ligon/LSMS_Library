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
- `plot_features.Area` is hectares and its `AreaUnit` is the unit before conversion. Here
  `AreaUnit` is the unit the area is in.
- `season` is the visit (GH #2151).

## §4 Invariants

- One row per roster line. No reducer: a repeated line stops the build.
- `(t, i, plot_id, j, season)` is not unique, because Coffee has several codes. The code is
  in `production_obs`.
- The area is the plot's. The screen judges it once per plot and visit.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| the table | new | `crop_production` has harvest lines only, `plot_features` parcels only |
| `production_obs` | reuse | the level already carries `reported:crop_code:<n>` in Nigeria |
| one area per plot | guide recipe | one `groupby().first()`; no function needed |

Readers of `production_obs` in the package (`crop_valuation`, `comparable_sets`,
`quantity_audit`, `nigeria_harvest`): each is reached for `crop_production`,
`crop_disposition` or `plot_inputs` by name. None reads `plantings`.

## §6 Open questions for the human

The five choices in the PR text.
