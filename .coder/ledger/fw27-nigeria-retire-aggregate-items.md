# Prior-art ledger — fw27 retire Nigeria `aggregate_items.json` in favor of `categorical_mapping.org` (GH #787)

## §1 Task

Implement maintainer ruling on GH #787 item 2 (2026-12-27):

- Repoint Nigeria's legacy `aggregate_items.json` consumers (`Nigeria/_/food_quantities.py`, `Nigeria/_/unitvalues.py`, and the notebook recipe in `Nigeria/_/demands.org`) to read `{Preferred Label -> Aggregate Label}` from `Nigeria/_/categorical_mapping.org` (`#+NAME: harmonize_food`) via `lsms_library.local_tools.df_from_orgfile`.
- Delete `lsms_library/countries/Nigeria/_/aggregate_items.json` so Nigeria has a single authoritative `Aggregate Label` mapping (eliminating the stale `Ogbono` bucket that contradicted R16a's `Unground Ogbono` / `Ground Ogbono` split and 25 other outdated bucket spellings).
- Update `Nigeria/_/CONTENTS.org` to record the retirement, leaving `Nigeria/_/nonfood_expenditures.py` untouched so its table cache hash does not move for a historical docstring comment.

## §2 Existing machinery

- `lsms_library/local_tools.py`: `df_from_orgfile(path, name='harmonize_food')` (already imported in `Nigeria/_/nigeria.py`, so `framework_imports_fingerprint` for Nigeria is unchanged).
- `lsms_library/countries/Nigeria/_/categorical_mapping.org`: `#+NAME: harmonize_food` (190 `Preferred Label -> Aggregate Label` mappings, 0 conflicts after PR #1961 R16a).
- `lsms_library/countries/Nigeria/_/food_quantities.py` & `unitvalues.py`: legacy Makefile-only wide-table aggregators (not declared in `Nigeria/_/data_scheme.yml`; `Country('Nigeria').food_quantities()` is runtime-derived from `food_acquired`).

## §3 Verification plan

- Verify `0 / 601` country, `0 / 1642` wave, `0 / 55` `@build_transform`, and `0 / 38` `framework_imports_fingerprint` hashes move against `dd106b34376313c8d9856302c752f017b5c80c5b`.
- Add unit test `tests/test_gh787_nigeria_retire_aggregate_items.py` verifying:
  1. `Nigeria/_/aggregate_items.json` is absent from the tree and no tracked source under `lsms_library/countries/Nigeria/` opens it.
  2. Executing the `harmonize_food` loader and running `food_quantities.py` / `unitvalues.py` in an isolated `tmp_path` maps `Unground Ogbono -> Unground Ogbono`, `Ground Ogbono -> Ground Ogbono`, `Rice--local` + `Rice--imported` -> summed `Rice`, and `Maize (shelled, on the cob)` + `Maize (unshelled, on the cob)` -> summed `Maize`.
