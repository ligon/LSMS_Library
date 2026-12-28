# Prior-Art Ledger — ws27 Part A: Country-Preserving Transforms, Pooling Opt-Ins & Visualizations

**Search tier used:** ripgrep + git + AST/source audit + full `KEEPS` probe at base `074d8c43e6999adb02b842e5cfc34bef47232bc7`.
Inherits [STANDING.md](STANDING.md), [charter-global-household-ids.md](../charter-global-household-ids.md), [pooled-country-transforms.md](pooled-country-transforms.md), [1159-pooled-reducers.md](1159-pooled-reducers.md), [1475-country-crop-transforms.md](1475-country-crop-transforms.md), and [1616-tlu-country-grouping.md](1616-tlu-country-grouping.md).

## §1 Task, restated

Complete Part A of the signed-off Workshop Charter (`D4`, `C1`, `C4`, `C5`, `C6`) on top of `lsms_library/_pooled.py` (GH #2481):
1. Close the remaining country-handling defects uncovered by probing all `KEEPS` functions at `074d8c43e`:
   - `median_price_valuation` remains a single-pass, country-aware resolver so its whole-frame `attrs['sold_quantity_conversion']` count dictionary (GH #2138) stays flat; when a single-country frame carries `'country'` on its index/column without `attrs['country']` (e.g. a 1-country `.xs(..., drop_level=False)` slice of `Feature('crop_production')`), it populates `attrs['country']` on its working copy so `_sold_kg_factors` resolves shipped `attrs['unit_kg']` (such as Ethiopia's 100 kg quintal; compare the bare `.xs('Ethiopia', level='country')` observation in `pooled-country-transforms.md:62-66`), and validates side `kg_qty` Series against duplicate or un-country-qualified indices.
   - `food_kg_factors`, `food_acquired_valued`, `median_price_valuation`, `asset_index`, `anthropometry_zscores`, `rcsi_phase` (which prefers `'rCSI'` and otherwise requires a single unambiguous non-`'country'` score column), `crop_valuation.sale_kg_check`, `crop_disposition.summary`, and `quantity_audit` (`implausible_quantities`, `implausible_purchases`, `survey_kg_price_factors`, `reported_kg_factor_price_factors`) validate non-null, non-blank `country` labels via `country_codes` whenever `country` is present.
2. Add explicit `pool_countries: bool = False` opt-ins (`D4`) on `conversion_to_kgs`, the four cross-household estimators (`food_kg_factors`, `food_acquired_valued`, `median_price_valuation`, `asset_index`), and `lorenz_curve`: default `False` partitions per country on the four estimators whenever `has_country(df)` and refuses multi-country frames on `conversion_to_kgs` and `lorenz_curve` (unless `by='country'`), while `pool_countries=True` permits cross-country pooling without merging colliding `(t, i)` households or sub-national `(country, v)` / `(country, geo)` geography, keeping cross-country `Metrology` / valuation / wealth / inequality analyses open.
3. Fix `visualizations.lorenz_curve` and `population_pyramid` (`C4`, `D4`):
   - Preserve `'country'` in `_sum_to_households` and `lorenz_curve`'s household-frame duplicate check / index (`('country', 'i', 't')`) so `by='country'` works on both item-grain `Feature('food_expenditures')` and household-grain frames even when `(i, t)` collide across countries.
   - Refuse monetary frames carrying `> 1` distinct non-null `currency` code on a single curve (`ValueError` directing callers to `numeraire=` / `ll.convert()` or `by='country'`), and support `pool_countries=True` when rows share a single verified `currency` code.
   - Validate non-null `country` in `population_pyramid` even when `by='country'`.

## §2 Existing machinery (reuse decisions)

| Symbol | Anchor at `074d8c43e` | Role & existing tests | Decision |
|---|---|---|---|
| `has_country`, `country_codes`, `is_pooled`, `is_record`, `per_country`, `refuse_pooled` | `lsms_library/_pooled.py:31-214` | Shared country splitter, side-input slicer, and pooled refusal (`tests/test_pooled_country_transforms.py`) | **Reuse directly** across `median_price_valuation`, `anthropometry_zscores`, `rcsi_phase`, `visualizations`, and null-`country` guards |
| `test_every_option_is_handed_on` | `tests/test_pooled_country_transforms.py:609-622` | AST check enforcing that every `per_country(fn, ...)` call forwards every parameter of `fn` | **Respect & preserve** (forward `pool_countries=pool_countries` on every `per_country` call where added) |
| `_sold_kg_factors` | `lsms_library/transformations.py:11646` | Resolves sold-unit kg conversion using `df.attrs['country']` / `unit_kg` | **Reuse** directly inside single-pass, country-aware `median_price_valuation` (preserving whole-frame `attrs['sold_quantity_conversion']`) |
| `visualizations._sum_to_households`, `lorenz_curve`, `population_pyramid` | `lsms_library/visualizations.py:227, 560, 819` | Household spending reduction and Lorenz / pyramid plotting | **Extend** to preserve `'country'` in household grain, validate non-null `country`, enforce single-currency homogeneity, and support `by='country'` on long frames + `pool_countries=True` on shared-currency frames |

## §3 Definitions & conventions in force

- Citations: `.coder/ledger/STANDING.md` §§3–4, `.coder/ledger/pooled-country-transforms.md`, `AGENTS.md` §"What a kg-factor edit costs in caches".
- Two-tier index contract (GH #1475 + GH #2481):
  - **Reducers (`rows=False`)**: when `has_country(df)`, validate non-null `country`, promote `country` if a column, and return `'country'` as `index.names[0]` (for 0, 1, or N countries; never fabricated from `attrs['country']`).
  - **Row-aligned transforms (`rows=True`)**: when `has_country(df)`, validate non-null `country`, partition per country by default (`pool_countries=False`), and preserve `out.index.equals(df.index)` (or `df[served].index` under `serve_waves=`) so 1-to-1 series arithmetic aligns identically with `df`.

## §4 Invariants & cache impact

- Standard country-less single-country calls preserve output values and dtypes, subject to three intentional bug-fix/determinism refinements: (1) `asset_index` canonically orders both household rows and asset-type columns `j` by type-aware string keys prior to standardization (`mean`/`std`) and `PCA(..., svd_solver='full')`, and tie-breaks orthogonal (`|corr| <= 1e-12`) asset-count orientation on the first non-zero loading, so unordered `Categorical` household/item orders (including mixed `int`/`str` keys such as `1` vs `'1'`, and tied-eigenvalue matrices) and matrices where scikit-learn previously chose `covariance_eigh` ($\sim 10^{-14}$ solver noise when $\lambda_1 > \lambda_2$ and $|corr| > 10^{-12}$, or sign/basis ambiguity under zero asset-count correlation or $\lambda_1 = \lambda_2$) or randomized SVD (`max(n_samples, n_features) > 500`) produce deterministic order-invariant exact scores; (2) `food_acquired_valued(..., 'own_price')` keeps non-string and string household IDs (`1` vs `'1'`) distinct rather than conflating them; and (3) `food_kg_factors` corrects `baseline_refused_spread` / `attrs['kg_factor_baseline_gate']` diagnostic reporting when every candidate item exceeds `baseline_max_spread` (rather than reporting zero refused rows when no surviving control item remains).
- `0 / 57` `build_transforms_fingerprint`s move (`tests/test_build_transform_hash.py`).
- Editing `food_kg_factors` in `transformations.py` moves `framework_imports_fingerprint` strictly for `{Ethiopia, GhanaLSS, Uganda}` (`3 / 38` `fwimp`; `93 / 603` country hashes; `421 / 1,648` wave hashes) and **0** hashes for all other 35 countries.
