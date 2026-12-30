# Prior-Art Ledger — 2071-ghanasps-2017-crop-sales-channels (GH #2071)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`; cites it,
> `CLAUDE.md`, `lsms_library/data_info.yml`, and
> `lsms_library/countries/GhanaSPS/_/CONTENTS.org` rather than re-copying.

**Search tier used:** ripgrep + git floor (gitnexus not invoked in this
isolated dispatch worker).

## §1 Task, restated
Diagnose the extreme concentration of unweighted crop-sale value in GhanaSPS
`2017-18` `crop_production` (`70.03%` of `GHS 157.33M` across 3,490 positive
`Value_sold` rows in just 4 reports; `82.09%` in the top 10) at the native
Section 4O nine-buyer-channel grain (`2017-18/Data/04o_cropsalesstoresquestions.dta`),
before `ghanasps._sales_from_channels` sums channel values and drops channel
units. Deliver:
1. A full source-level and sibling-file diagnostic audit of Section 4O,
   verifying exact source-precision replay across `Wave`, `Country`, and
   `Feature('crop_production')(['GhanaSPS'])`, and documenting why
   `quantity_audit` is silent on `GhanaSPS.crop_production` (`Quantity_sold` /
   `Sale_price` require an explicit `Unit_sold` column).
2. A standalone, read-only, opt-in diagnostic module
   `lsms_library/_ghanasps_sales_audit.py` (unimported by runtime builders so
   `0` GhanaSPS cache hashes move) that extracts all 9 distinct buyer channels
   and screens channel quantities and unit prices against leave-one-out
   `(crop, sale_unit, channel)` and `(crop, sale_unit)` references
   (`min_ref=30`), emitting explicit structured alerts for extreme ratios
   (`>100x` / `>1000x`), thin references (`n < min_ref`), uncomparable units,
   incomplete `(quantity, unit, price)` triples, two-unit multi-channel sales,
   and unlinked sales — without mutating served values, inferring sold units
   from harvest units, blanket-recoding `10,000`, trimming by rank, or joining
   plots to `2013-14`.
3. Offline synthetic + `@pytest.mark.requires_s3` held-data regression tests
   in `tests/test_gh2071_ghanasps_crop_sales.py` and an updated audit section
   in `lsms_library/countries/GhanaSPS/_/CONTENTS.org`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `ghanasps._CROP_SALE_CHANNELS` | `lsms_library/countries/GhanaSPS/_/ghanasps.py:617` | Tuple of the 9 Section 4O buyer channels (`samecomm`..`other`) | `tests/test_ghanasps_crop_production.py` | **reuse** (same channel list/order) |
| `ghanasps._sales_from_channels` | `lsms_library/countries/GhanaSPS/_/ghanasps.py:839` | Computes `Value_sold = sum(q * p)` at source dtype precision and `Quantity_sold = sum(q)` only when all selling channels share one named unit equal to harvest `u`; drops channel unit columns | `tests/test_ghanasps_crop_production.py` | **reuse** semantics for exact replay (do NOT edit; `0` cache hashes moved) |
| `ghanasps.fold_other_unit` / `crop_label_map` | `lsms_library/countries/GhanaSPS/_/ghanasps.py:678,728` | Maps `harmonize_crop` and folds exact-match `Other` harvest specify text | `tests/test_ghanasps_crop_production.py` | **reuse** for harvest linkage |
| `quantity_audit._sold_reports` / `audit_quantities` | `lsms_library/quantity_audit.py:1055-1135` | Screens `Quantity_sold` and `Sale_price` ONLY when an explicit `Unit_sold` column exists (`# NEVER substitute harvest u`); silent on GhanaSPS `crop_production` | `tests/test_quantity_audit.py` | **cite** (do NOT relax `Unit_sold` guard) |
| `get_dataframe` / `all_dfs_from_orgfile` / `format_id` | `lsms_library/local_tools.py` | Sanctioned Stata reader, org-table loader, ID formatter (`STANDING.md §2/§4`) | yes | **reuse** |
| `_malawi_ihs5_price_review.py` / `_niger_diagnostics.py` | `lsms_library/_malawi_ihs5_price_review.py`, `lsms_library/_niger_diagnostics.py` | Precedent opt-in read-only review diagnostic modules unimported by runtime builders (`0` cache hashes moved) | `tests/test_gh2634_2635_*`, `tests/test_gh2592_*` | **pattern precedent** for `_ghanasps_sales_audit.py` |
| `Country._table_cache_hash` / `build_transforms_fingerprint` | `lsms_library/country.py`, `lsms_library/_build_registry.py` | Verifies zero build-closure coupling and zero cache-hash movement | `tests/test_build_transform_hash.py` | **reuse** for hash invariance checks |

## §3 Definitions & conventions in force
- **GhanaSPS `crop_production` grain & sales rule**: `lsms_library/countries/GhanaSPS/_/data_scheme.yml:471-594`, `GhanaSPS/2017-18/_/data_info.yml:393-524`, `GhanaSPS/_/CONTENTS.org:1722-1787`.
- **Single-precision `10,000` & top-4 concentration baseline**: `GhanaSPS/_/CONTENTS.org:1756-1787` (GH #1983, #2071, 2026-12-16): 4 `10,000` values in Section 4O (`orgssoldprice`, `othercommsoldquantity`, `traderssoldprice`, `traderssoldquantity`; 3 matched = `13.23%` of value); top 4 sales = `70.03%` of `GHS 157.33M` across 3,490 positive sales; only 1 of the top 4 carries `10,000`.
- **Plot ID is NOT a panel ID between 2013-14 and 2017-18**: `GhanaSPS/_/CONTENTS.org:1182-1208` (permutation null test: true pairing does not beat chance). Never join 2017-18 plots to 2013-14 on `(i, plot_id)`.
- **`04o_cropsalesstoresservices.dta` is NOT crop sales**: `GhanaSPS/_/CONTENTS.org:1321-1329` (tractor/plough hire and chemical application services; crop sales live in `04o_cropsalesstoresquestions.dta`).
- **Sold-unit discipline**: `lsms_library/quantity_audit.py:346-359, 1071-1074` — never infer `Unit_sold` from harvest `u`; unassessable rows must not fabricate a denominator.
- **Sanctioned IO & pandas 3.0**: per `STANDING.md §4`.

## §4 Invariants & assumptions
- **Zero cache-hash movement**: `_ghanasps_sales_audit.py` MUST NOT be imported by `ghanasps.py`, `country.py`, `__init__.py`, or any wave builder. Every `Country('GhanaSPS')._table_cache_hash(tbl, waves)` and `build_transforms_fingerprint` remains byte-identical.
- **Zero mutation of served values**: `GhanaSPS.crop_production()` (`Wave`, `Country`, `Feature`) stays identical (`6,428` rows in `2017-18`, `3,490` positive `Value_sold` totalling `GHS 157,334,818.674932`). No blanket `10,000` recoding, no rank trimming.
- **Source precision**: 6 of the 9 channel quantity/price pairs in `04o_cropsalesstoresquestions.dta` are Stata `float32` (`samecomm`, `othercomm`, `traders`, `orgs`, `coop`, plus `qty` of `contractors` and `agg`), so `q * p` in `ghanasps._sales_from_channels` runs in `float32` where both operands are `float32` (33 rows differ from `float64`, notably `#1`: `6435 * 6650 = 42,792,750 -> 42,792,752` and `#2/#3`: `7125 * 3325 = 23,690,625 -> 23,690,624`). Both `channel_value_source_prec` and `channel_value` (`float64`) are preserved.
- **No unit inference**: `sale_unit` comes exclusively from `<ch>soldunit` mapped through `harvest_units` (`pd.NA` when missing, `"Other"` when unspecified). Harvest `u` is attached only as `harvest_unit` for comparison.
- **No silent dropping of thin/uncomparable/incomplete rows**: positive sales with `Other`/missing unit or `n_ref < min_ref` (such as Rank #6 `Palm Nuts / Single / other` with `n_ref=0` and Rank #7 `Plantain / Maxi bag / traders` with `n_ref=4`) emit explicit structured alert flags.
- **Held documentation availability**: the projected node-local L1 cache holds 74 `.dta`/`.xlsx` blobs for GhanaSPS (all `2017-18` Section 4 and sibling `.dta` files); the `.docx` questionnaire blob is not projected in L1, so instrument wording relies on verified Stata variable/value labels plus prior verbatim questionnaire quotations recorded in `GhanaSPS/_/CONTENTS.org` and `2017-18/_/data_info.yml`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| 9 buyer-channel definitions & crop/unit mappings | **reuse** (`_CROP_SALE_CHANNELS`, `categorical_mapping.org` `harmonize_crop` & `harvest_units`) | Guarantees exact parity with `ghanasps._sales_from_channels` |
| Sanctioned file reading & ID formatting | **reuse** (`get_dataframe`, `all_dfs_from_orgfile`, `format_id`) | `STANDING.md §5` |
| `extract_ghanasps_4o_channel_sales` + `replay_served_crop_sales` | **new** in `lsms_library/_ghanasps_sales_audit.py` | Served `crop_production` intentionally collapses the 9 channels and drops channel units; pre-addition channel extraction does not exist elsewhere |
| `screen_ghanasps_channel_sales` (leave-one-out median/p90 with explicit thin/uncomparable/incomplete alerts) | **new** in `lsms_library/_ghanasps_sales_audit.py` | `quantity_audit._sold_reports` requires `Unit_sold` on the served frame and stays silent on thin/uncomparable cells; GH #2071 explicitly requires pre-addition channel screening with loud thin-reference and incomplete-pair alerts |
| `GhanaSPS.crop_production()` runtime builder | **reuse unchanged** | GH #2071 forbids blanket recoding/trimming and requires `0` cache hashes moved |

## §6 Open questions for the human
- **Data-editing policy (Tier C, optional follow-up if desired)**: All three checks requested in GH #2071 are diagnostic/verification tasks and are fully delivered with zero served-data mutation. Whether the 3 EA-241 cocoa `orgs` reports (plot revenues typed into quantity and price slots) or the total-revenue-in-unit-price-slot rows (Ranks #4–#10) should ever be flagged at API read time or remain strictly opt-in via `_ghanasps_sales_audit` is a maintainer policy decision (no edit made here per GH #2071's explicit instructions).

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_ghanasps_sales_audit.py::extract_ghanasps_4o_channel_sales` — OK (anchored on §2, §4, §5): extracts all 9 Section 4O buyer channels per `(i, plot_id, j)` via `get_dataframe`, preserving reported quantity, sale unit, unit price, source-precision (`float32`/`float64`) and `float64` channel values, pair-completeness status, multi-channel/two-unit flags, and within-2017-18 harvest linkage. Never infers `sale_unit` from `harvest_unit`, never joins 2013-14 plots, and never mutates inputs or served tables.
- `lsms_library/_ghanasps_sales_audit.py::replay_served_crop_sales` — OK (anchored on §2, §4): reproduces served `Wave` / `Country` / `Feature('crop_production')(['GhanaSPS'])` `Value_sold` and `Quantity_sold` with `0.0` max abs diff and `0` NA mismatches across all `6,428` rows.
- `lsms_library/_ghanasps_sales_audit.py::screen_ghanasps_channel_sales` — OK (anchored on §3, §4, §5): exact vectorized leave-one-out `(j, sale_unit, channel)` and `(j, sale_unit)` medians/p90s (`min_ref=30`), matching naive `np.delete` bit-for-bit; emits explicit structured alerts for `>100x`/`>1000x` quantity or price ratios, thin references (`n_ref < 30`), uncomparable units (`Other`/`Unknown`), incomplete triples, two-unit multi-channel records, unlinked sales, and same-unit `sold > harvested`. Detects the exact 4 extreme channel reports (`3` quantity `>1000x`, `1` unit price `>1000x`, `70.03%` of total value) and surfaces Ranks #6–#7 via thin-reference alerts.
- `lsms_library/countries/GhanaSPS/_/CONTENTS.org` — OK (anchored on §3, §4): documents the complete GH #2071 Section 4O audit, why `quantity_audit` is silent without `Unit_sold`, the EA-241 cocoa revenue-in-both-slots mechanism, the total-revenue-in-unit-price-slot mechanism, why blanket `10,000` recoding fails, and `_ghanasps_sales_audit` usage.
- `tests/test_gh2071_ghanasps_crop_sales.py` — OK (anchored on §4): 7 offline synthetic tests + 3 `@pytest.mark.requires_s3` held-data tests pinning zero build-closure coupling, `0` of 9 GhanaSPS core/derived table cache hashes moved, exact baseline counts/concentration, exact 9-channel replay, and exact detection of the 4 extreme reports + thin-reference alerts.
- Cache-hash & out-of-scope check — OK (anchored on §4): `0` GhanaSPS cache hashes moved; `ghanasps.py`, `transformations.py`, `data_scheme.yml`, `data_info.yml`, `dvc.lock`, `tests/fixtures/`, `pyproject.toml`, `poetry.lock`, and `.github/pr_data_shards.json` untouched.
