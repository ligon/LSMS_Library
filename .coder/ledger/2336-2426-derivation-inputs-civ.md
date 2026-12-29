# Prior-Art Ledger — GH #2336 & GH #2426 (`derivation_inputs` Decoded-Presence Filtering & CIV 2018–19 Gram-Filler Verification)

> Per-task ledger inheriting the repo §0 baseline in [STANDING.md](STANDING.md),
> `CLAUDE.md`, and `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git + Python AST (floor). gitnexus not invoked.

## §1 Task, restated

Two issues in one bundle against pinned `development` commit `6022015c520a35ec880e4c94cb0a981bcfa6e1c3`:

1. **GH #2336 (fix):** `Country.derivation_inputs()` executes each registered entry's `inputs` callable inside `missing_codes.native()` (`lsms_library/derivations.py:813-826`), so `get_dataframe()` returns raw stored values without decoding tier-A/B missing-value codes. Four registered `inputs_*` callables select rows by presence/positivity directly on those raw values, causing a coded missing cell to pass the filter even though the table build decoded it to `NA` and did not stamp the key on that row:
   - `CotedIvoire` `2021-22` `CotedIvoire::crop_production::hh-crop-sale-single-row` (`7,675 -> 7,674`; `E2_703007` cotton has `s16dq05a = 9999` and `s16dq06 = 9999`)
   - `CotedIvoire` `2021-22` `CotedIvoire::crop_production::harvest-to-date` (`3,595 -> 3,589`; 6 unfinished lines carry `s16cq16a = 9999`)
   - `Mali` `2014-15` `Mali::community_prices::gram-centilitre-poids` (`3,090 -> 3,089`; `v=334`, `Pâtes alimentaires`, `Gramme`, `variety=5211`, `visit=1`, `obs=2` carries `s04q08 = 99999`)
   - `Niger` `2021-22` `Niger::crop_production::survey-kg-estimate` (`11,942 -> 11,941`; row `11489` carries `s16cq16c = 999`)
   Each callable must filter rows on **decoded** values (matching what the build reads via `missing_codes.locate` + `missing_codes.decode`) while still returning the selected rows with their **native recorded** cell values intact. Also update the `3,595 -> 3,589` row count in `CotedIvoire/_/derivations.yml` (under `harvest-to-date`) and add unit + data-backed regression tests (`tests/test_gh2336_derivation_inputs_counts.py`), plus a static audit of all `def inputs_*` callables across all 16 `derivations.yml` countries.

2. **GH #2426 (verify, test, and investigate):** Confirm `CotedIvoire/_/missing_codes.yml` and `CotedIvoire/2018-19/_/plot_inputs.py` decode `s16bq03a == 350` (4,444 lines, 4,442 in `Kilogramme`), `s16bq03a == 3,650` (109 of 119 `Gramme` lines), and `s16bq09a == 3,600` (73 of 83 `Gramme` purchase lines) while preserving purchases, payments (`Value_purchased`), valid quantities (`>= 4,080` g, kg bought, litres, tonnes, cartloads), and `missing_codes.native()` / `missing_codes=False` retrieval. Add `tests/test_gh2426_civ_gram_fillers.py`. Empirically investigate all 42 held `CotedIvoire/2018-19/Data/Menage/*.dta` files and all held `CotedIvoire/2018-19/Documentation/*` PDFs/XLSXs to test the three hypotheses in `#2426` plus the 16 `s16bq07a == 370` g gift lines, and draft a narrowed residual issue + INS Côte d'Ivoire / World Bank LSMS inquiry.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Country.derivation_inputs` | `lsms_library/country.py:4835` | resolves `rec.inputs`, calls `_call_derivation_inputs`, runs `id_walk(..., state='raw')` | `tests/test_derivations.py` | reuse |
| `derivations.call_inputs` | `lsms_library/derivations.py:772` | executes `inputs` callable inside `with _missing_codes_native():` | `tests/test_derivations.py` | reuse |
| `missing_codes.native` | `lsms_library/missing_codes.py:1070` | context manager setting `_NATIVE=True` so `get_dataframe` skips decoding | `tests/test_missing_codes.py` | reuse |
| `missing_codes.locate` / `missing_codes.decode` | `lsms_library/missing_codes.py` | resolves `(country, rel_path)` and returns `(decoded_df, mask, reports)` | `tests/test_missing_codes.py` | reuse |
| `_decoded` (PR #2328 pattern) | `lsms_library/countries/CotedIvoire/2021-22/_/mapping.py:942` | masks decoded missing-code cells on specified columns using `locate` + `decode` even inside `missing_codes.native()` | `tests/test_gh2161_harvest_refused_deletion.py` | reuse (in CIV) / mirror (in Mali, Niger) |
| `inputs_hh_crop_sale` | `lsms_library/countries/CotedIvoire/2021-22/_/mapping.py:911` | `inputs` for `CotedIvoire::crop_production::hh-crop-sale-single-row` | `tests/test_civ_2021_wave.py` | extend (filter on `_decoded`) |
| `inputs_harvest_to_date` | `lsms_library/countries/CotedIvoire/2021-22/_/mapping.py:927` | `inputs` for `CotedIvoire::crop_production::harvest-to-date` | `tests/test_civ_2021_wave.py` | extend (filter on `_decoded`) |
| `inputs_gram_centilitre_poids` | `lsms_library/countries/Mali/_/mali.py:2773` | `inputs` for `Mali::community_prices::gram-centilitre-poids` | `tests/test_gh1179_mali_community_quantity.py` | extend (filter on decoded price/weight) |
| `inputs_survey_kg_estimate` | `lsms_library/countries/Niger/_/niger.py:1915` | `inputs` for `Niger::crop_production::survey-kg-estimate` | `tests/test_niger_crop_survey_kg.py` | extend (filter on decoded `s16cq16c`) |
| `ehcvm.is_crop_sale` | `lsms_library/ehcvm.py` | sale predicate (positive quantity or positive value) | yes | reuse |
| `plot_inputs.py` (CIV 2018-19) | `lsms_library/countries/CotedIvoire/2018-19/_/plot_inputs.py` | builds CIV 2018-19 `plot_inputs` from `s16b_me_CIV2018.dta` | `tests/test_gh1235_civ_input_quantity_code.py`, `tests/test_gh2214_civ_purchase_corrections.py` | verify only |
| `CotedIvoire/_/missing_codes.yml` | `lsms_library/countries/CotedIvoire/_/missing_codes.yml` | tier-B curated decisions for CIV (`350`, `3650`, `3600`, `9999`) | `tests/test_gh1235_civ_input_quantity_code.py` | verify only |

## §3 Definitions & conventions in force

- **Derivation inputs contract** (`lsms_library/derivations.py:15-17`, `813-826`): `derivation_inputs` returns the original recorded survey values (native, with missing-value codes intact) at the input grain, joining to served keyed rows.
- **PR #2328 decoded-selection / native-return pattern** (`CotedIvoire/2021-22/_/mapping.py:942-957`, `CotedIvoire/_/CONTENTS.org:2448-2454`): compute row-selection predicates on decoded values (`missing_codes.locate` + `missing_codes.decode` on a native read) so `missing_codes.native()` does not admit coded-missing rows, then slice and return the native frame.
- **CIV 2018–19 `plot_inputs` missing codes** (`CotedIvoire/_/missing_codes.yml:16-30`, `130-155`; `CotedIvoire/_/CONTENTS.org:1214-1220`, `2685-2710`): tier-B decode of `s16bq03a` `350` (GH #1235) and `3,650`, `s16bq09a` `3,600` (GH #2426); `s16bq07a` `370` is NOT ruled and remains served as recorded.
- **IO & cache invariants**: per `STANDING.md §4` (`get_dataframe` only, no `dvc` CLI, `countries_root()` for config paths).

## §4 Invariants & assumptions

- Per `STANDING.md §4`, plus task-specific invariants:
  - **Served tables MUST NOT change** under `#2336`: only `inputs_*` callables (and `CotedIvoire/_/derivations.yml` prose count `3,595 -> 3,589`) change. Note that editing `CotedIvoire/2021-22/_/mapping.py`, `Mali/_/mali.py`, and `Niger/_/niger.py` changes those modules' hashes (expected for config/module edits), while every built cell of `crop_production`, `community_prices`, and `plot_inputs` must remain identical.
  - **Row-label alignment in `_decoded`**: `_raw_crop_file` filters `src[crop].notna()` (preserving original DataFrame row labels from `get_dataframe`), so `mask[col].reindex(out.index, fill_value=False)` aligns by row label accurately. In `Mali/_/mali.py` and `Niger/_/niger.py`, `codes`/`src` also carry the original file row index from `get_dataframe(..., convert_categoricals=False)`, so decoding `codes`/`src` directly via `missing_codes.decode(codes, *where)` aligns 1-to-1 with zero extra file reads!
  - **Native value retention**: inside `inputs_*`, we must NOT overwrite columns of the returned frame with decoded NAs — only the boolean selection mask (`keep` / `is_crop_sale` / `.notna()`) reads the decoded frame; the returned slice comes from the untouched native frame.
  - **Offline wave-scoped testing**: in minimal offline environments with projected L1 blobs for only a subset of waves, `Country(c).table(waves=[w])` calls `_join_v_from_sample` -> `self.sample()` across *all* waves of `c`, which fails if other waves' covers are absent. Tests verifying held waves must handle `Wave` builds (`Country(c)[w]`) or skip gracefully when non-projected waves are absent, while full environments check the `Country` API too.
  - **Owned paths**: do NOT edit `CONTENTS.org`, `Mali/_/derivations.yml`, or `Niger/_/derivations.yml` (sibling open PRs `#2671`, `#2681`, `#2683`, `#2687`, `#2688`).

## §5 Reuse decision

| quantity / behavior | decision (reuse / extend / new) | reason |
|---------------------|--------------------------------|--------|
| CIV `_decoded(frame, path, columns)` | reuse | Already implemented in `CotedIvoire/2021-22/_/mapping.py:942` for PR #2328; directly reusable by `inputs_hh_crop_sale` and `inputs_harvest_to_date`. |
| Mali & Niger decoded selection | reuse `missing_codes.locate` + `missing_codes.decode` | Same 6-line pattern as CIV `_decoded`, operating directly on the already-read numeric `codes`/`src` frame (no extra disk read needed). |
| `#2336` regression test | new (`tests/test_gh2336_derivation_inputs_counts.py`) | Required by task scope: synthetic decoded-selection/native-return tests + 4 repaired entries + parametrized sweep over wave-scoped `derivations.yml` entries. |
| `#2426` regression test | new (`tests/test_gh2426_civ_gram_fillers.py`) | Required by task scope: pins `plot_inputs` serving of 3,650 g / 3,600 g as NA, intact valid amounts & payments, `missing_codes.native()` recovery, and `370` g gift preservation. |

## §6 Open questions for the human

- **GH #2426 origin of `350` kg / `3,650` g / `3,600` g / `370` g**: Empirical investigation across all 42 held CIV 2018–19 `.dta` files and all held documentation PDFs/XLSXs refuted hypotheses (a) (NSU/standard package weight) and (c) (unit conversion) and strongly supported (b) (independent post-collection per-variable lower-clamping, confirmed by row 5948 violating CAPI E2 `3,600 + 370 = 3,970 > 3,650` and by 27/27 matched `s16a` Gramme parcel sums sitting strictly below 3,650 g). Narrowed residual issue + INS Côte d'Ivoire / World Bank LSMS inquiry drafted in `$SUCODER_DISPATCH_EVIDENCE_DIR/report.md`, including whether `s16bq07a == 370` (16 of 22 gram gift lines) should now be ruled tier B.
- **Other `inputs_*` callables with `missing_codes` overlap outside owned paths**: Static audit of all 335 `def inputs_*` functions across all 16 `derivations.yml` countries flagged `Benin/2021-22/_/mapping.py:inputs_hh_crop_sale` (`s16dq05a`), `Nigeria/_/nigeria.py:inputs_w2_free_fertilizer_hundredths` (`s11dq8`, `s11dq15`), and `Nigeria/2018-19/_/mapping.py:inputs_food_acquired_w4_last_purchase` (`s7bq5a`) for coordinator follow-up (outside this worker's owned paths).

---
### Phase 3 — verification (fill at task end)

- `CotedIvoire/2021-22/_/mapping.py:inputs_hh_crop_sale` — **OK (anchored on §2, §3, §4)**: reuses existing `_decoded(sold, sold_path, ['s16dq05a', 's16dq06'])` (PR #2328) for selection, returns native values intact (`7,675 -> 7,674`; retains native `9999` on 2 `s16dq05a` and 4 `s16dq06` partial-coded rows; `CotedIvoire/2021-22/crop_production` rebuilt parquet frame-equal to baseline).
- `CotedIvoire/2021-22/_/mapping.py:inputs_harvest_to_date` — **OK (anchored on §2, §3, §4)**: reuses existing `_decoded(src, path, ['s16cq11', 's16cq16a'])` for selection, returns native values intact (`3,595 -> 3,589`; excludes all 6 `s16cq16a == 9999` rows).
- `CotedIvoire/_/derivations.yml` (`harvest-to-date`) — **OK (anchored on §1, §4)**: updated `3,595 -> 3,589` only; `Mali/_/derivations.yml` and `Niger/_/derivations.yml` untouched per owned paths.
- `Mali/_/mali.py:inputs_gram_centilitre_poids` — **OK (anchored on §2, §3, §4)**: reuses `missing_codes.locate` + `missing_codes.decode` on numeric `codes` for selection, returns native values intact (`3,090 -> 3,089`; excludes `v=334, obs=2` `s04q08 == 99999` while retaining sibling native codes; `Mali/2014-15/community_prices` rebuilt parquet frame-equal to baseline).
- `Niger/_/niger.py:inputs_survey_kg_estimate` — **OK (anchored on §2, §3, §4)**: reuses `missing_codes.locate` + `missing_codes.decode` on numeric `src` for selection, returns native values intact (`11,942 -> 11,941`; excludes row `11489` `s16cq16c == 999`; `Niger/2021-22/crop_production` rebuilt parquet frame-equal to baseline).
- `tests/test_gh2336_derivation_inputs_counts.py` & `tests/test_gh2426_civ_gram_fillers.py` — **OK (anchored on §4, §5)**: synthetic + offline-safe held-wave regression tests; verified green under `pytest -n 4 --dist=loadfile` with 0 failures and 0 `UnmarkedS3TestWarning`.
