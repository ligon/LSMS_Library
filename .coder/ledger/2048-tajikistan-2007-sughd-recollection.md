# Prior-Art Ledger — GH #2048 (`Tajikistan 2007` Sughd Re-Collection Across Wave Loaders)

> Per-task ledger. Living, git-tracked snapshot of the machinery, definitions,
> and conventions that bear on GH #2048. Edit in place; git history is the
> journal. Inherits the repo §0 baseline in `STANDING.md`.

**Search tier used:** ripgrep + git (floor). gitnexus was not used in this session.

## §1 Task, restated
In `Tajikistan` wave `2007` (`lsms_library/countries/Tajikistan/2007/_/`), the
`sample` table (`weights.dta` + `Pov_final.dta`) covers all `4,860` positively
weighted households (`270` PSUs × `18` HHs). During Round-1 monitoring, `216`
Sughd Oblast interviews had to be excluded and were re-collected in November
2007 with a complete household questionnaire (`TLSS07HHQSE.pdf`, stored in
`sm*.dta`), separate from both Round-1 regular files (`r1m*.dta`, `4,644` HHs)
and the shorter Round-2 revisits (`r2m*.dta`, `4,490` HHs ⊂ `r1m*`). Every
non-`sample` 2007 loader (`data_info.yml` tables `household_roster`,
`cluster_features`, `individual_education`, `housing`; and wave scripts
`life_satisfaction.py`, `food_security_hfias.py`, `interview_date.py`,
`plot_features.py`) previously read only `r1m*.dta`, silently omitting the `216`
re-collected Sughd households (`21.4%` of Sughd Oblast, `4.4%` of the national
sample, and `3` entire PSUs / `54` HHs from `cluster_features`). This task
verifies disjointness and schema/dictionary equivalence module by module and
unions `r1m*` with `sm*` across the verified 2007 loaders while preserving exact
parity on all `4,644` Round-1 households.

## §2 Existing machinery (this task's area)
| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Wave.column_mapping` / `Wave.grab_data` | `lsms_library/country.py:2838`, `3350` | Native multi-file YAML `file: [a, b]` vertical concatenation (`pd.concat(dfs, axis=0, sort=False)`) | yes | reuse |
| `_collect_file_paths_from_block` | `lsms_library/local_tools.py:1212` | Walks `data_info.yml` `file:` strings and lists (including inside `dfs:`) for DVC warming & input hashing | yes | reuse |
| `Wave._input_hash` | `lsms_library/country.py:2531` | Hashes `data_info.yml`, wave scripts, and DVC fingerprints of referenced `.dta` string literals | yes | reuse |
| `Country._ROSTER_DERIVED` | `lsms_library/country.py:3325` | Runtime derivation of `household_characteristics` from `household_roster` | yes | reuse |
| `Country._join_v_from_sample` | `lsms_library/country.py:1633` | Joins cluster `v` from `sample()` at API time | yes | reuse |
| `df_data_grabber` / `get_dataframe` / `format_id` / `to_parquet` | `lsms_library/local_tools.py` | Sanctioned source reader, ID normalizer, and cache writer | yes | reuse |
| `Tajikistan/2007/_/data_info.yml` | `lsms_library/countries/Tajikistan/2007/_/data_info.yml` | YAML configs for `household_roster`, `cluster_features`, `sample`, `individual_education`, `housing` | yes | extend (`file: [../Data/r1m*.dta, ../Data/sm*.dta]`) |
| `Tajikistan/2007/_/life_satisfaction.py` | `lsms_library/countries/Tajikistan/2007/_/life_satisfaction.py` | Builds 2007 `(t, i, Domain)` life satisfaction parquet | yes | extend (`r1m9.dta` + `sm9.dta`) |
| `Tajikistan/2007/_/food_security_hfias.py` | `lsms_library/countries/Tajikistan/2007/_/food_security_hfias.py` | Builds 2007 `(t, i)` 9-item HFIAS parquet | yes | extend (`r1m9.dta` + `sm9.dta`, documenting recall shift) |
| `Tajikistan/2007/_/interview_date.py` | `lsms_library/countries/Tajikistan/2007/_/interview_date.py` | Builds 2007 `(t, i)` `Int_t` parquet | yes | extend (`r1m0.dta` + `sm0.dta`) |
| `Tajikistan/2007/_/plot_features.py` | `lsms_library/countries/Tajikistan/2007/_/plot_features.py` | Builds 2007 `(t, i, plot_id)` land-plot parquet | yes | extend (`r1m12a1/a2/a3` + `sm12a1/a2` with case normalization & dup-plotcode disambiguation) |

## §3 Definitions & conventions in force
- **Sanctioned IO & cache gates**: per `STANDING.md §2–§4` (`get_dataframe`, `df_data_grabber`, `format_id`, `to_parquet`; never `pyreadstat` or `pd.read_stata`).
- **Derived tables & cluster `v`**: `household_characteristics` is runtime-derived (`_ROSTER_DERIVED`), and `v` is joined from `sample()` at API time (`_join_v_from_sample`), per `STANDING.md §3–§4`.
- **Tajikistan 2007 fieldwork partition**: `Tajikistan/_/CONTENTS.org` ("Two rounds plus a Sughd re-collection" and "Which 2007 sources include the 216 re-collected Sughd households (GH #1983)") and `2007/Documentation/ddi-documentation-english_microdata-72.pdf` pp. 3–6: `weights.dta` and `Pov_final.dta` hold `4,860` HHs = `4,644` Round-1 (`r1m*`) `⊔` `216` Sughd re-collection (`sm*`), zero overlap. Round-2 revisits (`r2m9`, `4,490` HHs) are a strict subset of `r1m9` (`0` in `sm9`) and must remain separate.
- **Plot identity & area units (GH #879, #1912)**: `Tajikistan/_/CONTENTS.org` ("2007 plot identity and area-unit provenance") — `plot_id` is prefixed with tenure (`owned-`, `rented_in-`, `rented_out-`), `Area` is in hectares (`sotka / 100.0`), `AreaUnit='sotka'` is the native unit provenance label, and `LandTitleDocument` distinguishes explicit `no_document` from missing.
- **Missing codes (GH #2161)**: `Tajikistan/_/missing_codes.yml` decodes `m7aq9` values `99` (2 cells) and `-8` (1 cell) in `2007/Data/r1m7a.dta` to NA. Verified `sm7a.dta` `m7aq9` has values `{0: 2, 1: 6, ..., 8: 3, 20: 1}` (no `99` or `-8`).
- **HFIAS recall window difference (`r1m9` vs `sm9`)**: `2007/Documentation/ddi-documentation-english_microdata-72.pdf` pp. 4, 6 and `TLSS07HHQE.pdf` pp. 59–60 vs `TLSS07HHQSE.pdf` pp. 59–60 document that Module 9A HFIAS items (`m9aq14/17/19/21/23/25/27/29/31`) used a **4-week** recall in Round 1 (`r1m9.dta`, Sep–Oct 2007) and a **2-week** recall in the Sughd re-collection (`sm9.dta`, Nov 2007, to avoid Ramadan overlap), while retaining identical frequency-category labels (`Rarely (1-2 times)`, `Sometimes (3-10 times)`, `Often (>10 times)`). Life satisfaction items (`m9aq10`, `m9aq2`, pp. 57–58) ask about current satisfaction with identical wording and no recall window.

## §4 Invariants & assumptions
- **Zero household overlap**: Verified across every pair `(r1m0, sm0)`, `(r1m1, sm1)`, `(r1m3b, sm3b)`, `(r1m7a/b/c, sm7a/b/c)`, `(r1m9, sm9)`, `(r1m12a1, sm12a1)`, `(r1m12a2, sm12a2)`. Union equals all `4,860` `weights.dta` households for all household/person modules (`r1m0/1/3b/7a/7b/7c/9` + `sm*`), and is a strict subset of `weights.dta` for agricultural plot subsections (`r1m12a1/a2` + `sm12a1/a2`).
- **1:1 code-to-label equivalence across all modules**: Verified via `get_dataframe(..., convert_categoricals=False)` vs `True`. Three specific quirks caught and handled:
  1. `sm1.dta` `m1q7` contains `'married (polygamous union)'` (code 2), already mapped in `2007/_/data_info.yml`.
  2. `sm12a1.dta` and `sm12a2.dta` store lowercase value labels for `m12a*q4` (`SoilType`), `m12a*q6` (`Irrigated`), and `m12a1q9` (`LandTitleDocument`) vs uppercase/title-case in `r1m12a1/a2/a3`. Case normalization in `plot_features.py` matches 1:1 while preserving exact Round-1 output values.
  3. `sm12a2.dta` has 1 household with two distinct rented-in plots both entered with `plotcode=4` (22 sotka carrot/rye rental fee vs 16 sotka wheat sharecrop). Disambiguating within-subsection duplicates with `-2` suffix (`rented_in-4`, `rented_in-4-2`) preserves both plots and leaves all unique keys (including all `3,974` Round-1 plots) untouched.
- **No `sm12a3.dta` file exists**: Although `TLSS07HHQSE.pdf` p. 70 includes Module 12 Part A3 (plots rented out), no `sm12a3.dta` file was distributed (compare `r1m12a3.dta`: only 20 plots across 4,644 HHs, 2 in Sogd). `sm12c2.dta` is Module 12 Part C crops (3,180 rows, corrupted cp1251 column names `m12Ñ2q1..q5`), NOT rented-out plots.
- **Exact parity on all `4,644` existing Round-1 households**: Every existing `(t='2007', i, ...)` row in every modified table must remain bit-for-bit identical (`check_exact=True`) after adding `sm*`.
- **Cache-hash isolation**: Only `Tajikistan` wave `2007` hashes change; `Tajikistan` waves `1999`/`2003`/`2009` and all other countries' hashes remain unchanged.

## §5 Reuse decision
| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `household_roster` (2007) | extend `data_info.yml` (`file: [../Data/r1m1.dta, ../Data/sm1.dta]`) | Reuses `Wave.grab_data` multi-file list concat; `28,957 + 1,366 = 30,323` rows across `4,860` HHs |
| `household_characteristics` (2007) | reuse `_ROSTER_DERIVED` | Automatically derives `4,860` HHs from updated `household_roster` |
| `cluster_features` (2007) | extend `data_info.yml` (`file: [../Data/r1m0.dta, ../Data/sm0.dta]`) | Reuses `Wave.grab_data`; `267 -> 270` PSUs, `0` within-PSU conflicts, eliminates all `54` unmatched HHs |
| `individual_education` (2007) | extend `data_info.yml` (`file: [../Data/r1m3b.dta, ../Data/sm3b.dta]`) | Reuses `Wave.grab_data` + `harmonize_education`; `23,663 -> 24,729` rows (`+1,066` non-null) |
| `housing` (2007) | extend `data_info.yml` (`dfs:` sub-blocks with `[r1m7*, sm7*]`) | Reuses `Wave.grab_data` multi-file concat inside `dfs:`; `4,644 -> 4,860` HHs |
| `life_satisfaction` (2007) | extend `2007/_/life_satisfaction.py` | Union `[r1m9.dta, sm9.dta]` (`9,251 + 432 = 9,683` rows across `4,860` HHs); fixes false duplicate-key docstring |
| `food_security_hfias` (2007) | extend `2007/_/food_security_hfias.py` | Union `[r1m9.dta, sm9.dta]` (`4,644 + 216 = 4,860` HHs); documents 4-week vs 2-week recall window |
| `interview_date` (2007) | extend `2007/_/interview_date.py` | Union `[r1m0.dta, sm0.dta]` (`4,643 + 216 = 4,859` valid dates; all `216` `sm0` dates are Nov 2007) |
| `plot_features` (2007) | extend `2007/_/plot_features.py` | Add `sm12a1.dta` (`187` owned) + `sm12a2.dta` (`101` rented-in) with case normalization and dup-plotcode suffixing (`3,974 + 288 = 4,262` plots) |

## §6 Open questions for the human
- Confirm whether pooling 2-week-recall `sm9.dta` HFIAS responses with 4-week-recall `r1m9.dta` responses under `t='2007'` (with explicit docstring and `CONTENTS.org` documentation) is the desired long-term treatment for `food_security_hfias`.

---
### Phase 3 — verification (fill at task end)
Anchored check against §2–§5 after cold rebuild from L1 blobs and full parity verification:

- `Tajikistan/2007/_/data_info.yml` (`household_roster`, `cluster_features`, `individual_education`, `housing`) — `OK (anchored on §2, §4, §5)`: reuses `Wave.grab_data` multi-file list concatenation (`[r1m*, sm*]`) and `_ROSTER_DERIVED`; `household_roster` 28,957 → 30,323 rows (4,860 HHs), `household_characteristics` 4,644 → 4,860 HHs, `cluster_features` 267 → 270 PSUs (0 missing Region/Rural markets), `individual_education` 23,663 → 24,729 rows (4,845 HHs), `housing` 4,644 → 4,860 HHs; `check_exact` parity on all 4,644 Round-1 HHs and 267 Round-1 clusters.
- `Tajikistan/2007/_/life_satisfaction.py` (`build_life_satisfaction`) — `OK (anchored on §3, §4, §5)`: unions disjoint `r1m9.dta` + `sm9.dta` with overlap guard (`9,251 + 432 = 9,683` rows across 4,860 HHs), fixes the false duplicate-key docstring, and matches Round-1 rows bit-for-bit.
- `Tajikistan/2007/_/food_security_hfias.py` (`build_food_security_hfias`) — `OK (anchored on §3, §4, §5)`: unions disjoint `r1m9.dta` + `sm9.dta` with overlap guard (`4,644 + 216 = 4,860` HHs), documents the DDI/questionnaire 4-week (`r1m9`) vs 2-week (`sm9`) recall-window difference, and matches Round-1 rows bit-for-bit.
- `Tajikistan/2007/_/interview_date.py` (`build_interview_date`) — `OK (anchored on §3, §4, §5)`: unions disjoint `r1m0.dta` + `sm0.dta` (`4,643 + 216 = 4,859` valid 2007 dates, Nov 1–29, 2007 for `sm0`), matches Round-1 rows bit-for-bit.
- `Tajikistan/2007/_/plot_features.py` (`build_plot_subsection`, `build_plot_features`) — `OK (anchored on §3, §4, §5)`: adds `sm12a1.dta` (`187` owned) and `sm12a2.dta` (`101` rented-in) with case normalization and `-2` disambiguation for the single duplicate `(i, plotcode=4)` pair in `sm12a2.dta` (`3,974 + 288 = 4,262` plots, 955.68 ha, `AreaUnit='sotka'`); documents absence of `sm12a3.dta` and non-equivalence of `sm12c2.dta`; matches all 3,974 Round-1 plots bit-for-bit.
- `Tajikistan/_/sampling.yml` (wave `'2007'` `geography.cluster_features.Region`) & `Tajikistan/_/CONTENTS.org` — `OK (anchored on §3, §4)`: updated `2007` `Region` provenance (`2007/Data/r1m0.dta and 2007/Data/sm0.dta — h_q7 by psuid`, 270 clusters / 4,860 HHs / 0 missing markets) without touching any other wave, and recorded the full `sm0/sm1/sm3b/sm7a-c/sm9/sm12a1-a2` union, 2-week Ramadan HFIAS recall window, `-2` rented-in duplicate-plotcode disambiguation, and `sm12c2.dta` non-equivalence in `CONTENTS.org` with zero real household/PSU IDs.
- `tests/test_gh2048_tajikistan_2007_sughd.py`, `tests/test_gh2653_tajikistan_cluster_joins.py`, `tests/test_gh2619_eight_surveys.py`, `tests/test_gh645_to_parquet_null_coercion.py` — `OK (anchored on §4)`: 5 offline synthetic unit tests (`'syn_hh_*'` IDs) + 4 `@pytest.mark.requires_s3` held-data tests pass alongside updated 2007 coverage pins (`270` clusters / `4,860` linked HHs / `0` missing markets / `60,856` `individual_education` rows).
