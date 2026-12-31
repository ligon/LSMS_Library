# Prior-Art Ledger — #787 (Guatemala and Serbia numeric-target prose updates)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md` — cites it,
> `CLAUDE.md`, `lsms_library/data_info.yml`, and per-country `CONTENTS.org`
> rather than re-copying.

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated
Update the stale pre-refusal prose examples in `lsms_library/countries/Guatemala/_/categorical_mapping.org` (`=FCT code=` bullet) and `lsms_library/countries/Serbia/_/categorical_mapping.org` (`=proizvod=` bullet) — GH #787 Remaining Item 3 — without altering any `#+name: harmonize_food` or `#+name: harmonize_education` table rows or cells. Because both files are hashed country build inputs, perform the scoped re-warm of `Guatemala` (`2000`) and `Serbia` (`2007`) tables (`food_acquired`, `food_expenditures`, `individual_education`), verify exact Org-table and data invariance, verify numeric-target refusal (`LabelUnavailableError`) and string-target behavior (`LabelAmbiguousError` on Guatemala `2000`; 1:1 relabel on Serbia `Serbian Label`), and pin these contracts in `tests/test_gh787_guatemala_serbia_numeric_targets.py`.

Note on exception class naming: the assignment brief refers to `LabelNumericTargetError`, whereas the codebase's actual exception raised by `Country._relabel_j` for numeric target columns is `LabelUnavailableError` (`lsms_library/errors.py:24`, `lsms_library/country.py:6175`), a subclass of `KeyError` caught by `Feature` for Contract B degradation. No new exception class is introduced; prose and tests anchor on the live `LabelUnavailableError` contract.

## §2 Existing machinery (this task's area)
| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Country._relabel_j` | `lsms_library/country.py:6042` | Relabels the `j` index level on food tables; refuses numeric target columns (`is_numeric_dtype`) with `LabelUnavailableError` (`:6161–6180`) and ambiguous multi-target `Preferred Label` reversals with `LabelAmbiguousError` (`:6262–6278`) | `tests/test_food_labels.py:492` | reuse |
| `LabelUnavailableError` | `lsms_library/errors.py:24` | `KeyError` subclass signalling missing or non-label (numeric) target columns; caught by `Feature` for Contract B degradation | `tests/test_food_labels.py` | reuse |
| `LabelAmbiguousError` | `lsms_library/country.py:14431` | Unconditional refusal when a served `Preferred Label` maps to >1 distinct target in the requested column (`err.report`) | `tests/test_food_labels.py:534` | reuse |
| `Feature.__call__` Contract B loop | `lsms_library/feature.py:1805–1842` | Catches `LabelUnavailableError`, drops unavailable countries, emits one aggregated warning, stamps `attrs['labels_unavailable']` | `tests/test_feature_attrs_carriers.py` | reuse |
| `all_dfs_from_orgfile` / `df_from_orgfile` | `lsms_library/local_tools.py` | Parses org tables (`to_numeric=True` by default in `Country.categorical_mapping`; `to_numeric=False` in `Serbia/2007/_/food_acquired.py:114`) | yes | reuse |
| `Guatemala/_/fct.py` | `lsms_library/countries/Guatemala/_/fct.py:25` | Reads `categorical_mapping.org` directly via `df_from_orgfile('./categorical_mapping.org', name='harmonize_food')` and casts `FCT code` to string codes for INCAP FCT join | legacy script | reuse (read-only) |
| `Guatemala/2000/_/food_acquired.py` | `lsms_library/countries/Guatemala/2000/_/food_acquired.py:86` | Maps Spanish `item` via `harmonize_food` column `'2000'` -> `'Preferred Label'` | held-data build | reuse (read-only) |
| `Serbia/2007/_/food_acquired.py` | `lsms_library/countries/Serbia/2007/_/food_acquired.py:114` | Reads `harmonize_food` with `to_numeric=False` to preserve zero-padded `proizvod` codes (`0101`..`1104`) | held-data build | reuse (read-only) |
| `Country._table_cache_hash` | `lsms_library/country.py:7026` | Content-hash cache fingerprint incorporating country config files including `categorical_mapping.org` | cache tests | reuse |

## §3 Definitions & conventions in force
- **Scalar `labels=` numeric-target refusal (GH #787 (c)):** `lsms_library/country.py:6068–6073`, `:6161–6180`, `docs/guide/label-selection.md:90–96`. Any column with `pd.api.types.is_numeric_dtype(table[target])` (int or float, including all-NaN blank float64 scaffolds like Serbia `FCT ID` and partial-NaN float64 code columns like Guatemala `FCT code`) is refused with `LabelUnavailableError`.
- **Scalar `labels=` ambiguity refusal (GH #787 / #926, ruling 2026-12-27):** `lsms_library/country.py:6090–6100`, `docs/guide/label-selection.md:178–194`. Any served `Preferred Label` with >1 distinct target in the requested string column raises `LabelAmbiguousError` unconditionally with structured `err.report`.
- **Contract B (`Feature` degradation):** `.claude/skills/add-feature/food-acquired/aggregate-labels/SKILL.md:57–83`, `lsms_library/feature.py:1805–1842`. `Feature` catches `LabelUnavailableError`, drops the country, emits one aggregated warning, and records `result.attrs['labels_unavailable']`.
- **Guatemala `harmonize_food` idiosyncrasies:** `lsms_library/countries/Guatemala/_/CONTENTS.org:285–307` (migrated from `food_items.org` in GH #783; `2000` has 99 lookup keys folding onto 96 Preferred Labels via 3 duplicate pairs `Pork`, `Beef`, `Bananas` per `CONTENTS.org:626–632`).
- **Serbia `harmonize_food` idiosyncrasies:** `lsms_library/countries/Serbia/_/CONTENTS.org:377–415` (join key is numeric `proizvod` because `nsifra` uses YUSCII `|` for `đ`; `CONTENTS.org:393–404` already corrected the prose for `proizvod` refusal under GH #787 (c) while deferring the hashed `categorical_mapping.org` prose edit to the next scoped re-warm).
- **Standing invariants:** `STANDING.md §3–§4` (sanctioned IO only, no `v` baked into parquets, pandas 3.0 rules, `countries_root()` resolution).

## §4 Invariants & assumptions
- **Org table byte/cell invariance:** Only prose bullets in `Guatemala/_/categorical_mapping.org` and `Serbia/_/categorical_mapping.org` may change. Every `#+name: harmonize_food` and `#+name: harmonize_education` row and cell must remain untouched (`assert_frame_equal(..., check_exact=True)` before vs. after under both `to_numeric=True` and `to_numeric=False`).
- **Scoped cache hash invalidation:** Editing `Guatemala/_/categorical_mapping.org` and `Serbia/_/categorical_mapping.org` may change `_table_cache_hash` ONLY for `Guatemala` and `Serbia` tables whose build hash includes `categorical_mapping.org`; all other 36 registered countries must keep identical cache hashes.
- **No `Aggregate Label` invention:** Parked under GH #226; neither Guatemala nor Serbia gets an `Aggregate Label` column here.
- **Test privacy & CI shard hygiene:** Offline synthetic tests use non-numeric `'syn_hh_*'` / `'syn_ea_*'` IDs; `@pytest.mark.requires_s3` tests load held-data frames once via module-scoped fixtures, never assert missing blobs, never hardcode 64-char cache hashes, and never contain real household IDs or absolute scratch/local paths.
- **No tracked `CONTENTS.org` edits:** Proposed `CONTENTS.org` updates are staged in evidence only.

## §5 Reuse decision
| quantity / behavior | decision (reuse / extend / new) | reason |
|---------------------|--------------------------------|--------|
| Numeric target refusal (`FCT code`, `proizvod`, `FCT ID`) | reuse | `Country._relabel_j` already enforces `is_numeric_dtype` -> `LabelUnavailableError` |
| Cross-country Contract B degradation | reuse | `Feature.__call__` already catches `LabelUnavailableError` and sets `attrs['labels_unavailable']` |
| Ambiguous string reversal (`Guatemala` `'2000'`) | reuse | `Country._relabel_j` already raises `LabelAmbiguousError` with `err.report` |
| Regression tests for Guatemala & Serbia org prose and label matrix | new | Dedicated offline + held-data test module `tests/test_gh787_guatemala_serbia_numeric_targets.py` per task spec |

## §6 Open questions for the human
- None. Note for coordinator review: the assignment brief named `LabelNumericTargetError`, while `lsms_library/country.py:6175` raises `LabelUnavailableError` (the Contract B `KeyError` subclass already cited in `Serbia/_/CONTENTS.org:407`). Prose and tests match the implemented `LabelUnavailableError` contract.

---
### Phase 3 — verification (fill at task end)
- `lsms_library/countries/Guatemala/_/categorical_mapping.org` (`=FCT code=` bullet) — OK (anchored on §3, §4): stale `labels='FCT code'` claim replaced with accurate `df_from_orgfile` consumer note (`_/fct.py`) and `LabelUnavailableError` refusal note; parsed `harmonize_food` `(99, 3)` and `harmonize_education` `(9, 2)` tables verified `check_exact=True` identical before/after under `to_numeric=True` and `to_numeric=False`.
- `lsms_library/countries/Serbia/_/categorical_mapping.org` (`=proizvod=` bullet) — OK (anchored on §3, §4): stale `labels='proizvod'` returns `101` claim replaced with accurate `LabelUnavailableError` refusal note, `labels='Serbian Label'` display target note, and `2007/_/food_acquired.py` `to_numeric=False` unaffected note; parsed `harmonize_food` `(100, 4)` and `harmonize_education` `(13, 2)` tables verified `check_exact=True` identical before/after under `to_numeric=True` and `to_numeric=False`.
- `tests/test_gh787_guatemala_serbia_numeric_targets.py` — OK (anchored on §2, §4, §5): 5 offline tests and 4 `@pytest.mark.requires_s3` held-data tests pass (`9 passed` under `--noconftest`; `5 passed, 4 skipped` in data-free collection mode); reuses `Country._relabel_j`, `Feature`, `all_dfs_from_orgfile`, `df_from_orgfile`, and `countries_root` with synthetic `'syn_hh_*'` / `'syn_ea_*'` IDs and module-scoped held-data fixtures.
- Scoped cache hash check across all 38 registered countries (640 tables) — OK (anchored on §4): only `Guatemala` (11 tables) and `Serbia` (12 tables) changed `_table_cache_hash`; all other 36 countries (617 tables) had 0 hash changes. Scoped re-warmed `food_acquired`, `food_expenditures`, and `individual_education` frames for both countries are `check_exact=True` identical to the pre-edit baseline.
