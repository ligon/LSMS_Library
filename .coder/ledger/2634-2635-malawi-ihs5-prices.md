# Prior-Art Ledger — GH #2634 & #2635 (Malawi IHS5 2019-20 community prices & food unit conflicts)

**Search tier used:** ripgrep + git (floor) at `6022015c5`. GitNexus was not used.
Inherits the repo §0 baseline in `STANDING.md` and builds on
`.coder/ledger/2632-community-price-review.md` and
`.coder/ledger/2484-food-weight-waves.md`.

## §1 Task, restated

Verify two Malawi `2019-20` (IHS5 cross-section + IHPS 2019 panel) price/unit
anomalies reported during `#2484` local-price validation, without mutating
default served survey values:

1. **GH #2634 (`community_prices`, Module CK `com_ck.dta` / `com_ck_19.dta`)**:
   Verify how `ckb` (price) and `ckc` (text number of units) are read and served,
   reproduce the four kg quotes with `ckb == 1`, `ckc >= 100`, rate `<= 1%` of
   the `>= 10`-peer other-area median (item codes `2`, `18`, `43`) plus the one
   extreme maize grain quote (`com_ck00a == 1`, `13,150,150` MWK/kg vs `250`
   across `342` other areas), retain original served values, and provide an
   opt-in deterministic review helper + tests confirming ordinary multi-unit and
   missing-basis quotes keep their current meaning.
2. **GH #2635 (`food_acquired`, Module G1 `HH_MOD_G1.dta` / `hh_mod_g1_19.dta`)**:
   Verify the recording convention in Module G1 (`hh_g03a/b` consumed vs
   `hh_g04a/b` purchased vs `hh_g05` expenditure), reproduce the `5` cross-section
   and `3` panel equal-numeric-amount rows (`hh_g03a == hh_g04a > 0`, `hh_g05 > 0`)
   where consumed is `Gram` (`18`) and bought is `Kilogramme` (`1`), check
   sibling 1000x pairs (`Litre` `15` vs `Millilitre` `19`), preserve submitted
   units and payments, and provide an opt-in deterministic conflict-flagging
   helper + regression tests covering both clear conflicts and legitimate
   `quantity_consumed != quantity_purchased` differences.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `diagnostics.suspect_community_prices` | `lsms_library/diagnostics.py:652` | Opt-in review of raw/linked community prices (`source` for Ethiopia 2018-19/2021-22; `linked` for Ethiopia 2021-22, Malawi 2019-20, Tanzania 2020-21) | `tests/test_gh2632_community_prices.py` | reuse as-is (do not alter scope/behavior; `linked` covers 9 foods only and omits non-food code `43`) |
| `_community_prices._malawi`, `_compare` | `lsms_library/_community_prices.py:62,135` | Reads Malawi CK via `_CK_PRICE_SOURCES` + `_price_block` and computes leave-one-area-out peer medians | `tests/test_gh2632_community_prices.py` | reuse pattern (`_CK_PRICE_SOURCES`, `_price_block`, `_other_sellers`) |
| `malawi._price_block`, `assemble_community_prices`, `_CK_PRICE_SOURCES` | `lsms_library/countries/Malawi/_/malawi.py:7653,7750,7873` | Module CK reshaping, `cs-19-` EA prefixing, struck-item fixed units, `ckc` numeric coercion, source list | `tests/test_gh827_malawi_community_units.py`, `tests/test_gh1136_malawi_cs_ea_labels.py` | reuse unchanged (preserve served `community_prices`) |
| `crop_valuation._other_sellers` | `lsms_library/crop_valuation.py:1855` | Leave-one-market-out median and peer count | `tests/test_gh2632_community_prices.py` | reuse directly |
| `2019-20/_/food_acquired.py` (`read_food_lines`, `weigh_food_lines`, `derive_unit_text`) | `lsms_library/countries/Malawi/2019-20/_/food_acquired.py:48,91,148` | Reads `HH_MOD_G1.dta` + `hh_mod_g1_19.dta`, applies `cs-19-` household prefix, published kg factors, unit text derivations, canonical reshape | `tests/test_gh2398_malawi_kg_join.py`, `tests/test_malawi_other_unit_text.py` | reuse unchanged (preserve served `food_acquired`) |
| `local_tools.get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned Stata reader (`convert_categoricals=False, missing_codes=False`) and canonical ID formatting | `STANDING.md §2` | reuse |
| `_malawi_ihs5_price_review.py` | `lsms_library/_malawi_ihs5_price_review.py` | Focused opt-in Malawi 2019-20 diagnostic module for `#2634` CK kg review and `#2635` G1 unit-conflict review (lives at top-level `lsms_library/` alongside `_community_prices.py` so zero Malawi wave/country cache hashes move) | `tests/test_gh2634_2635_malawi_ihs5_prices.py` | new |

## §3 Definitions & conventions in force

- Inherit `STANDING.md §3`, `CLAUDE.md` on derived values and cluster identity,
  and `lsms_library/data_info.yml` (`community_prices`, `food_acquired`).
- **Module CK recording convention** (`Malawi/_/CONTENTS.org:4299-4564` and held
  `malawi_fifth _integrated_household_survey_2019_2020_community_questionnaire.pdf`,
  p. 20): `ckb` is the bill in MWK, `ckc` is the free-text `NUMBER OF UNITS`,
  `ckd` is the unit code (`1 = KILOGRAMME`, `18 = GRAM`), `cka` is availability
  (`1 = Yes`, `2 = No`). Per-unit price is `Price / NumberOfUnits`.
- **Module G1 recording convention** (`Malawi/_/CONTENTS.org:9338-9400, 10153-10296`
  and held `fifth_integrated_household_survey_2019_2020_and_the_integrated_household_panel_survey_2019_household_questionnaire.pdf`,
  pp. 39–45): `hh_g03a/b` asks total 7-day consumption; `hh_g04a/b` asks how much
  came from purchases; `hh_g05` asks expenditure (MK); `hh_g06a/b` own-production;
  `hh_g07a/b` gifts/other. Numeric codes on `hh_g03b_label` / `hh_g04b_label`:
  `1 = KILOGRAMME`, `18 = GRAM`, `15 = LITRE`, `19 = MILLILITRE`.
- **Sample / EA keyspace separation** (`Malawi/_/CONTENTS.org:937-996` GH #1136,
  `7532-7635` GH #1278): 2019-20 IHS5 cross-section EAs and households carry the
  `cs-19-` prefix; IHPS 2019 panel EAs and households stay bare.

## §4 Invariants & assumptions

- Inherit `STANDING.md §4` (sanctioned `get_dataframe` IO only; pandas 3.0 safe
  assignments; privacy rule: never emit household or EA IDs in public tests,
  commits, or reports).
- **Preserve default served survey values**: neither `community_prices` nor
  `food_acquired` is rewritten or overwritten; no blind field swap (`#2634`) and
  no blind unit overwrite (`#2635`).
- **Zero unrelated cache invalidation**: keeping review helpers in top-level
  `lsms_library/_malawi_ihs5_price_review.py` (outside `Malawi/_/`) leaves
  `Malawi/_/` untouched so genuinely zero Malawi wave/country cache hashes move
  and `diagnostics.suspect_community_prices` stays byte-identical for all countries.
- **Ordinary multi-unit and missing-basis CK quotes**: multi-unit kg quotes
  (e.g. `50 kg` bags) and missing/non-numeric `ckc` quotes (e.g. blank,
  `'##N/A##'`, `'50g'`) retain their current meaning (`NumberOfUnits` numeric or
  `NA`) and are never flagged as `#2634` swaps or outliers.
- **Legitimate `quantity_consumed != quantity_purchased` rows**: rows where
  consumed quantity differs numerically from purchased quantity (e.g. `50 g`
  consumed from `1 kg` bought, or consistent unit conversion `250 mL` vs
  `0.25 L`) are never flagged as equal-numeric-amount unit conflicts.
- **Equal numeric amounts alone do not prove which unit is wrong**: empirically
  confirmed on the `Litre (15)` vs `Millilitre (19)` pair (`4` of `15`
  mL-consumed/L-bought rows have normal per-litre purchase prices, meaning the
  *consumed* unit was the typo). Rate corroboration against agreeing peer lines
  distinguishes purchase-rate outliers from uncorroborated equal-amount
  mismatches.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|---|---|---|
| Raw Module CK loading, `cs-19-` prefix, item/unit codes | reuse `malawi._CK_PRICE_SOURCES`, `malawi._price_block`, `local_tools.get_dataframe` | Exact parity with served `community_prices` and `_community_prices._malawi` |
| Leave-one-area-out peer median & count | reuse `crop_valuation._other_sellers` | Already tested in `test_gh2632_community_prices.py`; guarantees one vote per EA |
| `#2634` CK kg review flags (`price_one_large_units`, `extreme_high_rate`) | new (`_malawi_ihs5_price_review.flag_community_kg_quotes`, `review_community_prices_2019`) | `diagnostics.suspect_community_prices(..., screen='linked')` covers only 9 foods (omits code `43` hybrid maize seed) and pools gram+kg with `cluster_features` geo filter; `screen='source'` is Ethiopia-only and excludes `payment == 1` |
| `#2635` Module G1 equal-amount unit-conflict flags | new (`_malawi_ihs5_price_review.flag_food_unit_conflicts`, `review_food_unit_conflicts_2019`) | No existing diagnostic compares `hh_g03a/b` (unserved total consumption) against `hh_g04a/b` (served purchase) and `hh_g05` |

## §6 Open questions for the human

- **#2634**: Should any of the 5 flagged Module CK quotes (3 apparent swaps
  within 2x of peer median on codes `2` and `18`; 1 ambiguous code `43` quote
  at `ckb=1, ckc='5000'`; 1 extreme `13,150,150` MWK/kg maize quote) ever be
  corrected or held out in served `community_prices` or `#2484` validation?
  Current work retains all served values and provides opt-in review flags.
- **#2635**: Should any of the 8 `Gram`-consumed / `Kilogramme`-bought equal-amount
  rows (or the 17 rate-corroborated `Litre` / `Millilitre` equal-amount conflicts
  discovered during verification) receive a downstream valuation exclusion or
  provider-confirmed correction? Current work preserves all submitted units and
  payments and provides opt-in conflict flags.

---
### Phase 3 — verification

- `_malawi_ihs5_price_review.flag_community_kg_quotes` — OK (§§2–5): pure,
  non-mutating review helper using `crop_valuation._other_sellers` (one median
  vote per `(com_ck00a, v)`), requiring `>= 10` other areas, flagging
  `price_one_large_units` and `extreme_high_rate` while preserving original
  `ckb`/`ckc` and leaving ordinary multi-unit and missing-basis quotes
  unflagged.
- `_malawi_ihs5_price_review.review_community_prices_2019` — OK (§§2–5): reuses
  `malawi._CK_PRICE_SOURCES['2019-20']`, `malawi._price_block`, and
  `local_tools.get_dataframe`; leaves `malawi.py` and
  `diagnostics.suspect_community_prices` untouched (zero cache hash movement).
  Reproduces exact `#2634` counts on Malawi 2019-20 (`4,100` positive kg
  readings; `4` `price_one_large_units` on codes `2`, `18`, `43` + `1`
  `extreme_high_rate` maize quote at `13,150,150` MWK/kg vs `250` across `342`
  other areas).
- `_malawi_ihs5_price_review.flag_food_unit_conflicts` — OK (§§2–5): pure,
  non-mutating conflict-flagging helper comparing `hh_g03a/b` against
  `hh_g04a/b` and `hh_g05` on equal-numeric-amount lines (`hh_g03a == hh_g04a > 0`),
  computing item reference medians from agreeing lines only, distinguishing
  rate-corroborated purchase conflicts from uncorroborated equal-amount
  mismatches, and never flagging legitimate `quantity_consumed != quantity_purchased`
  rows.
- `_malawi_ihs5_price_review.review_food_unit_conflicts_2019` — OK (§§2–5):
  reads `Cross_Sectional/HH_MOD_G1.dta` (`cs-19-`) and `Panel/hh_mod_g1_19.dta`
  (bare) via `local_tools.get_dataframe`; reproduces exact `#2635` counts
  (`22,878` CS + `7,970` panel examined; `5` + `3` Gram-consumed/Kg-bought
  conflicts, `0` reverse; `7` Tea `901` against `4,000` MWK/kg on `2,364`
  agreeing lines + `1` Coffee `902` against `7,500` MWK/kg on `161` lines;
  `5/8` within 2x if gram) and characterizes the sibling `Litre`/`Millilitre`
  pair (`13,286` examined, `24` equal-amount mismatches, `17` rate-corroborated,
  `7` uncorroborated).
- `tests/test_gh2634_2635_malawi_ihs5_prices.py` — OK (§§1–5): covers synthetic
  controls (swaps, extreme outliers, multi-unit/missing-basis CK quotes,
  clear/reverse/uncorroborated G1 conflicts, legitimate `50 g` from `1 kg` and
  consistent unit-conversion rows, empty/missing-column guards) and held-data
  aggregate verification on Malawi 2019-20 with zero household/EA ID leakage
  and clean offline skipping.
