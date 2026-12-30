# Prior-Art Ledger — GH #2485 (Senegal 2021-22 `plot_inputs` `"Sac Gros"` Audit)

> Per-task ledger following `.coder/ledger/TEMPLATE.md`. Inherits the repo §0
> baseline in `.coder/ledger/STANDING.md`, `AGENTS.md`, and
> `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git (floor); direct inspection of released L1
`.dta` blobs via `lsms_library.local_tools.get_dataframe` and served
`Country('Senegal')` frames.

## §1 Task, restated
Complete items 1–3 of GH #2485 as a pre-ruling empirical audit and sensitivity
measurement for Senegal `2021-22` `plot_inputs` without mutating any served
table values or moving any cache hash (item 4 of GH #2485 reserves any served
unit change for a maintainer ruling, marked as a derivation with the recorded
unit preserved):

1. State and implement a deterministic, pre-stated line-by-line classification
   rule for Senegal `2021-22` `s16bq03b == 2` (`"Sac Gros"`, `5,452` positive
   lines; `5,487` total raw applied including `35` missing-quantity lines;
   `5,450` positive / `5,485` total served after GH #2214's two
   `use-from-plot-sacks` rows `60319` and `72888`) into `likely_kilograms`,
   `likely_sacks`, or `open_ambiguous`, plus identify the `15` uncorrected
   mineral-fertilizer purchases recorded in `s16bq09b == 2` (`Kilogramme`) at
   the price of a 50 kg sack (distinct from the 6 Senegal 2021-22 / 235
   corpus-wide purchases already corrected under GH #2214).
2. Check `s16bq03b` vs `s16bq09b` code-1 / code-2 labels and exact-match
   behavior across Senegal `2018-19` and all seven other held `2021-22` EHCVM
   releases (`Benin`, `Burkina_Faso` Panel & Cross_Section, `CotedIvoire`,
   `Mali`, `Niger`, `Togo`).
3. Quantify exact `seed_kg` and `nitrogen_kg` totals, positive-household
   counts, medians, p90s, and implied kg/ha for Senegal `2021-22` under
   current served `plot_inputs`, reclassifying `likely_kilograms` → `'Kg'`
   (with `open_ambiguous` unchanged vs `Quantity = NA`), adding the 15
   sack-priced kg purchases, and converting `likely_sacks` at 50 kg.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `s16b_plot_inputs`, `USED_UNITS`, `PURCHASE_UNITS`, `GIFT_UNITS` | `lsms_library/countries/Senegal/_/s16b_2021.py:44-182` | Lossless raw transport + guarded public projection for Senegal `2021-22` `plot_inputs`; documents code-1 asymmetry (`Kg` vs `Gramme`) | `tests/test_senegal_1483_s16b.py`, `tests/test_gh1737_senegal_input_units.py` | reuse (read-only; untouched) |
| `build()` | `lsms_library/countries/Senegal/2021-22/_/plot_inputs.py:19-45` | Applies GH #2214 `correct_s16b`/`stamp_s16b`, GH #2343 manure-98 derivation, and GH #1737 `served_unit_labels` on acquisition units | `tests/test_gh1737_senegal_input_units.py`, `tests/test_gh2214_s16b_corrections.py`, `tests/test_gh2343_manure_total_98.py` | reuse (untouched) |
| `correct_s16b`, `stamp_s16b`, `REVIEWED` | `lsms_library/s16b_corrections.py:1-542`, `lsms_library/_s16b_decisions.py:394-410` | Applies the 6 Senegal 2021-22 `purchase-in-50kg-sacks`, 1 `purchase-unit-read-as-kilogram`, and 2 `use-from-plot-sacks` (`60319`, `72888`) decisions | `tests/test_gh2214_s16b_corrections.py` | reuse (`REVIEWED` read-only) |
| `seed_kg`, `nitrogen_kg` | `lsms_library/transformations.py:9570-9890` | Mechanical reductions over `plot_inputs` using metric/declared unit factors; emit `seed_partial_plots` / `nitrogen_partial_plots` diagnostics | `tests/test_gh2214_s16b_corrections.py`, `tests/test_gh2451_mali_fertilizer_sacks.py` | reuse (untouched; PR #2693 edits `transformations.py`) |
| `get_dataframe` | `lsms_library/local_tools.py:805` | Sanctioned L1/DVC reader with tier-B missing-code decoding (`s16bq09c = 9,999 -> NA`) | `tests/test_gh2161_*` | reuse (per `STANDING.md §4`) |
| `_senegal_2021_sac_gros_audit.py` | `lsms_library/_senegal_2021_sac_gros_audit.py` | Standalone, unimported audit module: pre-stated classifier, 15 sack-priced purchase detector, cross-EHCVM code-2 table, `seed_kg`/`nitrogen_kg` impact | `tests/test_gh2485_senegal_2021_sac_gros.py` | **new** (unimported by any builder -> 0 cache hashes moved) |

## §3 Definitions & conventions in force
- **Canonical `plot_inputs` schema**: `lsms_library/data_info.yml` and
  `lsms_library/countries/Senegal/_/data_scheme.yml:275-318` — household × input
  grain `(t, i, input, crop, u)` with `plot_id = 'Farm-level'` in `Feature()`.
- **Unit-card asymmetry**: `lsms_library/countries/Senegal/_/s16b_2021.py:44-48`
  and `Senegal/_/CONTENTS.org:1326-1334,1420-1436,2309-2326` — `s16bq03b` uses
  the 10-code parcel-manure card (`1 = Kg`, `2 = Sac Gros`, ..., `10 = Autre`)
  whereas `s16bq07b` and `s16bq09b` use the 5-code EHCVM card (`1 = Gramme`,
  `2 = Kilogramme`, `3 = Tonne`, `4 = Litre`, `5 = Charrettée`).
- **GH #2214 reviewed corrections**: `.coder/ledger/sweep-ehcvm-sack-units-20261224.md`
  §3–§4 and `Senegal/_/CONTENTS.org:2051-2065` — 20× input-wave median screen
  identifies sack-priced kg purchases; Senegal 2021-22 has 6 `purchase-in-50kg-sacks`
  lines already corrected (the exact 6 whose `s16a` parcel reports are all `Sac`
  and sum to `s16bq09a`) plus 2 `use-from-plot-sacks` lines (`60319`, `72888`)
  leaving the broader `Sac Gros` question open under GH #2485.
- **Pre-ruling non-mutation rule**: GH #2485 item 4 requires maintainer approval
  before changing any served `plot_inputs` unit, and any future unit change must
  be stamped as a derivation keeping the recorded unit reachable.

## §4 Invariants & assumptions
- All `STANDING.md §4` invariants (sanctioned `get_dataframe` IO only; no DVC
  CLI; pandas 3.0 safe).
- **Zero served-value mutation & zero cache-hash movement**: `_senegal_2021_sac_gros_audit.py`
  must NEVER be imported by any country/wave script, `s16b_2021.py`,
  `s16b_corrections.py`, `ehcvm.py`, `local_tools.py`, or `transformations.py`.
- **`vague` is excluded from the classifier**: `vague` (`1` vs `2`) is used
  solely as an independent post-hoc validation axis so the physical/economic
  rule can independently confirm the Vague 1 (5-code card) vs Vague 2 (hybrid
  10-code card) structural split.
- **Farm-area lower-bound asymmetry**: `farm_area_ha` from `s16a` is total
  household cultivated area across all plots, not crop-specific planted area.
  Therefore `q_used / farm_area_ha` is a *lower bound* on crop-specific rate:
  an upper-bound violation under 50 kg sacks (`50 * q_used / farm_area_ha > hi`)
  rules out sacks cleanly, whereas a low `q_used / farm_area_ha` on an
  uncorroborated seed crop is NOT evidence of sacks and stays `open_ambiguous`.
- **Conflict conservatism**: when direct acquisition evidence (`vote_acq`) and
  parcel-level `s16a` evidence (`vote_plot`) disagree (`kg` vs `sack`), the line
  is classified `open_ambiguous` rather than overridden by an agronomic rate.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Raw `s16b` / `s16a` reads | reuse `get_dataframe` | `STANDING.md §4` (handles L1 + tier-B `9,999` decoding) |
| GH #2214 reviewed record set | reuse `s16b_corrections.REVIEWED` | Single source of truth for already-corrected Senegal 2021-22 lines |
| `seed_kg` / `nitrogen_kg` | reuse `transformations.seed_kg` / `nitrogen_kg` | Exact canonical reductions & `partial_plots` diagnostics; `transformations.py` untouched |
| `farm_area_ha` | align with `plot_features_for_wave` (`s16aq47` else `s16aq09a/b`) | Needed at `(grappe, menage)` native grain for raw `s16b` audit; matches `Country('Senegal').plot_features()` |
| Classification & cross-EHCVM audit | new `_senegal_2021_sac_gros_audit.py` | Pre-ruling diagnostic module intentionally outside all build closures |

## §6 Open questions for the human (maintainer ruling needed for GH #2485 item 4)
1. **Should `likely_kilograms` `Sac Gros` lines (`4,627` positive raw / `4,625` served) be re-served with `u = 'Kg'` under a registered derivation?**
   - Option A (Recommended): Reclassify direct-corroborated + rate-corroborated `likely_kilograms` (`4,625` served rows) to `u = 'Kg'` under a new `Senegal::plot_inputs::sac-gros-read-as-kilogram` derivation (retaining raw `s16bq03b = 2` in the lossless transport), recovering Senegal `2021-22` `seed_kg` from `29,203` to `300,673 kg` (`511 -> 2,212` HH) and `nitrogen_kg` from `1,033` to `55,095 kg N` (`52 -> 767` HH).
   - Option B (Direct-evidence only): Reclassify ONLY Tier 1/2 direct-corroborated `likely_kilograms` (`2,519` rows: purchase/gift/plot-matched, excluding the `2,075` rate-only seed rows, `24` rate-only phyto rows, and `9` rate-only fertilizer rows).
   - Option C (Keep as recorded): Keep all `Sac Gros` rows as recorded and document the `vague`-1/2 menu mismatch as a known caveat only.
2. **Treatment of `open_ambiguous` (`626` positive rows, including `11` direct conflicts) and `likely_sacks` (`199` positive rows)**:
   - Keep as recorded `u = 'Sac Gros'` (recommended; zero impact on `seed_kg`/`nitrogen_kg` unless a sack weight is assumed) vs blank `Quantity = NA` on `open_ambiguous` vs convert `likely_sacks` at 50 kg/sack (`+4,600 kg` seed, `+8,370 kg N`).
3. **The `15` uncorrected sack-priced mineral-fertilizer kg purchases on `s16bq03b == 2` (plus `1` on `s16bq03b == 3`, record `48725`, for `16` total at `ratio >= 20`)**:
   - Extend GH #2214's `purchase-in-50kg-sacks` / `use-in-50kg-sacks` review to the subset corroborated by `s16a` sacks (`6` rows on `s16bq03b == 2`, plus `48725` on `s16bq03b == 3`), or all `15`/`16` (`+892.00` / `+900.50 kg N`)?

---
### Phase 3 — verification (fill at task end)
Anchored check against §§2–5:

- `lsms_library/_senegal_2021_sac_gros_audit.py::classify_sac_gros_lines` — `OK (anchored on §§3–5)`: deterministic pre-stated 3-tier classifier excluding `vague`; preserves raw files untouched; verified against synthetic edge cases and all 5,452 positive Senegal 2021-22 `s16bq03b == 2` rows.
- `lsms_library/_senegal_2021_sac_gros_audit.py::find_sack_priced_mineral_purchases` — `OK (anchored on §§2–3)`: reuses `s16b_corrections.REVIEWED` for GH #2214 exclusion and applies the 20× input-wave median screen (`22` total -> `6` GH #2214 + `15` uncorrected on `s16bq03b == 2` + `1` on `s16bq03b == 3`).
- `lsms_library/_senegal_2021_sac_gros_audit.py::audit_ehcvm_unit_code_2` — `OK (anchored on §4)`: sanctioned `get_dataframe` reads across 9 EHCVM releases; confirms Senegal 2021-22 is the sole wave with the `1=Kg, 2=Sac Gros` vs `1=Gramme, 2=Kilogramme` numbering shift.
- `lsms_library/_senegal_2021_sac_gros_audit.py::summarize_seed_and_nitrogen_impact` — `OK (anchored on §§2, 5)`: reuses `transformations.seed_kg` and `transformations.nitrogen_kg` on non-mutating counterfactual copies; zero edits to `transformations.py` or any served table; verified `0 / 199` country cache hashes, `0 / 416` wave input hashes, `0 / 18` `plot_inputs.py` framework fingerprints, and `0 / 7` `build_transforms` fingerprints moved.
- `lsms_library/countries/Senegal/_/CONTENTS.org` — `OK (anchored on §3)`: records the Vague 1 vs Vague 2 root cause, 5,452 classification breakdown, 15/16 uncorrected sack-priced mineral-fertilizer lines, 9-release cross-EHCVM comparison, and `seed_kg`/`nitrogen_kg` sensitivity table; no other country's `CONTENTS.org` touched.
- `tests/test_gh2485_senegal_2021_sac_gros.py` — `OK (anchored on §§2–4)`: 5 offline synthetic tests (including build-closure check) + 4 `@pytest.mark.requires_s3` held-data pinning tests; zero runtime `pytest.skip(...)`.
