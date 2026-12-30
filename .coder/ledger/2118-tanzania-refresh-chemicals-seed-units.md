# Prior-Art Ledger — 2118-tanzania-refresh-chemicals-seed-units

> Per-task ledger inheriting `STANDING.md` (§0). Documents existing machinery,
> definitions, and invariants bearing on GH `#2118` (Tanzania `2014-15` Refresh
> WB 2862 Section 3B chemical label/season conflicts and Sections 4A/4B seed
> quantity-unit pairs & purchase price eligibility).

**Search tier used:** ripgrep + git (floor). Checked `lsms_library/countries/Tanzania/_/CONTENTS.org`, `tanzania_nps_inputs.py`, `tanzania_nps_plots.py`, `tanzania_input_payments.py`, `tanzania.py`, `data_scheme.yml`, `crop_expenditures.py`, `transformations.py`, `examples/tanzania_nps/{README.md,fields.md}`, and `tests/test_tanzania_early_inputs.py`.

## §1 Task, restated
Audit and verify how `LSMS_Library` serves Tanzania `2014-15` Refresh (`WB 2862`, `Tanzania/2008-15/Data/NPS-R4/`) — with `2014-15` Extended (`WB 3455`, `Tanzania/2014-15-EXT/`) as companion — in the registered table `plot_inputs` (and check `crop_expenditures` / `farm_cost_operands` / `seed_kg` applicability) for both parts of GH `#2118`:
1. Section 3B (`ag_sec_3b.dta`) short-rains herbicide (`ag3b_60/62/63`) vs pesticide (`ag3b_65a/b/c`) Stata variable-label and season-wording conflicts, all-blank `ag3b_61`, and 14-plot overlap.
2. Sections 4A & 4B (`ag_sec_4a.dta`, `ag_sec_4b.dta`) three seed quantity-unit pairs (`Q10`, `Q10a`, `Q10c`) + `Q12` payment, unit disagreements (`20` long + `5` short Refresh), missing purchase unit (`1` long Refresh), `OTHER (SPECIFY)` purchase units, and purchase unit-price eligibility.

Deliver an opt-in top-level audit module `lsms_library/_tanzania_refresh_inputs_audit.py` (zero Tanzania build-closure coupling / zero cache-hash movement) and offline + held-data regression tests in `tests/test_gh2118_tanzania_refresh_inputs.py`, plus a proposed `Tanzania/_/CONTENTS.org` addition in the evidence directory (conflict avoidance with sibling worker `b10` editing `Tanzania/_/CONTENTS.org`, `data_scheme.yml`, `derivations.yml`, `Makefile`, `tanzania_geovariables.py`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `build_round_plot_inputs`, `_slot`, `PLOT`, `SEED` | `lsms_library/countries/Tanzania/_/tanzania_nps_inputs.py:57-83,241-334` | Builds rounds 1–4 `plot_inputs` (`2008-15/_/plot_inputs.py`), keeping R4 `3B` `Herbicide` (`60/62/63`) and `Pesticide` (`65a/65b/65c`) separate under `season='short rains'`, and serving `Unit_purchased` from `10c_2` separately from `u` (`10_2`). | `tests/test_tanzania_early_inputs.py` | reuse (verify, do not modify) |
| `SOURCES`, `COVER`, `YEAR_QUESTIONS` | `lsms_library/countries/Tanzania/_/tanzania_nps_plots.py:139-227` | Checksum-pinned member manifest for R1–R4 + Extended (`WB 2862` and `WB 3455`). | `tests/test_tanzania_early_inputs.py` | reuse |
| `members` | `lsms_library/countries/Tanzania/_/tanzania_nps_crops.py` | Checksum-pinned Section 4A/4B crop/seed members for R1–R4 + Extended. | `tests/test_tanzania_early_inputs.py` | reuse |
| `_unit_preferred_labels`, `_SEED_UNIT_LABELS`, `_LIQUID_UNIT_LABELS` | `lsms_library/countries/Tanzania/_/tanzania.py:1407-1435` | Canonicalizes Tanzania unit codes to Preferred Labels (`Kg`, `20l Bucket`, `Small Cup`, `Large Cup`, `Litre`, `Millilitre`, `Unknown`). | `tests/test_gh637_tanzania_unit_grain.py`, `tests/test_tanzania_early_inputs.py` | reuse |
| `get_dataframe`, `countries_root` | `lsms_library/local_tools.py:2506`, `lsms_library/paths.py` | Sanctioned data reading and config-root resolution (`STANDING.md §2/§4`). | yes | reuse |
| `_purchase_lines`, `_flat` | `lsms_library/crop_expenditures.py:287-335` | Cross-country purchase-line classification using `Unit_purchased` (`bought_u`) separately from `u`; Tanzania is not currently listed in `crop_expenditures`. | `tests/test_crop_expenditures*.py` | inspect only |
| `seed_kg` | `lsms_library/transformations.py:9787` | Converts total seed applied (`Quantity` in `u`) to kg; never divides payment by `u`. | yes | inspect only |
| `audit_refresh_3b_chemicals`, `audit_refresh_4ab_seed_units`, `verify_served_2014_15_plot_inputs`, `audit_tanzania_refresh_inputs_held` | `lsms_library/_tanzania_refresh_inputs_audit.py` | Top-level read-only diagnostic/audit helpers for GH `#2118` covering all 3 seed qty-unit pairs (`Q10`/`Q10a`/`Q10c`) + `Q12` price eligibility and `3B` chemical overlap/Q61 checks, decoupled from Tanzania build closures. | `tests/test_gh2118_tanzania_refresh_inputs.py` | new |

## §3 Definitions & conventions in force
- **Canonical `plot_inputs` index & columns**: `lsms_library/countries/Tanzania/_/data_scheme.yml:600-710` (`(t, i, plot_id, input, crop, u, season, input_obs)`, with `Unit_purchased` optional str canonicalized at build time per GH `#637` ruling 2026-10-23 / Burkina `#1188` precedent, `Value_purchased` optional float per GH `#2395`).
- **`U_UNKNOWN` (`'Unknown'`)**: `OTHER (SPECIFY)` (`5` for seed, `4` for liquid chemicals) maps to `'Unknown'`; an unasked / missing `Unit_purchased` stays `<NA>` (`Tanzania/_/CONTENTS.org:3162-3178`, `#1041`).
- **R4 `3B` chemical questions**: `Tanzania/_/CONTENTS.org:81-83,115-120,3425-3429,3474-3476` and `examples/tanzania_nps/fields.md:145-147` — Stata labels on `ag3b_60/62/63` retain stale `"pesticide/ herbicide"` and `"long rainy season 2014"` wording, and `ag3b_65a` retains `"long rainy season 2014"`, while both English & Swahili printed forms p. 12 ask about short-rains herbicide at Q60/62/63 and short-rains pesticide at Q65a/b/c.
- **R4 `4A`/`4B` seed quantity-unit pairs**: `Tanzania/_/CONTENTS.org:83-87,3459-3464,3477-3482` and `examples/tanzania_nps/fields.md:149-155` — total used (`Q10_1/2`), prior-season carry-over (`Q10a_1/2`), purchased (`Q10c_1/2`), and payment (`Q12`). Purchase unit (`Q10c_2`) is independent of total unit (`Q10_2`); missing purchase unit stays unresolved and never borrows `Q10_2`.
- **Single-wave local reads**: `Country('Tanzania')['2014-15'].plot_inputs()` reads the `2008-15` wave parquet (`11,236` rows for `2014-15` across Refresh `WB 2862` and Extended `WB 3455`) without triggering `Country._join_v_from_sample` across unprojected `2019-20`/`2020-21` waves.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO via `get_dataframe`, `countries_root()`, pandas 3.0 compliance).
- **Zero build-closure coupling**: `lsms_library/_tanzania_refresh_inputs_audit.py` lives at package top level and is never imported by any file under `lsms_library/countries/Tanzania/`, guaranteeing `0` movement in `framework_imports_fingerprint`, `Wave._input_hash('plot_inputs')`, and `Country._table_cache_hash('plot_inputs', ...)`.
- **No silent edits to `Tanzania/_/CONTENTS.org`, `data_scheme.yml`, `derivations.yml`, `Makefile`, `tanzania_geovariables.py`, or `2008-15/_/plot_inputs.py`** (conflict-avoidance guardrail and `Independent Wave Leaves` SHA-256 pin at `data_scheme.yml:36-41`).
- **No mutation of input frames**: pure-DataFrame audit functions copy/construct fresh frames and keep reported zeros distinct from unasked `NA`s and missing purchase units distinct from `OTHER (SPECIFY)` (`Unknown`) and unit disagreements.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Raw Stata file reading | reuse (`get_dataframe`) | `STANDING.md §4` sanctioned IO |
| Served `2014-15` `plot_inputs` table | reuse (`Country('Tanzania')['2014-15'].plot_inputs()` / `tanzania_nps_inputs`) | Already separates `3B` `Herbicide` & `Pesticide` in `short rains` and keeps `Unit_purchased` distinct from `u` |
| 3-pair seed unit + purchase price eligibility & 3B overlap audit | new (`lsms_library/_tanzania_refresh_inputs_audit.py`) | `plot_inputs` intentionally omits saved-seed `Q10a` and does not compute seed unit prices; an explicit opt-in top-level audit module checks all 3 pairs, Q61 blankness, and price-denominator eligibility without altering Tanzania build closures |

## §6 Open questions for the human
- None blocking `#2118`. Note for coordinator merge: `Tanzania/_/CONTENTS.org` already documents the `#2118` summary counts in three places (lines 81–87, 3425–3429, 3459–3482); the proposed dedicated consolidation section is provided in `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org` for clean integration after `b10` merges.

---
### Phase 3 — verification (fill at task end)
- `audit_refresh_3b_chemicals` — `OK (anchored on §2/§3/§4)`: pure-DataFrame, non-mutating, separates short-rains herbicide (`ag3b_60/62/63`) and pesticide (`ag3b_65a/b/c`), reports `ag3b_61` blankness, flags off-gate answers, verified on synthetic + held WB 2862 (`20` / `92` / `14` overlap) and WB 3455 (`0` / `19` / `0`).
- `audit_refresh_4ab_seed_units` — `OK (anchored on §2/§3/§4)`: pure-DataFrame, non-mutating, preserves all three seed qty-unit pairs (`Q10`/`Q10a`/`Q10c`) + `Q12` payment verbatim, separates unasked vs reported zeros, counts missing units (`1`), `OTHER` units (`123`/`32`), and disagreements (`20`/`5`) separately, and flags any price attempt lacking an identifiable purchase-unit denominator without borrowing `Q10_2`.
- `verify_served_2014_15_plot_inputs` — `OK (anchored on §2/§3)`: reconciles served `2014-15` `plot_inputs` against raw WB 2862 & WB 3455 audit counts with zero collisions and zero unit-borrowing.
- `audit_tanzania_refresh_inputs_held` — `OK (anchored on §4/§5)`: sanctioned IO only (`get_dataframe` + `countries_root()` + `Country('Tanzania')['2014-15'].plot_inputs()`), zero build-closure coupling (all 5 `plot_inputs` hashes identical pre/post).
