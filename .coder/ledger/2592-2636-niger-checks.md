# Prior-Art Ledger — Niger ECVMA 2014–15 Full-Tiya Sub-100g Cereal Quotes & EHCVM 2021–22 Section 16C Plot-Link Audit (GH #2636, GH #2592)

> Living, git-tracked prior-art ledger for Bundle 3 (`GH #2636`, `GH #2592`),
> inheriting the repo §0 baseline in [STANDING.md](STANDING.md), `CLAUDE.md`,
> and `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git (floor) at `6022015c520a35ec880e4c94cb0a981bcfa6e1c3`. GitNexus was not used.

## §1 Task, restated

Two Niger audit-and-diagnosis tasks that preserve all native served microdata
values while exposing opt-in review diagnostics and accurate scheme
qualifications:

1. **GH #2636 (Niger ECVMA `2014-15` `community_prices`)**: Audit the eight
   sub-100g full-tiya cereal (`Maïs en grain`, `Mil`, `Sorgho`, varieties
   `7013`, `7014`, `7022`, `7053`, `7054`) readings carrying `cs07q03 == 2`
   (`gramme`) in `comprixcs07.dta` (visit 1: 1 of 942 served slots) and
   `COMPRIXC07P2.dta` (visit 2: 7 of 1,133 served slots), checking all three
   shared-unit `(price, qty)` slots, same-form cereal peers, cross-visit
   cluster evidence, `2011-12` visits 1–2 (`0` sub-100g slots), and the held
   community questionnaires (`ecvma2014_quest_com_p1.pdf`,
   `ECVMA2_P2_Quest_COM.pdf`). Note: `lsms_library/metrology/_food_markets.py`
   named in `#2636` does **not** exist on `6022015c520` (nor in repository
   history); expose an opt-in full-tiya lookup and review-only sub-100g screen
   in `lsms_library/countries/Niger/_/niger_diagnostics.py` without changing
   served `community_prices`.
2. **GH #2592 (Niger EHCVM `2021-22` `crop_production` / `plantings` /
   `plot_features`)**: Verify the Section 16C vs 16A plot-link discrepancies
   (`16,468` raw 16C rows -> `12,933` coded rows across `5,727` distinct plot
   keys: `5,723` matched to 16A, `4` keys / `9` lines unmatched; `1,654`
   different crop count, `867` principal crop absent, `1,865` either; `554`
   share sums > 100 (`526` complete + `28` with blanks); `1,887` any of the 5
   checks across `4,294` records in `772` households, all in fieldwork group 1),
   confirm `production_obs` uniqueness and `1,818` Section 16D household-crop
   sales reconciling to `104,959,545` FCFA, confirm no plot crosswalk or errata
   ships in the held `2021-22` release, tighten the plot-match completeness
   qualification in `lsms_library/countries/Niger/_/data_scheme.yml` (where
   `GH #2575` commit `d63208069` already replaced `"verified 100% join on the
   EHCVM waves"`), and expose an opt-in plot-link screening helper in
   `lsms_library/countries/Niger/_/niger_diagnostics.py` that reuses
   `lsms_library/ehcvm_plantings.py`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `CS07_TRIPLES`, `_community_price_slots`, `derive_cs07_first_entry`, `_cs07_2014_visit2`, `_finish_community_prices` | `lsms_library/countries/Niger/_/niger.py:3360–3760` | Builds 2011–12 and 2014–15 CS07 `community_prices` with `#1087` first-entry selection, `#1088` sentinels, `#2335` visit-2 dual-form numbering and 40+43 inferred-gram units | `tests/test_gh1087_niger_second_entries.py`, `tests/test_gh2161_census_code_values.py` | reuse (read-only; do NOT edit `niger.py`) |
| `derive_cs07_inferred_grams`, `inputs_cs07_inferred_grams` | `lsms_library/countries/Niger/_/niger.py:3654–3707` | Reviewed `#2335` `Kg -> Gramme` inference for by-kilo varieties only (digest-pinned) | `tests/test_gh1087_niger_second_entries.py` | reuse as precedent (do not alter for unresolved sub-100g cereal slots) |
| `lsms_library/countries/Niger/2014-15/_/community_prices.py` | `community_prices.py:1–65` | Wave builder for 2014–15 visit 1 (`comprixcs07.dta`) and visit 2 (`COMPRIXC07P2.dta`) | via `Country('Niger').community_prices` | reuse (do not mutate served values) |
| `ehcvm_plantings.read_roster`, `parcel_ids`, `uncoded_16c`, `_plot_checks`, `_niger_2021_plot_checks`, `section16` | `lsms_library/ehcvm_plantings.py:29–245` | Reads unfiltered 16C with `SourceObservation`, computes `RepeatedCropCode`, `BothStandTypes`, `SharesOver100`, `PartialShares`, `CropCountMismatch`, `PrincipalCropAbsent`, `HouseholdPlotConflict` | `tests/test_gh2575_west_african_plantings.py` | **reuse directly** in `niger_diagnostics.py` (no formula reinvention) |
| `lsms_library/countries/Niger/2021-22/_/crop_production.py` | `crop_production.py:1–198` | Builds 2021–22 `crop_production` with constructed `production_obs` (`row:<dvc_fp>:<pos>`), exact-duplicate drop on `s16d` (`#824`), and `#1457` `Farm-level` sales | `tests/test_gh2575_west_african_plantings.py`, `tests/test_niger_crop_survey_kg.py` | reuse (preserve all rows, codes, `production_obs`, and sales) |
| `lsms_library/_community_prices.py` | `_community_prices.py:1–191` | Opt-in review screens for Ethiopia/Malawi/Tanzania community price rates (`#2652`) | community price diagnostic tests | reference pattern only (Niger CS07 full-tiya lookup is separate) |
| `lsms_library/countries/Niger/_/niger_diagnostics.py` | new module | Opt-in review helpers for `#2636` (sub-100g full-tiya cereal screen, neighbor-slot audit, full-tiya lookup + withholding diagnostic) and `#2592` (16C/16A plot-link screen wrapping `ehcvm_plantings`, 1:1 `crop_production` join, and `s16d` reconciliation) | `tests/test_gh2636_niger_tiya_grams.py`, `tests/test_gh2592_niger_s16c_plot_links.py` | new (sibling module; keeps `niger.py` untouched for Bundle 1) |

## §3 Definitions & conventions in force

- **Sanctioned IO & Pandas 3.0**: per [STANDING.md](STANDING.md) §3–§4 (`get_dataframe`, `countries_root`, no `inplace=`, nullable `'boolean'`/`'Int64'`/`'Float64'`/`'string'` dtypes).
- **CS07 shared-unit & dual-questionnaire rules**: `lsms_library/countries/Niger/_/CONTENTS.org` lines 3557–3678 (`GH #2335`) and `.coder/ledger/2335-niger-community-price-units.md`, `.coder/ledger/2335-niger-second-price-visit.md`. In 2014–15, one unit column (`cs07q03` in visit 1, `CS07Q03` in visit 2) covers all three `(Price, Quantity)` slots; visit 1 applies `#1087` first-entry selection, while visit 2 retains both questionnaires in the repeated community (`obs` 1–3 and 4–6) with `second_entry_disagrees = NA`.
- **Full-tiya cereal varieties**: `7013` (white maize), `7014` (yellow maize), `7022` (millet), `7053` (white sorghum), `7054` (red sorghum). Printed forms (`ecvma2014_quest_com_p1.pdf` p. 17, `ECVMA2_P2_Quest_COM.pdf` p. 2) say `"vendu en vrac"`; attached `.dta` labels say `"vendu à la tia"`.
- **Multi-plot sales (`GH #1457`)**: `lsms_library/countries/Niger/_/CONTENTS.org` lines 3942–3983. In 2021–22, exact duplicates in `s16d` are dropped first (`#824`), leaving `1,818` sales totalling `104,959,545` FCFA (`1,265` on single harvest lines = `68,629,070` FCFA; `553` on `plot_id = 'Farm-level'` = `36,330,475` FCFA, including `144` sales / `4,585,225` FCFA with multiple lines on one recorded plot key).
- **EHCVM 2021–22 16A/16C placement checks (`GH #2575`, `GH #2592`)**: `lsms_library/countries/Niger/_/CONTENTS.org` lines 8227–8308 and `lsms_library/ehcvm_plantings.py:172–199`. All five checks (`CropCountMismatch`, `PrincipalCropAbsent`, `RepeatedCropCode`, `BothStandTypes`, `SharesOver100`) and `HouseholdPlotConflict` are defined on the original unfiltered 16C rows matched to 16A on `(grappe, menage, field, parcel)`. `SourceObservation` in `plantings` equals `production_obs` in `crop_production` 1:1 across all `12,933` coded lines.

## §4 Invariants & assumptions

- Repo-wide invariants per [STANDING.md](STANDING.md) §4.
- **Do NOT edit `lsms_library/countries/Niger/_/CONTENTS.org`** (sibling PRs `#2681`, `#2683`, `#2688` edit it; deliver proposed additions via `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org`).
- **Do NOT edit `lsms_library/countries/Niger/_/niger.py`** (Bundle 1 edits `inputs_survey_kg_estimate` there).
- **Preserve all native served values**: neither `community_prices` (`#2636`) nor `crop_production` / `plantings` (`#2592`) may have values altered, rows dropped, parcel assignments inferred, or shares rescaled without an explicit maintainer ruling.
- **100 g screen is review-only (`#2636`)**: the default `full_tiya_cereal_lookup(..., min_quantity_g=None)` preserves every served reading; withholding `< 100 g` is opt-in only.
- **Cache hash isolation**: `lsms_library/countries/Niger/_/data_scheme.yml` enters `Country._table_cache_hash`; its edit is isolated in its own commit with all hash diffs recorded.
- **Privacy**: never print household IDs or private microdata rows in commit messages, tests, or evidence reports; report aggregate counts, variety/crop codes, slot distributions, and medians only.
- **Admitted L1 scope**: worker L1 cache holds `Niger/2011-12`, `Niger/2014-15`, `Niger/2021-22` (not `2018-19`). Single-wave tests that read `2021-22` `crop_production` or `plantings` must avoid triggering an unscoped `Country('Niger').sample()` across `2018-19`; use `Wave('2021-22', '2021-22', Country('Niger')).grab_data(...)` or direct `get_dataframe` reads on admitted waves.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| 2011–12 & 2014–15 `community_prices` reads | reuse `Country('Niger').community_prices(waves=...)` & `get_dataframe` | Existing CS07 pipeline handles `#1087`, `#1088`, `#2335` cleanly |
| Full-tiya cereal gram screen & lookup (`#2636`) | new in `Niger/_/niger_diagnostics.py` | `metrology/_food_markets.py` does not exist on `6022015c520`; keeping helper in `niger_diagnostics.py` avoids touching `niger.py` and keeps served tables unchanged |
| 2021–22 16C/16A 5-check flags (`#2592`) | **reuse** `ehcvm_plantings._plot_checks`, `_niger_2021_plot_checks`, `read_roster`, `parcel_ids`, `uncoded_16c` | Exact tested implementation already landed in `#2575`; `niger_diagnostics.py` wraps it into a `(t, i, plot_id)` + `crop_production` opt-in screen without duplicating formulas |
| 2021–22 `s16d` sale reconciliation | reuse `crop_production.py`'s exact-duplicate rule (`duplicated(keep='first')`) | Directly checks conservation against `1,818` sales / `104,959,545` FCFA |
| `data_scheme.yml` plot-match qualification | extend lines 341–344 (previously 338–339) | `#2575` (`d63208069`) already removed `"verified 100% join"`; tighten to name fieldwork group 1, `#2592`, 1:1 `production_obs` <-> `plantings.SourceObservation` screening, and `s16d` conservation |

## §6 Open questions for the human

- **GH #2636**: Whether the three Visit-2 `3.0` readings (`7022` at 350 and 500 XOF; `7053` at 300 XOF — matching `u=1` kg peers at `3.0 kg` and a same-form `v7022 (u=1 kg): (350, 3.0)` entry), the four Visit-2 `1.0` readings (`7013` and `7014` at 450–900 XOF — matching `1 tiya`, including slot 2 of a row whose slot 1 is `(400, 2,905 g)` and Visit-1 same-site `u=3 (tia)` `(700, 1.0)`), and the one Visit-1 `23.2` reading (`7022` at 600 XOF beside same-form `2,360–2,667 g` peers, a plausible 100x decimal shift) should receive reviewed-set derivations (like `#2335`) or remain flagged native values awaiting INS confirmation.
- **GH #2592**: Whether an upstream corrected release (`NER_2021_EHCVM-2_v02_M`, seen in WB catalog 6276 per `SOURCE.org` but not held locally) resolves the fieldwork-group-1 Section 16C plot-assignment mismatch, and whether any downstream yield transformation should default-warn or remain opt-in screened via `plantings` / `niger_diagnostics`.

---
### Phase 3 — verification (fill at task end)
Anchored check against §§2–5 on worker branch `dispatch/3b4ccc4f0a61449ea156c9312547ea8d`:

- `Niger/_/data_scheme.yml` (`crop_production` note) — **OK** (§3, §4, §5): qualifies 2021–22 fieldwork-group-1 plot-match completeness (`4` unmatched keys / `9` lines; `1,887` flagged matched keys / `4,294` lines / `772` households), cites `GH #2575` & `GH #2592`, documents 1:1 `production_obs` <-> `plantings.SourceObservation` linkage and conserved `1,818` sales (`104,959,545` FCFA); isolated in its own commit (`cbca54436`), updating all 33 Niger `_table_cache_hash` entries with zero served-data changes.
- `Niger/_/niger_diagnostics.py:screen_full_tiya_cereal_grams`, `flag_sub_100g_full_tiya_cereals`, `full_tiya_cereal_lookup`, `compare_full_tiya_withholding`, `inspect_cs07_neighbor_slots` — **OK** (§2, §4, §5): read-only opt-in review helpers; `min_quantity_g=None` default preserves all native served `community_prices`; uses sanctioned `get_dataframe` / `countries_root`; does not touch `niger.py` or `CONTENTS.org`.
- `Niger/_/niger_diagnostics.py:niger_2021_s16c_plot_checks_from_raw`, `niger_2021_plot_link_flags`, `reconcile_niger_2021_s16d_sales` — **OK** (§2, §3, §5): directly reuses `ehcvm_plantings.read_roster`, `uncoded_16c`, `parcel_ids`, `_plot_checks`, and `_niger_2021_plot_checks` (no formula reinvention); preserves original codes, shares, `production_obs`, harvest quantities, and all `1,818` Section 16D sales (`104,959,545` FCFA).
- `tests/test_gh2636_niger_tiya_grams.py` & `tests/test_gh2592_niger_s16c_plot_links.py` — **OK** (§4): 11/11 tests passed (synthetic + held-data aggregate pins, zero household IDs exposed); plus 24 passed / 23 `requires_s3`-skipped in `test_gh1087_niger_second_entries.py` and `test_gh2575_west_african_plantings.py`.
- Note on `_table_cache_hash` (§4): adding `Niger/_/niger_diagnostics.py` under `lsms_library/countries/Niger/_/` also shifts all 33 Niger `_table_cache_hash` entries (country `_/` helper directory is part of the country fingerprint); recorded alongside the `data_scheme.yml` hash diff in `$SUCODER_DISPATCH_EVIDENCE_DIR/report.md`.
