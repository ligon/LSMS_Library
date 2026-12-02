# Prior-Art Ledger -- GH #1722: Burkina Faso 2021-22 crop kilograms

> Per-task ledger.  Inherits `STANDING.md` (§0 baseline), `CLAUDE.md` and
> `lsms_library/data_info.yml`.  Edit in place; git is the journal.

**Search tier used:** ripgrep + git floor (gitnexus not used).  Anchors as of
development `44a92158d`.

## §1 Task, restated
Ruling @ligon 2026-12-01 on GH #1722: serve both kilogram fields of the Burkina Faso
2021-22 panel (6224, held release v01 by content, kept by the #1276 ruling of the same
day) in the script-path table `crop_production`.  `s16cq16c` ("16C.16c. Estimation
Quantite totale UML en kg") becomes the optional column `Quantity_kg` on its s16c line,
kept labelled `harvest-to-date` where that key applies; `s16dq05c` ("16D.05c. Estimation
Quantite totale UML en kg du produit vendu") becomes `Quantity_sold_kg`, a literal sale
TOTAL riding with the s16d sale on whichever row the sale is placed (single line or
Farm-level).  No consumer reads `Quantity_sold_kg` by default
(`median_price_valuation` only through an explicit `kg_qty=`).  The 2018-19 wave is
untouched: there `s16cq16c` is the SOLD product's state, so the wiring lives in the
2021-22 wave script only.  Before wiring: coverage and eligibility (nonpositive and
sentinel values) on the held release.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| Burkina 2021-22 builder | `lsms_library/countries/Burkina_Faso/2021-22/_/crop_production.py` | s16c lines + s16d sales (option (d), by crop CODE), harvest-to-date, harvest-from-dispositions, `Condition_sold` merged on (i, crop) and masked to the sale row (`carries`) | `tests/test_burkina_faso_2021_crop_production.py` | extend |
| `derive_hh_crop_sale_attachment` | `lsms_library/ehcvm.py:1479` | places a sale on its single line or a Farm-level row; carries only `_SALE_COLUMNS` (`ehcvm.py:1455`) | Togo/Benin/CIV/Burkina tests | reuse unchanged; sold kg rides the builder's existing `sale_state` merge, not a new `columns=` (an ehcvm edit would move every EHCVM-2 country's import closure) |
| `stamp_harvest_to_date` | `lsms_library/ehcvm.py:1522` | keys `finished == 'Non'` rows with a recorded `Quantity` | as above | reuse unchanged |
| Mali `derive_survey_kg_estimate` | `lsms_library/countries/Mali/_/mali.py:1223` | s16cq16c identity, a 0 beside a positive quantity NA | `tests/test_mali_crop_survey_kg.py` | reuse the RULE (own copy in Burkina mapping.py; no cross-country import) |
| Mali `ehcvm_sold_kilograms` | `mali.py:1235` | s16dq05c identity as a total, a 0 beside a positive sold quantity NA | `tests/test_mali_crop_sold_kg.py` | reuse the RULE, plus this module's own code (§5) |
| Mali/Niger `stamp_*_kg_estimate` | `mali.py:1250`, `:1274`; `niger.py:1054`, `:1084` | append `survey-kg-estimate` / `sold-kg-estimate` where the column holds a value | both test files | reuse the pattern; Burkina-named keys |
| Mali/Niger `inputs_*_kg_estimate` | `mali.py:1262`, `:1534`; `niger.py:1096`, `:1123` | registry inputs: raw answers of the keyed rows | as above | reuse pattern on Burkina's `_raw_crop_frames` (`2021-22/_/mapping.py:578`) |
| Niger `SOLD_KG_SENTINELS` / rainy 9999 | `Niger/_/CONTENTS.org` "2026-11-12 -- crop_production: the sold kilograms are served", idiosyncrasies bullet 1 | an UNLABELLED 9999 masked as the module's own code on file evidence (ruled 2026-11-12 (b)) | `tests/test_niger_crop_sold_kg.py` | reuse the judgement shape for s16dq05c 9999 (§6) |
| `harvest_kg_factors` / `harvest_kg` | `lsms_library/transformations.py:5467` / `:5948` | `survey_kg` rung: finite > 0 `Quantity_kg` wins; nonpositive counted `survey_kg_zero` | transformation tests | reuse, unchanged |
| `median_price_valuation(kg_qty=)` | `transformations.py:9162` | explicit kg denominator only | yes | unchanged; no default consumer |
| Site Q `_SCREENED_COLUMNS` | `lsms_library/quantity_audit.py:527` | already screens `Quantity_kg`, `Quantity_sold_kg` for every country's crop_production | yes | reuse, unchanged |

## §3 Definitions & conventions in force
- `Quantity_kg`, `Quantity_sold_kg`: canonical notes, `lsms_library/data_info.yml:1252`
  and `:1312` (totals; a "don't know" code and a 0 beside a positive quantity are NA;
  never converted into a factor; count both in the country's CONTENTS.org).
- Derived values and the `Derivation` column / sorted `+` union: `CLAUDE.md` "Derived
  Values"; `lsms_library/derivations.py:188` (`union_keys`).
- #1711 rulings (issue 1560, 2026-11-12): totals; carrier
  `crop_production.Quantity_sold_kg`; each module's own codes; a 0 beside a positive sold
  quantity is NA; estimate key on the sold kilograms ("Sold-kg details" (c)).  Summarised
  in the GH #1571 body and `Niger/_/CONTENTS.org` / `Mali/_/CONTENTS.org`.
- Burkina 2021-22 idiosyncrasies (`Burkina_Faso/_/CONTENTS.org` "2026-11-13 -- 2021-22
  crop_production"): s16c/s16d split; harvest block blank on every finished line (GH #1437);
  two label sets, joined by crop CODE; constructed `production_obs`; 2018-19 `s16cq16c` is
  the sold state (`Burkina_Faso/_/CONTENTS.org`, "2026-11-07 -- own sold condition, 2018-19
  (GH1528)").

## §4 Invariants & assumptions
- STANDING.md §4 (sanctioned IO, pandas 3.0, no `v` in the parquet).
- The script's conservation asserts (every sale on exactly one row; recorded harvest
  unmoved; `Value_sold` = raw s16dq06 sum) stay, and gain the kilogram twins.
- The plot-crop guard: a repeated plot-crop group carries no quantity and no key
  (`crop_production.py`, "THE GUARD"); `Quantity_kg` / `Quantity_sold_kg` join it.
- A derived (`harvest-from-dispositions`) row carries no `Quantity_kg` (Mali's assert).
- Cache: `2021-22/_/crop_production.py` moves the 2021-22 crop wave hash; `2021-22/_/mapping.py`
  moves every Burkina 2021-22 wave hash; `Burkina_Faso/_/data_scheme.yml` moves every Burkina
  country hash; `derivations.yml` and `CONTENTS.org` move none (`country.py:1539`, `:4864`).
  Nothing in `ehcvm.py`, `transformations.py` or another country is edited.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| `Quantity_kg` = s16cq16c, 0 beside positive s16cq16a -> NA | reuse Mali's rule (own copy in Burkina `mapping.py`) | same instrument variable, same ruling shape; a cross-country import would couple fingerprints |
| `Quantity_sold_kg` = s16dq05c, 0 on a sale -> NA, module code masked | reuse Mali's rule (worded for a sale, since 2 zeros sit beside a coded quantity) + Niger's ruled code | #1711 eligibility; ruling 2026-12-01 "Mask 9999 throughout s16d" |
| every s16d quantity (`S16D_QUANTITIES`) NA on 9999 | reuse Niger's ruled-code treatment, one mask `_s16d_quantity` in Burkina `mapping.py` | ruling 2026-12-01; Niger's `_na_exact` shape, own copy |
| harvest-from-dispositions with a coded disposition | extend Burkina's application of `ehcvm.harvest_totals` by leaving coded records out of `_dispositions` (no `ehcvm.py` edit) | a sum missing a part is not a harvest; masking alone would derive 14 partial totals |
| attachment of sold kg | reuse the builder's `sale_state` merge on (i, crop), masked to `carries` | the exact path `Condition_sold` already takes; no ehcvm edit |
| harvest-to-date label | reuse `stamp_harvest_to_date`; registry entry lists `Quantity_kg` (Mali precedent) | every positive kg is on a keyed row (measured) |
| estimate keys | reuse: `Burkina_Faso::crop_production::survey-kg-estimate`, `::sold-kg-estimate` | Mali/Niger precedent; canonical note says an estimate is named in `Derivation` |
| consumers | reuse unchanged | ruling: no automatic consumer of sold kg |

## §6 Open questions for the human
- RULED @ligon 2026-12-01: "Mask 9999 throughout s16d".  The code is on s16dq02a (17),
  s16dq03a (2), s16dq05a (3), s16dq05c (4) and s16dq18 (16; an expected unit price, read by
  no builder); s16dq13a, s16dq17a, s16dq06 and s16dq10 hold none.  Implemented for every s16d
  quantity; a coded disposition removes its crop's derived total.
- Open: none from this task.  (Whether a coded expected price s16dq18 matters waits for a
  builder that reads it.)

---
### Phase 3 -- verification (fill at task end)
Anchored on commit `26f987d15` against base `44a92158d`, cold and warm in private roots; the
s16d-code items on `ee83d15b0`.

- `mapping.derive_survey_kg_estimate` -- OK (anchored on §5, §3 data_info.yml:1252): Mali's
  rule by formula (identity, 0 beside a positive quantity NA); own copy, no cross-country
  import.  Served 108 = the oracle's s16c rows line by line (production_obs row index).
- `mapping.derive_sold_kg_estimate` -- OK (§5, §3 data_info.yml:1312): Mali's zero rule,
  worded for a sale (a positive sold quantity or value), plus the ruled code.  Served 1,533,
  one to one with the oracle's s16d sales by (grappe, menage, crop code).
- `mapping._s16d_quantity` / `S16D_CODES` / `_dispositions` exclusion -- OK (§5, ruling
  2026-12-01): Quantity_sold NA on 3 sales; 3 of 3,958 dispositions totals removed (rows kept,
  u -> Unknown); no other 2021-22 value moves; kilograms, harvest_kg, yield_kg unchanged
  against `26f987d15`.
- sold kg attachment -- OK (§2, §4): the builder's existing `sale_state` merge masked to
  `carries`; `ehcvm.py` untouched; every served sold kg is on its sale's row (asserted).
- harvest-to-date labelling -- OK (§2 `stamp_harvest_to_date`, §4): unchanged stamp; all 108
  kg rows carry it; the builder refuses unfinished kilograms without it.
- estimate keys / registry -- OK (§5): Mali/Niger key shape; `test_derivations.py` passes.
- consumers -- OK (§2): `harvest_kg` / `median_price_valuation` / Site Q untouched; 2021-22
  harvest_kg 586 -> 694 rows, yield_kg 506 -> 610, 2018-19 unchanged.
- cache scope -- OK (§4): 25 Burkina country hashes + 25 Burkina 2021-22 wave hashes move;
  no other country's, no 2018-19 / 2014 wave hash.
