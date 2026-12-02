# Prior-Art Ledger -- GH #824 (a): Burkina Faso 2014 (EMC) crop_production

> Per-task ledger.  Inherits `STANDING.md` (§0 baseline), `CLAUDE.md` and
> `lsms_library/data_info.yml`.  Edit in place; git is the journal.

**Search tier used:** ripgrep + git floor (gitnexus not used).  Anchors as of
development `4412dbc44`.

## §1 Task, restated
Ruling @ligon 2026-12-01 on GH #824, item (a): "Approve the proposed source-only crop
table for Burkina Faso 2014 (EMC), as measured on 2026-11-26".  The proposal is the
"Burkina Faso 2014 EMC source-backed preview -- November 26, 2026" section of the issue
body.  The 2014 wave gets its first `crop_production` (script path, `materialize: make`,
like 2018-19 and 2021-22) from the one held EMC crop file
`emc2014_agri_caracteristiques_cultures.dta`: one served row per recorded crop line (Y01
present, 31,875 lines, 7,410 households), every value as recorded.  Cover-only rows (one
per household with no crop line, 3,389, no positive harvest or sale) are not served and
are not zero producers.  Visible distinctions the proposal names: the line
(`production_obs`), the parcel (the crop file's own ordinal Y02, source-qualified, no
bridge to the parcel file), the missing crop (26 blank codes, 4 unlabelled code 50) and
coverage (69 lines of 20 households with no `sample()` cluster stay).  Harvest
Y09A/Y09B/Y09C and sale Y22A/Y22B/Y22C/Y23 keep their own units and their own kg factors.
Held: the plot-area join, any completeness or denominator inference.  The 24,705
2018-19/2021-22 lines must not move.  Item (b) (Nigeria other buyers) is docs-only and
untouched.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| 2018-19 builder | `countries/Burkina_Faso/2018-19/_/crop_production.py` | s16c line -> row; `_crop_labels` (harmonize_food), `Unit_sold` beside `u`, `str` plot_id | `tests/test_gh824_burkina_unit_sold.py` | reuse its column contract and crop-label rule |
| 2021-22 builder | `countries/Burkina_Faso/2021-22/_/crop_production.py` | constructed `production_obs`, `served_unit_labels`, `harvest-to-date` key, dtypes chosen not to retype 2018-19 | `tests/test_burkina_faso_2021_crop_production.py`, `test_burkina_faso_2021_crop_kg.py` | reuse its line token, unit vocabulary, dtypes and key |
| `_crop_row_observations` | `countries/Burkina_Faso/2021-22/_/mapping.py:490` | `row:<source_fingerprint>:<n>`, n the zero-based row before any filter | as above | reuse the rule (own copy in 2014 mapping; a cross-wave import would couple fingerprints) |
| `_qualified` | `countries/Burkina_Faso/2021-22/_/mapping.py:527` | `Unknown [Burkina_Faso <wave> <field>=<code>]` for a code the file leaves bare | as above | reuse the spelling for Y04B=50 and Y09B=0 |
| `emc_i` | `countries/Burkina_Faso/_/burkina_faso.py:79` | `'EMC_' + zd + menage.zfill(3)`, the 2014 `i` of every table (GH #1244) | `tests/test_burkina_sample_namespaces.py` | reuse unchanged |
| `ehcvm.served_unit_labels` | `lsms_library/ehcvm.py:464` | the `u` the API serves for a raw label (country `u` over global `u.org`): `Kilogramme` -> `Kg`, `Plat Yoruba` -> `Plat yorouba` | 2021-22 tests | reuse for `u` and `Unit_sold` (one vocabulary) |
| `ehcvm.derive_harvest_to_date` / `stamp_harvest_to_date` | `ehcvm.py:1512` / `:1522` | identity; key rows `finished == 'Non'` with a recorded Quantity | 2021-22 tests | reuse unchanged |
| registry key `Burkina_Faso::crop_production::harvest-to-date` | `countries/Burkina_Faso/_/derivations.yml:553` | 2021-22 only | `tests/test_derivations.py` | extend to 2014 (Mali's one key over three waves, incl. EAC-I 2017-18, is the precedent: `Mali/_/derivations.yml:300`) |
| `get_dataframe` / `to_parquet` / `source_fingerprint` | `local_tools.py` (STANDING §2), `local_tools.py:3627` | sanctioned IO; sidecar fingerprint | yes | reuse |
| `transformations.harvest_kg` / `harvest_kg_factors` | `transformations.py:5948` / `:5467` | reported `KgFactor` rung first (canonical KgFactor note) | yes | reuse unchanged |
| `transformations._sold_kg_factors` / `median_price_valuation` | `transformations.py:9249` / `:9344` | `KgFactor_sold` screened against `Unit_sold`, harvest fallback only on NA sold label (PR #1355) | yes | reuse unchanged; the 2,229 usable price rows are its count |
| `Country._join_v_from_sample` | `country.py:3469` | `v` at API time | yes | reuse; a line whose household is not in `sample()` keeps its row |
| Mali EAC-I 2014-15 / 2017-18 | `countries/Mali/2014-15/_/crop_production.py`, `Mali/_/derivations.yml:300` | a non-EHCVM instrument: `KgFactor_sold` per sold unit, `KgFactor` per unit, harvest-to-date on unfinished lines | Mali tests | precedent for the column roles |
| s16b 2021 adapter | `countries/Burkina_Faso/_/s16b_2021.py` | "source-only adapter": pure frame function, no IO, thin driver | `tests/test_burkina_faso_1483_header_adapter_20261110.py` | reuse the shape (pure adapter in the wave mapping, thin script) |

## §3 Definitions & conventions in force
- Canonical crop grain `(t, v, i, plot_id, j, u, condition, season, production_obs)`,
  `lsms_library/data_info.yml:156`; sentinels `unknown_crop` (`:296`), `unknown_condition`,
  `Unknown` on `u` (`:64`), `production_obs` vocabulary (`:41-52`).
- `KgFactor` (kg per ONE harvest unit, reported, never constructed) and `KgFactor_sold`
  (kg per ONE sold unit), `data_info.yml` Columns > crop_production.  `Quantity_kg` is a
  total and is NOT this instrument's Y09C.
- `Unit_sold`: the sale's own unit, a column, NA never sentinel-filled (data_info.yml
  Unit_sold note; Burkina CONTENTS "2026-10-23 -- crop_production carries the SOLD unit").
- Derivation / registry: `CLAUDE.md` "Derived Values"; `derivations.py:147` required fields.
- Burkina 2014 idiosyncrasies: EMC is a continuous survey of four passages; the passage is
  a cover field `A6` here (4 on every line but three, 0 on those); `EMC_` namespace
  (`burkina_faso.py:44-76`); sample = welfare + p1 food households (GH #1464, 10,800).

## §4 Invariants & assumptions
- STANDING §4: sanctioned IO, no `v` in the parquet, pandas 3.0 (`pd.NA`).
- 2018-19 and 2021-22 rows must be frame-equal to base (they are other scripts; only the
  concatenation and the new optional columns touch them).  dtypes of shared index levels
  must match theirs (`plot_id` `str`, the others `string`: 2021-22 builder comment), or the
  concatenation retypes the old rows.
- No row of a line is dropped, folded or re-keyed: the index is unique by
  `production_obs`; (household, Y02, crop) repeats on 366 lines (176 groups, mostly the
  same crop in two units) and the six Y01/Y02 repeats of one household are all kept.
- Nothing constructed: no harvest total, no sale fill (Y21 'Non' leaves the sale NA as
  recorded), no mask of 99, no parcel/area bridge, no condition.
- Cache: `2014/_/crop_production.py` and `2014/_/mapping.py` move the 2014 wave hashes
  (every `.py` in the wave `_/` is a build input, `country.py:1652`); `_/data_scheme.yml`
  moves every Burkina country hash (`country.py:4854`); `derivations.yml`, `CONTENTS.org`
  and tests move nothing.  No edit to `burkina_faso.py`, `categorical_mapping.org`,
  `ehcvm.py`, `transformations.py`, 2018-19 or 2021-22 files.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| row = Y01-present line; cover-only rows not served | new (wave adapter), reusing the 2018-19 "one row per line" contract | proposal grain |
| `i` | reuse `emc_i` | the 2014 namespace every 2014 table uses |
| `plot_id` = `Y02=<n>` | new spelling, source-qualified | ruling: keep the ordinal source-qualified, no bridge; cannot collide with `{field}_{parcel}` or `Farm-level` |
| `crop` | reuse 2018-19 harmonize_food rule; `unknown_crop` for blank; `_qualified` for code 50 | canonical sentinels and Burkina's bare-code spelling |
| `u`, `Unit_sold` | reuse `served_unit_labels`; `Unknown` for a blank harvest unit, NA for a blank sold unit; `_qualified` for Y09B=0 | 2021-22 vocabulary rule; Unit_sold contract |
| `condition` | `unknown_condition` on every row | neither block asks a state (Mali EAC-I 2014-15 precedent) |
| `production_obs` | reuse the 2021-22 constructed `row:` token | the line, kept distinct for the six Y01/Y02 repeats |
| Quantity / KgFactor / Quantity_sold / KgFactor_sold / Value_sold | Y09A / Y09C / Y22A / Y22C / Y23 as recorded | "split raw harvest and sale factors"; canonical column roles |
| completion (Y07) | extend the `harvest-to-date` key to 2014 (Y07 = Non with a recorded Y09A) | the country's and Mali's convention for "Y07 marks completion"; nothing computed |
| `intercropped` | Y03 1/2 -> False/True, other codes NA | the 2018-19 flag |
| native `Y01`, `Y07` (Int64) | extend the s16b_2021 "retains its own codes" precedent | `Y07` is the status the proposal "kept"; `Y01` is on every line, and without a non-null column three lines whose other answers are all blank are deleted by `_finalize_result`'s `dropna(how='all')` (`country.py:4579`), so the API served 31,872, not the ruled 31,875 (measured on the first candidate build) |
| state / kg-total columns | write NA in the EHCVM builders' dtypes, columns in base order | 2014 concatenates first; pandas orders the union by the first frame, so any other order reorders the served columns of every wave |

## §6 Open questions for the human
- The proposal does not spell column names or the plot_id / production_obs format, and
  its adapter code was never published.  The choices above follow the in-force
  conventions; reported as ambiguities, not decisions the ruling made.
- The proposal's "kept the status" is served twice: the native completion code `Y07`
  (Int64, as recorded, on every line that answers it) and the harvest-to-date key on the
  661 explicitly unfinished lines with a recorded Y09A.  Kept on review (2026-12-02): the
  reviewer recommended keeping `Y01`/`Y07` (declared, Int64, no widening).
- RULED 2026-12-02 (@ligon, on the review's medium finding): "Serve, disclose the counts".
  Y09C / Y22C are mostly kg per one unit but sometimes the line's total (399 harvest, 38
  sale answers equal quantity x the unit's stated mass); served as recorded, counts in
  CONTENTS.org and the data_scheme notes.  Precedent: the Mali EAC-I tree "Equivalent en
  Kg" (ruling 2026-11-03), there left unwired.
- Disclosed, not decided: `Y02=99` (48 lines, 13 households) is a pseudo-parcel served as
  a parcel; 2018-19 still loses its six wholly blank lines to the finaliser where 2014's
  `Y01` keeps its three (a within-country asymmetry).

---
### Phase 3 -- verification (2026-12-02)
Base `4412dbc44` against the branch, cold and warm in private roots (Burkina data only).

- `adapt_emc_crops` / `crop_production.py` -- OK (§5): reuses `_crop_row_observations`'s
  rule, `served_unit_labels`, `stamp_harvest_to_date`, `emc_i`; no reducer, no join, no
  construction.  2014: 31,875 lines, 7,410 households, 31,498 positive harvests, 2,378
  sales, 2,229 usable prices through `_sold_kg_factors`, 661 harvest-to-date (485 positive
  converted), 69 lines / 20 households with `v` NA, all as the ruling's numbers.
- 2018-19 / 2021-22 -- OK (§4): `assert_frame_equal` to base (values, dtypes, column
  order) once the four new all-NA columns are dropped; Feature rows likewise.
- registry `harvest-to-date` extended to 2014 -- OK (§2, Mali precedent); `inputs` for
  2021-22 delegates to that wave's unchanged callable.
- Cache -- OK (§4): 25 Burkina country + 25 Burkina 2014 wave hashes move; nothing else
  (census over every country), no build-transform fingerprint.

### Review follow-up (2026-12-02)
- `inputs_harvest_to_date('2014')` is indexed `(t, i, plot_id, crop)`, the served line's
  grain as in 2021-22: unique on all 661 keyed lines, where `(t, i, plot_id)` repeats on 52.
  The crop label comes from `emc_crop_labels`, the adapter's own rule.
- Counts re-measured on the served 2014 frame (31,875 lines): 1,130 positive Y09C rejected
  by the reported-factor screen = 1,122 beside a positive Y09A + 8 on lines with no Y09A
  (all Kg); 204 of 274 Sac gros rejections are exactly Y09A x 100; 122 total-like answers
  pass (Sac moyen 63, Sac gros 59, quantities 2-5), overstating harvest_kg by 31,500 kg
  (0.16%); 16 of the 38 total-like sold factors pass the sold screen.
- Cache scope unchanged: the edits are in `2014/_/mapping.py`, `2014/_/crop_production.py`
  (2014 wave hashes) and `_/data_scheme.yml` (country hashes), already moving.
