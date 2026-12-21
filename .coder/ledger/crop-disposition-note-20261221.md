# Prior-Art Ledger — crop-disposition-note-20261221 (GH #2108 + #2015, ruling U16)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than re-copying them. Edit in place;
> git history is the journal.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server failed to
connect this session (CONNECTION_CLOSED); no index was consulted.

## §1 Task, restated
Ruling U16 (@ligon 2026-12-19, packet `DECISIONS.org` A6 / G5): write a design
note, before any code, for ONE cross-country table `crop_disposition` that
serves what a household did with a harvested crop -- consumed, given, sold,
stored, seed kept, lost, fed, processed -- each use with its own quantity,
unit and crop state, for Uganda UNPS (#2108) and EHCVM (Mali and Burkina Faso
2021-22 s16d, #2015). The note settles grain/index, units and state, gates and
missingness, the relation to `crop_production` (whose `harvest-from-dispositions`
totals already consume the same s16d answers), coverage (cold counts), and
options with a recommendation. No library code.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `ehcvm.DISPOSITIONS` | `lsms_library/ehcvm.py:1556` | the four s16d uses (consumed q02, given q03, sold q05, stock q13), `<var>a` qty / `<var>b` unit | via Benin/CotedIvoire/Burkina builds | reuse (the EHCVM-2 use list) |
| `ehcvm.hh_crop_records` | `ehcvm.py:1477` | s16d de-dup of byte-identical repeats; raises on two different records per (hh, crop) | yes (Niger/Togo builds) | reuse |
| `ehcvm.harvest_totals` / `derive_hh_crop_harvest_total` | `ehcvm.py:1559` / `1600` | the ONE-UNIT rule: a finished crop's harvest = sum of positive uses when all state one unit; placed on the single line or one Farm-level row | `tests/test_gh1437_mali_harvest_total.py` (Mali copy) | reuse; the new table is its input, not a replacement |
| `ehcvm.derive_hh_crop_sale_attachment` | `ehcvm.py:1498` | option (d): s16d sale on the single s16c line, else one Farm-level row | Mali/Burkina tests | reuse; defines where the sale already lives |
| `mali.derive_hh_crop_harvest_total` / `_DISPOSITIONS` | `countries/Mali/_/mali.py:1424` / `978` | Mali's own copy of the rule | `tests/test_gh1437_mali_harvest_total.py` | reuse |
| Burkina 2021-22 builder | `countries/Burkina_Faso/2021-22/_/mapping.py:601` (`KEY_HARVEST_DISPOSITIONS`) | s16c + s16d, harvest-from-dispositions, 9999 mask | Burkina tests | reuse |
| `uganda.crop_production_for_wave` / `CROP_COLMAPS` / `_production_observations` | `countries/Uganda/_/uganda.py:2119` / `2705` / `2089` | AGSEC5A/5B per-record harvest + sale, `production_obs` tokens | Uganda crop tests | extend (same record coordinates) |
| `transformations.harvest_kg_factors` / `harvest_kg` | `lsms_library/transformations.py:6148` / `6631` | crop kg ladder (survey_kg, reported KgFactor, shipped, median, inferred) on `(u, condition)` | yes | reuse at read time, per use |
| `transformations.median_price_valuation` | `transformations.py:10089` | values quantities at median sale prices; `kg_qty=` explicit | yes | reuse |
| `quantity_audit._SCREENED_COLUMNS` | `lsms_library/quantity_audit.py` | Site Q upper/lower screens, extension point | yes | extend (new table's Quantity) |
| `feature._ATTRS_CARRIERS`, `level_aliases`, `missing_level_sentinels` | `lsms_library/feature.py`, `data_info.yml` Index Info | cross-country assembly | yes | reuse |

## §3 Definitions & conventions in force
- `plot_id` sentinels `Farm-level` (structural) / `unknown_plot` (epistemic): `data_info.yml` Single Index, top.
- `u` sentinel `Unknown`; `condition` sentinel `unknown_condition`; `season` `unknown_season`; `production_obs` `unresolved_observation`: `data_info.yml` Index Info `missing_level_sentinels`.
- `condition` vocabulary and "never sum across `condition`": `data_info.yml` Columns crop_production `condition`.
- `Unit_sold` / `Condition_sold` / `Quantity_sold_kg` contracts: `data_info.yml` Columns crop_production.
- A derived value is first-class; fabricated vs derived; registry keys `country::table::name`: `CLAUDE.md` "Derived Values".
- Site Q never clips: `CLAUDE.md` "Site Q".

## §4 Invariants & assumptions
- EHCVM-2 s16d is (household, crop), no plot; EHCVM-1 2018-19 carries the uses on the s16c plot-crop line (Mali CONTENTS.org 2026-11-04 "How good is the sum?"; Burkina CONTENTS.org 2026-11-13).
- s16d variable numbers differ from s16c's and flip between EHCVM waves (Mali CONTENTS.org "The s16c variable numbers flip").
- Burkina 2021-22: 9999 is NA in every s16d quantity (ruling 2026-12-01, GH #1722); bare UML codes decoded `Unknown [...]`.
- Uganda: per-record coordinates `production_obs`; condition slots in 2018-19 B / 2019-20 (GH #848).
- A NaN on a declared index level is a deferred deletion (`data_info.yml` `u:` note).

## §5 Reuse decision
(filled after measurement)

## §6 Open questions for the human
(filled after measurement)

---
### Phase 3 — verification
(filled at task end)
