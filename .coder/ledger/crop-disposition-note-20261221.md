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
- **Reuse, unedited:** `ehcvm.DISPOSITIONS` and `hh_crop_records` (the EHCVM-2 use list and the
  s16d de-dup), Burkina's 9999 mask (`S16D_CODES`, `2021-22/_/mapping.py:625`), Uganda's
  `_production_observations` (the per-record join key), and `harvest_kg_factors` at read time with
  factors estimated on `crop_production`, not on disposition rows.
- **New:** one table, `crop_disposition`, whose builders go in a new module imported only by the
  participating countries. Editing `ehcvm.py` would move the fingerprint of every EHCVM country
  that names it (8 by grep). `crop_disposition` is the INPUT of `harvest-from-dispositions`, so
  that rule is neither replaced nor duplicated.
- **Rejected:** per-country tables (Feature cannot assemble them) and columns on `crop_production`
  (EHCVM-2 grain, and #2153's ruling against status-only rows). See note §6.
- **Measured, so a test can pin it:** at most one `harvest-from-dispositions` row and at most one
  sale row per (t, i, j). The derived total and the sale share a row on all 716 Mali and 866
  Burkina derived crops that have a sale, so "replace exactly once" means overwrite, not drop.

## §6 Open questions for the human
The note's §6 has nine. The three that block the first PR:
(1) gate-No as 0 under a key (the U17 pattern) or as NA;
(3) whether `sold` rows are included, with an identity test against `crop_production`;
(4) 3 Burkina served totals that omit a stock answered Yes with a blank amount.
Uganda-specific: (2) the use unit is inferred from Q6, so a registered key or NA;
(7) 2010-11 A Q15 = 99999 on 28 rows.

---
### Phase 3 — verification
- Note: `SkunkWorks/crop_disposition.org` (first commit 705154159, revised 0c1aa3bbd after review). Ledger: this file.
- Counts reproduce #2015 exactly:
  - Mali 4,528 / 1,168 multi-unit;
  - Burkina panel 6,209 / 2,257;
  - their one-unit remainders are 3,360, the served count, and 3,952 against 3,955 served (the
    3 extra are the stock-Yes-blank crops, open question 4).
- The served invariants come from `crop_production(waves=['2021-22'])` built in a fresh private
  data root on n0168.savio4, at commit 429911253.
- The UNPS use unit is stated once, under Q12, in the 2010-11, 2011-12 and 2019-20 interviewer
  manuals ("the same as the one in columns 6a and 7a"; 2019-20 says "6a and 7c"). The forms carry
  no unit column. The two-sided ratio band (`ug_check.py`) agrees: median 1.00, and 57-66% of
  records lie within ±10%.
- Deviations:
  - `probe_meta.py` read `.dta` headers with `pyreadstat` (`metadataonly`) after `get_data_file`,
    not through `get_dataframe`; it was used for labels only, never for counts.
  - pypdf was installed into the session scratchpad (`pip --target`) to read the UNPS forms. The
    venv is unchanged.
  - The gitnexus MCP was unavailable, so ripgrep was used instead.
- No library code was changed. Nothing was pushed to GitHub; the post-commit hook published the
  branch to the mirror only.
