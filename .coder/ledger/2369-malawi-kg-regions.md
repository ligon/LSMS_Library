# Prior-Art Ledger: GH #2369, Central and Southern exchanged in Malawi's IHS3 kilogram factors

**Search tier used:** ripgrep + git

## §1 Task, restated
`Malawi/2010-11/_/ihs3_conversions.csv` gives `food_acquired.Quantity_kg` its region-keyed factors in 2010-11,
2013-14 and 2016-17. Its Central and Southern labels were exchanged against the survey's own table. Put them right,
and check that the two later waves rebuild when a file in another wave's folder changes.

## §2 Existing machinery
| symbol | what it does | tested? | reuse / extend / new |
|---|---|---|---|
| `local_tools.scan_script_data_refs` + `source_fingerprint`, called by `Wave._input_hash` | fold every literal `.csv` path of a wave script into its key, `../../2010-11/_/...` included | now, `tests/test_gh2369_malawi_kg_regions.py` | reuse, unchanged |
| `malawi.food_acquired_to_canonical` | `Quantity_kg` = quantity x `cfactor_{source}` | yes | reuse, unchanged |
| `transformations.food_kg_factors` | survey kilograms first, then the inferred ladder, pooled over waves | yes | unchanged; it moves other waves' inferred kilograms |

## §3 Definitions in force
- The factors are Appendix D of `Malawi_IHS3_Food_Item_Conversion_Factors.pdf`, pp. 17-21: `CONTENTS.org`, entry of 2026-12-23.

## §4 Invariants
- The CSV's region names are those the wave scripts produce: `North`, `Central`, `Southern`.
- 2013-14 uses the region a household lives in now, not that of its baseline EA.

## §5 Reuse decision
| quantity | decision | reason |
|---|---|---|
| region labels | exchange in the CSV | the wave scripts' regions are right; a second exchange in code would hide the defect |
| cross-wave rebuild | nothing new | the wave key already moves (measured) |

## §6 Open questions
None. `Malawi/_/Makefile` now lists the CSV for the three waves that read it (ledger 1237 §6). It adds one prerequisite
line for `food_acquired` and changes no recipe, so the four recorded checksums of that Makefile (three in
`data_scheme.yml`, one in `country.py`) were renewed after rechecking the targets they vouch for.

---
### Phase 3 (verification)
- Makefile: `make -n` on 14 tables in every wave and at country level, and on `all`, prints the same before and after.
- CSV: OK (§3). 277 item-units, 831 cells equal to the PDF (pinned by a digest); Central and Southern differ in 205.
- Rebuild: OK (§2). Only Malawi keys move. The CSV moves 27 of 579 country keys and 29 of 2,436 wave keys. The Makefile
  moves the same 27 country keys, no further wave key, and the launch key of all 56 Malawi wave scripts (the CSV: 14).
  No build or import fingerprint moves, although `country.py` holds one of the renewed checksums.
  Tables cached before the fix
  and read after it equal a cold build, for all waves, for one wave, and with `LSMS_BUILD_BACKEND=make`.
