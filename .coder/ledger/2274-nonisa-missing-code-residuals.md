# Prior-Art Ledger — GH #2274 non-ISA missing-code residuals

> Per-task ledger (from `TEMPLATE.md`). Inherits the repo §0 baseline in
> `STANDING.md` — cites it, `CLAUDE.md`, `lsms_library/data_info.yml`, and the
> three countries' `_/CONTENTS.org` rather than re-copying them.

**Search tier used:** ripgrep + git floor (no gitnexus MCP needed for read-only
diagnostic scope; verified call sites via `rg` and `git ls-files`).

## §1 Task, restated
Deliver a read-only, unimported empirical per-cell source trace across the three
non-ISA residual items raised by GH #2274 (following the GH #1983 / #2161
missing-code census and `.coder/ledger/sweep-missing-code-decisions-20261221.md`
open item L):
1. `Guyana` `1992` `assets` (`1992/Data/DRBLS.dta` `valiNN`/`itemNN`/`yriNN`
   across all 46 wide blocks vs `Country('Guyana').assets()`): count raw
   `999`/`9,999`/`99,999`/`999,999` cells pre- and post-`COVERN.NEWID` join,
   decompose native aggregated `Value == 999` and `9,999` into single cells vs
   detail-row or `31/31a/31b` sums, and describe the item's other values (which
   cannot show whether either cell was meant as a code).
2. `Panama` `2008` `food_acquired` (`2008/Data/05alimentos.dta` vs
   `Country('Panama')['2008'].grab_data('food_acquired')`): trace every served
   `Quantity == 999` row to its raw field (`s11a6a` vs `u='Value'` `s11a6c` vs
   `s11a10a` vs multi-`producto` collapse), and measure the suspected
   `s11a11c` + `s11a11d` double-`'other'` duplication defect across all 4-flag
   combinations of `s11a11a..s11a11d`.
3. `South Africa` `1993` `assets` (`1993/Data/M2_NFS4.dta` vs
   `Country('South Africa').assets()`): reconcile `"~10 rows carry dura_n<=0"`
   (`1993/_/data_info.yml:127`) against the 9 negative cells (`-4`, `-3`) and 1
   zero cell (`0`), verify duplicate `(hhid, dura_c)` and `STRATA2.dta` join
   counts, and compare `-4`/`-3`/`-1` usage across companion 1993 source files.

No country builder, `missing_codes.yml`, or `CONTENTS.org` is modified in git
(`0` cache hashes moved).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `get_dataframe`, `df_from_orgfile`, `format_id` | `lsms_library/local_tools.py` | sanctioned source reader (`missing_codes=False/True`, `convert_categoricals=False/True`), Org-table loader, canonical ID formatter | yes (`STANDING.md §2`) | reuse |
| `countries_root` | `lsms_library/paths.py` | resolves country config/data tree respecting `LSMS_COUNTRIES_ROOT` | yes (`STANDING.md §4`) | reuse |
| `Guyana/_/assets.py:ITEMS`, `main` | `lsms_library/countries/Guyana/_/assets.py:49-163` | 46 wide `DRBLS.dta` blocks (`01..44`, `31/31a/31b` -> `'OTHER AUDIO-VISUAL'`), `COVERN.NEWID` join, `groupby(['t','i','j']).sum(min_count=1)` | yes (`tests/test_guyana_index_uniqueness.py`) | reuse spec (unedited) |
| `Guyana/_/missing_codes.yml` | `lsms_library/countries/Guyana/_/missing_codes.yml:10-33` | tier-B decodes `vali12: [999]` and `vali25: [9999]` under GH #2161 | yes (`tests/test_gh2161_census_code_values.py:131-132`) | observe (unedited) |
| `Panama/2008/_/food_acquired.py` | `lsms_library/countries/Panama/2008/_/food_acquired.py:52-186` | `>= 99999` blanking, `u='Value'` fallback (`Quantity = Expenditure`), `flag_to_s` loop mapping both `s11a11c` and `s11a11d` to `s='other'`, `groupby.sum(min_count=1)` | yes (Panama builds) | replicate read-only (unedited) |
| `South Africa/1993/_/data_info.yml` | `lsms_library/countries/South Africa/1993/_/data_info.yml:45-215` | declares `assets` (`M2_NFS4.dta`, `dura_n`) and negative sentinel mappings (`-4`, `-3`, `-1` -> `~`) in `M8_HROST.dta`, `S4_HSV1.dta`, `S3_HSV2.dta` | yes | observe (unedited) |
| `South Africa/_/missing_codes.yml` | `lsms_library/countries/South Africa/_/missing_codes.yml:10-21` | tier-B decodes `M2_NFS4.dta:dura_n` `[-4, -3]` under GH #2161 | yes (`tests/test_gh2161_census_code_values.py:129`) | observe (unedited) |
| `_BUILD_TRANSFORMS`, `_closure_parts` | `lsms_library/_build_registry.py` | build-path transform closure registry backing `Wave._input_hash` and `Country._table_cache_hash` | yes (`tests/test_build_transform_hash.py`) | reuse to check that no build closure reaches the module |
| `_nonisa_missing_residuals_audit` | `lsms_library/_nonisa_missing_residuals_audit.py` | unimported read-only per-cell diagnostic trace for all three GH #2274 items | yes (`tests/test_gh2274_nonisa_missing_code_residuals.py`) | new (no existing cross-item source-cell trace exists) |

## §3 Definitions & conventions in force
- **Sanctioned IO & paths:** `STANDING.md §2, §4` (`get_dataframe`, `countries_root()`, `Country` / `Wave` API). Native reads pass `missing_codes=False`.
- **Canonical schemas:** `lsms_library/data_info.yml` (`assets` index `(t, i, j)`, `food_acquired` index `(t, i, j, u, s)`, `s` in `{purchased, produced, inkind, other}`).
- **Guyana household/cluster identity & `DRBLS` summing:** `lsms_library/countries/Guyana/_/CONTENTS.org:4-39, 150-179, 697-717` (`i = ED-SN-HH`, `COVERN.NEWID == ED*100000 + SN*100 + HH`, per-acquisition `groupby.sum`, `GUY01.pdf` image-only/unread, GH #2161 decodes on `vali12` / `vali25`).
- **Panama 2008 `food_acquired` conventions:** `lsms_library/countries/Panama/_/CONTENTS.org:973-1009, 1138-1156` (capital `u='Value'` library rule, `>= 99999` blanking, `s11a6a = 999` gram `Pastas De Tomate` served as recorded under #2161 item 10).
- **South Africa 1993 PSLSD negative sentinels:** `lsms_library/countries/South Africa/_/CONTENTS.org:225-244` and `1993/_/data_info.yml:45-103, 124-135, 152-215` (`-4`, `-3`, `-1` release-wide sentinels; `dura_n` `[-4, -3]` decoded tier B; `0` is not a code and stays served; `za94hh85_V2.pdf` is held as a `.dvc` sidecar and was not examined).
- **Unimported diagnostic module convention:** matches sibling read-only audit modules (`lsms_library/_erhs_1995_sugar_unit_audit.py`, `lsms_library/_tanzania_muac_audit.py`) — no imports from library build paths.

## §4 Invariants & assumptions
- `STANDING.md §4` invariants apply in full (sanctioned IO, `countries_root()`, pandas 3.0 compliance, no in-tree parquets).
- **Zero cache-hash movement:** no existing `lsms_library/` module, country script, YAML config, or `CONTENTS.org` is edited; `_nonisa_missing_residuals_audit.py` is unreachable from `_BUILD_TRANSFORMS`.
- **Wave-scoped Panama access:** `Panama/1997` and `Panama/2003` are outside this audit's scope; held-data checks read `Panama/2008/Data/05alimentos.dta` and `Country('Panama')['2008'].grab_data('food_acquired')`, never all-waves `Country('Panama').sample()` or `Country('Panama').food_acquired()`.
- **Questionnaires not examined:** `Guyana/1992/Documentation/GUY01.pdf` (image-only) and `South Africa/1993/Documentation/za94hh85_V2.pdf` both have sidecars and were not opened. All evidence here is from the data files.
- **Served tables are compared key by key** (`match_by_key`: one-to-one outer join, the library's `Unknown` standing for a missing `u`), because equal row counts and equal counts of `999` hold under both of Panama's emission rules.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Source file reads (native & decoded) | reuse `local_tools.get_dataframe` | `STANDING.md §2/§4` |
| Org table read (`harmonize_food`) | reuse `local_tools.df_from_orgfile` | `STANDING.md §2`, matches `Panama/2008/_/food_acquired.py` |
| Served tables (`Guyana`, `South Africa`, `Panama/2008`) | reuse `Country` / `Wave.grab_data` | `STANDING.md §2` |
| Build-import check | reuse `_build_registry._BUILD_TRANSFORMS` & `_closure_parts` | authoritative build-hash closure |
| Cross-item GH #2274 per-cell trace | new (`lsms_library/_nonisa_missing_residuals_audit.py`) | no existing module traces DRBLS sum-vs-cell attribution, Panama 2008 `s11a11c & s11a11d` overlap, and South Africa `dura_n <= 0` reconciliation |

## §6 Open questions for the human
1. **Guyana `vali12 = 999` and `vali25 = 9,999`.** Ruling GH #2161 (2026-12-21) decodes both, and this trace does not reopen it. Each is one raw cell, the only one of its value in all 1,818 rows and 46 blocks (rows without a household match included), with `itemNN = 1` and a year (`70`, `92`). There is no `99,999` or `999,999`. Among the other positive values of the same item, 102 of 295 sewing machines are above 999 and 141 of 610 tape players above 9,999 (36 of 104 bought in the same year). The other 11,225 served values equal the sum of their raw cells. None of this says whether the interviewer wrote a price or a code. Should `GUY01.pdf` be read (it needs OCR) to settle that?
2. **Panama 2008 `s11a11c` + `s11a11d`.** Both flags map to `s = 'other'`, and the builder writes one row per flag, so a source row with both enters twice. Compared on `(i, j, u, s)`, all 220,334 served quantities equal that loop's. Counting a source row once per `s` changes exactly 5 of them, each to half (recorded 1, 5, 10, 10 and 30, served 2, 10, 20, 20 and 60, each in its own unit, so they are not added up here). Another matter: 282 obtained rows enter two or more different `s`, because the form records one quantity and several flags; how to split those is not addressed. Should `Panama/2008/_/food_acquired.py` count such a row once (coordinated with PR `#2731`)?
3. **South Africa 1993 `dura_n`.** `10 = 8 (-4) + 1 (-3) + 1 (0)`. The decoded read blanks exactly the nine negative cells and changes no other. `assets()` serves the other 35,178 of 35,187 rows with the recorded quantity, the zero included. `1993/_/data_info.yml` still says of them "left as-is"; `CONTENTS.org` records that the ruling overrides it. What -4 and -3 mean (refused, not known) needs `za94hh85_V2.pdf`.

---
### Phase 3 — verification
- `lsms_library/_nonisa_missing_residuals_audit.py` — `OK (anchored on §1, §2, §3, §4, §5)`: unimported, read-only, sanctioned IO only, in no `_BUILD_TRANSFORMS` closure.
- `tests/test_gh2274_nonisa_missing_code_residuals.py` — `OK (anchored on §2, §4)`: offline tests on invented frames for all 3 items, including cases with equal counts and different quantities; import and `_BUILD_TRANSFORMS` closure checks; `@pytest.mark.requires_s3` pins on the held files.
