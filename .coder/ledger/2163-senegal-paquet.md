# Prior-Art Ledger — issue 2163, Senegal unit code 129 is one unit, plain `paquet`

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect in this session (CONNECTION_CLOSED), so call sites were swept with `rg`.
**Base:** `256224438` (GitHub development).  Branch `fix/2163-senegal-paquet`.

## §1 Task, restated

Ruling @ligon 2026-12-18: in Senegal, `food_acquired` unit code 129 is one unit,
plain `paquet`, in both waves; the "(250 g)" in its label is a defect, not a
stated weight.  Code 129 only: `Bouteilles` / `bouteille de moins de 50 cl`
(code 113) and `paquet (1 kg)` / unlabelled (code 999) stay undecided.

- **2018-19.** The consumption unit `s07bq03b` labels code 129 `paquet` and the
  last-purchase unit `s07bq07b` labels it `paquet (250 g)`.  The labels carry no
  code prefix, so `ehcvm.unit_match` compares folded labels and the #876
  valuation serves those purchases `Expenditure` NA.  Fix: a wave
  `LastPurchaseUnitCode` formatter that reads `s07bq07b` on `s07bq03b`'s
  spelling for code 129 (the Burkina Faso issue-1965 pattern).
- **2021-22.** Both variables carry code prefixes (`129. paquet (250 g)` and
  `129. Paquet`), so `unit_match` already reads them as code 129 and the
  purchases are valued.  The served `u` comes from `s07bq03b` through Senegal's
  `u` table (`129. paquet (250 g)` -> `Paquet (250 g)`), then
  `ehcvm.carry_unit_size` appends the size.  Fix: that one table cell ->
  `Paquet`, so 2021-22 serves `Paquet (<Size>)` as 2018-19 does.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `LastPurchaseUnitCode` (Burkina 2021-22) | `countries/Burkina_Faso/2021-22/_/mapping.py:24-45` | `s07bq07b` on `s07bq03b`'s spelling for two sack codes | `tests/test_issue1965_burkina_unit_spelling.py` | **reuse the pattern** (new instance in Senegal 2018-19) |
| `LastPurchaseUnitCode` (Togo, Guinea-Bissau 2021-22) | `Togo/2021-22/_/mapping.py:158-170`, `Guinea-Bissau/2021-22/_/mapping.py:300-310` | same, other codes | `test_ehcvm_7day.py` totals | reference |
| `Wave.column_mapping` myvar formatter | `lsms_library/country.py:2433-2441` | a `mapping.py` function named like a myvar formats that column | indirectly | reuse |
| `ehcvm.unit_match`, `_unit_key` | `lsms_library/ehcvm.py:338-373, 579-595` | unit identity: code prefix if present, else folded label | `tests/test_ehcvm_7day.py` | reuse unchanged (out of scope: EHCVM-wide) |
| `ehcvm.carry_unit_size`, `served_unit_labels` | `lsms_library/ehcvm.py:478-576` | sized `u` = served base (country `u` table) + ` (<Size>)`; base baked into the parquet (GH #1224/#1454) | `tests/test_ehcvm_unit_size.py` | reuse unchanged |
| Senegal `u` table | `countries/Senegal/_/categorical_mapping.org:326-470` (row 352) | read-time and build-time map of raw unit labels; keyed on mojibake | `tests/test_ehcvm_unit_size.py`, served data | **extend: one cell** |
| `ehcvm._nsu_factor` / `derive_nsu_kg_factor` | `lsms_library/ehcvm.py:1092-1116, 1310-1333` | NSU `survey_kg` keyed on product/unit/size CODES read from the source; served label only for the exact-metric veto | `tests/test_ehcvm_unit_weights.py` | reuse; a label change cannot move it |
| `ehcvm._report_overruled_labels` | `lsms_library/ehcvm.py:1031-1051` | `StatedLabelOverruledWarning` where the table disagrees with a stated mass; fired only for Senegal's `Paquet (250 g)` | same | stops firing for Senegal (no stated mass left) |
| `food_audit.section_7b_unit_labels` / `last_purchase_screen` | `lsms_library/food_audit.py:759-818` | applies the wave's myvar formatters, so `valued_876` follows the build | `tests/test_food_audit_last_purchase.py` | reuse; pins move |
| `_food_iu._read_size` | `lsms_library/_food_iu.py:43-86` | `units='iu'` reads a stated size as exact (`metric`) | `tests/test_food_iu_*.py` | reuse; code-129 rows leave `metric` |
| `_s05_u_by_code` (community prices) | `countries/Senegal/2018-19/_/mapping.py` | 2018-19 community `u` through the same `u` table, by code, from 2018-19 household labels (`paquet`) | `tests/test_gh1226_senegal_community_prices.py` | unaffected (never sees `129. paquet (250 g)`) |

## §3 Definitions & conventions in force

- Categorical mappings resolve wave -> country -> global; a level's `.org` is a
  build input of every table of that level (CLAUDE.md "Categorical mappings ...",
  fact 3).  The `u` table is additive-merged with the global `u.org`; Senegal's
  row wins.
- EHCVM sized `u` is baked into the parquet by `carry_unit_size` (CLAUDE.md
  "Cache vs. API", GH #1224 / #1454), so the table edit must rebuild; it does,
  through the content hash.
- #876 valuation: NA where the last purchase used another unit or size
  (`Senegal/_/derivations.yml`, `Senegal::food_acquired::7day-purchase-at-last-purchase-unit-value`).
- #1452 NSU weight: unit and size read as codes (`Senegal/_/CONTENTS.org`, "EHCVM
  unit-weight table wired").
- A derived value is first-class (CLAUDE.md "Derived Values"); the formatter
  changes which rows the registered #876 function values, not the function.

## §4 Invariants & assumptions

- **The `u` crosswalk is keyed on mojibake and that is load-bearing**
  (`Senegal/_/CONTENTS.org` WARNING section).  The code-129 keys are ASCII; the
  edit must change one cell and no key.
- `paquet (250 g)` is the `s07bq07b` label of code 129 alone in 2018-19, and
  `paquet` the `s07bq03b` label of code 129 alone (measured on base: 68 / 67
  labels, no duplicate `_unit_key`).  So a label-keyed formatter is a code-129
  formatter.
- 2018-19's code-equal, label-different pairs are exactly 113, 129 and 999; the
  formatter must leave 113 and 999 mismatched (ruling).
- No two 2021-22 codes serve `Paquet` after the edit (`999. Paquet (1 Kg)` serves
  `Paquet (1 kg)`), so the relabel folds no keys.
- The registry `inputs` callables keep the file's own spelling
  (`ehcvm.inputs_last_purchase`), as in Burkina.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 2018-19 purchase-unit identity for code 129 | reuse (Burkina/Togo/GB formatter pattern) | `ehcvm.py` is EHCVM-wide; a wave formatter is the established per-country lever |
| 2021-22 served label of code 129 | extend (one cell of Senegal's `u` table) | the label originates there; a formatter on `u` would bypass the table `carry_unit_size` reads |
| kilograms | reuse unchanged | NSU reads codes; `iu` and the inferred ladder follow the label automatically |

## §6 Open questions for the human

- Codes 113 and 999 in 2018-19 stay undecided by ruling.
- `lsms_library/ehcvm.py` docstrings (lines ~160-162 and ~1003) still name
  Senegal's `Paquet (250 g)` as the one stated size the table overrules.  Not
  edited here: `ehcvm.py` is in every EHCVM build fingerprint.

## Draft PR body

(filled at task end)

---
### Phase 3 — verification (fill at task end)
