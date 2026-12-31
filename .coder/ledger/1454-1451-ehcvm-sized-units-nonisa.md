# Prior-Art Ledger — GH #1454 & GH #1451 (Non-ISA EHCVM Sized-Unit & Metric-Size Pre-Ruling Audit)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`
> and complementing `.coder/ledger/1454-served-unit-fingerprint.md`.

**Search tier used:** ripgrep + git + AST floor (local read-only inspection of `lsms_library/`, `tests/`, and `Senegal`/`Togo`/`Benin`/`Burkina_Faso` `_/CONTENTS.org`).

## §1 Task, restated
Deliver an unimported, pre-ruling empirical audit and test suite for the remaining non-ISA EHCVM slices of GH `#1451` and GH `#1454` (without mutating `ehcvm.py`, `transformations.py`, or any country config/`CONTENTS.org`):

1. **GH `#1451` — Metric units carrying a recorded non-size-free size** across `Benin` (`2018-19`, `2021-22`), `Senegal` (`2018-19`, `2021-22`), and `Togo` (`2018`, `2021-22`):
   - Describe `Benin` `2018-19`'s `8` rows of `Litre / Quart` (all `s07bq01 == 133`, `Jus de fruits`): their last-purchase unit values beside same-wave bare `Litre` purchases of the product, and what `food_kg_factors` would do under a declared `0.25 L`, a declared `1.0 L`, or no declared factor.
   - Describe `Senegal` `2018-19`'s `1` row of `Kg / Moyen` (`s07bq01 == 36`, `Poisson frais thiof/seudd`) beside same-wave bare `Kg` and `Morceau (Moyen)` purchases and `ehcvm_nsu_sen2021_nat.dta`.
   - **Removed 2026-12-31**: a comparison with the annual file `ehcvm_conso_ben2018.dta`. Product `133` is one of the 36 codes whose labels do not match across the two files, and `Benin/_/CONTENTS.org` says of the 102 that do, "Only compare those products."
2. **GH `#1454` — Four post-`#1224` sized-unit residuals**:
   - **(a) `Senegal` size synonym**: code `7` served as `Très petit` (`2018-19`, `4,145` served rows across `5` bases) vs `Très petite` (`2021-22`, `149` served rows on `Sachet`), NSU join (it is on numeric `tailleID`, so a label spelling cannot affect it; nothing to count), and cross-wave pooling simulation (`144 -> 143` distinct `u`, `2` non-NSU rows change factor).
   - **(b) `Togo` code `98`**: `2018` `s07bq03c == 98` (`208` source rows / `210` served rows across `8` units and `26` items; `0` in `2021-22`), held questionnaires (no size list in `2018` `.xls` or `2021-22` `.pdf`), and `Togo/2021-22/Data/ehcvm_nsu_tgo2021.dta`, whose value labels name `tailleID` `98: 'Autre taille 1'` (`99: 'Autre taille 2'`), as `Togo/_/CONTENTS.org` already records, plus relabel vs fold-to-bare counterfactuals.
   - **(c) Bare-to-sized `u_kg` lookup**: merged `Country(c)._unit_kg_factors()` across all `5` non-ISA EHCVM countries (`Benin`, `CotedIvoire`, `Guinea-Bissau`, `Senegal`, `Togo`) and, for `Benin`, `Senegal` and `Togo` only, served `food_acquired` `u` labels (`0` bare hits, `0` sized misses). `CotedIvoire` and `Guinea-Bissau` are reported as unchecked.
   - **(d) Code-prefixed metric labels** (`_parse_explicit_metric('100. Kg') -> 100.0`): scan of the `u` tables of the `38` configured countries (the ones without a `u` table are listed) (`4` raw keys in `Niger` & `Senegal`, all mapped away), raw Stata Section 7B labels, L2 `var/food_acquired.parquet` direct-read exposure (`Senegal`: `44,338` `'100. kg'` + `6,813` `'101. litre'` = `51,151` rows), served `food_acquired` of the same three countries (`0` hits). A hit means that stripping `<int>. ` changes the parse; it does not show that the label was misread, or that the rule is harmless on labels not scanned.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_EXACT_METRIC_LABELS`, `size_label`, `sized_unit`, `served_unit_labels`, `carry_unit_size`, `food_acquired_ehcvm`, `_unit_key` | `lsms_library/ehcvm.py:395-645` | Composes served bare `u` + ` (<Size>)`; keeps exact metric labels (`Kg`, `Litre`, ...) bare; strips code prefix & repairs mojibake on sizes | `tests/test_ehcvm_unit_size.py`, `tests/test_gh1454_served_unit_fingerprint.py` | reuse unchanged |
| `NSU_TABLES`, `nsu_unit_weights`, `derive_nsu_kg_factor` | `lsms_library/ehcvm.py:975-1200` | Joins NSU national weights by numeric `(product, unit, size)` code (`Benin` kg, `Senegal` g/1000) | `tests/test_ehcvm_unit_weights.py` | reuse unchanged |
| `KNOWN_METRIC`, `_FLUID_UNITS`, `_parse_explicit_metric`, `_seeded_kg_factors`, `food_kg_factors` | `lsms_library/transformations.py:1738-2060, 2827+` | Exact metric dict, regex metric parser, `unit_kg` seeding, and food kg factor ladder | `tests/test_gh1454_code_prefixed_units.py`, `tests/test_ehcvm_unit_size.py` | reuse unchanged |
| `explicit_unit`, `_NAMED_FRACTIONS` | `lsms_library/_food_iu.py:30-115` | Read-time IU annotation (`Quart de litre` -> `('L', 0.25)`, `Litre (Quart)` -> `None`, guards `\d+\.\s+\D+`) | `tests/test_food_iu_api.py` | reuse unchanged |
| `Country._unit_kg_factors`, `_categorical_key_column` | `lsms_library/country.py` | Composes `u` + `u_kg` into lower-cased kg overrides; identifies key column without positional guessing | `tests/test_categorical_mapping_resolution.py` | reuse unchanged |
| `get_dataframe`, `get_categorical_mapping`, `countries_root`, `data_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned DVC/local IO and path resolution | `STANDING.md §2` | reuse |
| `_ehcvm_sized_units_nonisa_audit` | `lsms_library/_ehcvm_sized_units_nonisa_audit.py` | Unimported read-only audit & counterfactual helpers for `#1451` and `#1454(a)-(d)` | `tests/test_gh1454_1451_ehcvm_sized_units_nonisa.py` | new (unimported by builders) |

## §3 Definitions & conventions in force
- **Canonical food schema & derived tables**: per `STANDING.md §3` and `lsms_library/data_info.yml`.
- **Sized `u` contract (`#1224`)**: `lsms_library/ehcvm.py:92-115`, `Senegal/_/CONTENTS.org:776`, `Togo/_/CONTENTS.org:838`, `Benin/_/CONTENTS.org:778`. Exact metric labels (`_EXACT_METRIC_LABELS`) stay bare so the kg ladder reads them; sizes use the instrument's own wording with case normalized.
- **Benin `Litre / Quart` prior notes**: `Benin/_/CONTENTS.org:778` (`8` rows kept bare `Litre`) and `Benin/_/CONTENTS.org:868-870` (`s05_co_ben2018` code `1014` `Litre (Quart)` priced at median `0.20` of `Litre` across 4 same-market pairs; household `8` rows all `Jus de fruits`).
- **Senegal `Kg / Moyen`, code `7`, and mojibake crosswalk**: `Senegal/_/CONTENTS.org:555-645` (load-bearing mojibake `u` crosswalk), `Senegal/_/CONTENTS.org:776` (code `7` `Très petit` vs `Très petite`; `1` `Kg / Moyen` row bare), `Senegal/_/CONTENTS.org:1203` (stray NSU `tailleNom` labels on `0` consumed rows), `Senegal/_/CONTENTS.org:1808-1830` (`Quart de litre` / `Demi-litre` under `units='iu'`).
- **Togo code `98` and `#1557` cross-wave decode precedent**: `Togo/_/CONTENTS.org:456-480` (2018 codes `659/660/662` decoded via 2021-22 `s07b` + `ehcvm_nsu_tgo2021`), `Togo/_/CONTENTS.org:838` (2018 size code `98` accepted residual; checked 2026-11-03 before 2021-22 was acquired on 2026-11-04).
- **Code-prefixed metric parser defect & cache cost**: `tests/test_gh1454_code_prefixed_units.py:1-22` (xfail pinning `_parse_explicit_metric('100. Kg')`; editing `transformations.py` re-warms `GhanaLSS`, `Uganda`, `Ethiopia` via `nutrition.py`, and editing `ehcvm.py` re-warms all 8 EHCVM countries).

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO only, `countries_root()`, `_categorical_key_column()`, pandas 3.0 compliance, UTF-8 text reads).
- **Cache isolation**: no build path reaches the module, so no cache hash is expected to move (tested as import isolation, not by comparing hashes at base and head). `lsms_library/_ehcvm_sized_units_nonisa_audit.py` MUST NOT be imported by any framework, country, or wave module and registers zero `@build_transform` hooks; no `ehcvm.py`, `transformations.py`, or `countries/*` file is touched.
- **Positional counterfactual alignment**: any in-memory simulation that relabels index level `u` must align `Quantity` and `kg_per_unit` positionally (`.to_numpy()`) so pandas index alignment never drops relabelled rows.
- **Privacy**: aggregate counts, medians, and ratios only; zero real household identifiers (`grappe`, `menage`, `i`, `hhid`) in tracked files.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Served bare unit resolution & size normalization | reuse `ehcvm.served_unit_labels`, `ehcvm.size_label`, `ehcvm._unit_key`, `ehcvm._EXACT_METRIC_LABELS` | Single authoritative build-path vocabulary definitions |
| Food kg factor ladder & explicit-metric regex | reuse `transformations.food_kg_factors`, `transformations._parse_explicit_metric`, `transformations.KNOWN_METRIC` | Canonical read-path ladder; counterfactuals call it directly in memory |
| Declared `u_kg` resolution & key-column selection | reuse `Country._unit_kg_factors`, `country._categorical_key_column` | Avoids duplicating org-table merge or positional column guessing |
| Pre-ruling diagnostic & counterfactual suite (`#1451` & `#1454(a)-(d)`) | new in `lsms_library/_ehcvm_sized_units_nonisa_audit.py` | Unimported read-only audit that stages evidence for maintainer rulings |

## §6 Open questions for the human
1. **`#1451` `Benin` `2018-19` `8` rows of `Litre / Quart` (`Jus de fruits`)**: the evidence does not settle it. The rows price at a median `200 XOF` against `200 XOF` for `186` bare `Litre` rows (`1.00x`). Against that, `Benin/_/CONTENTS.org` keeps the community file's `Litre (Quart)` ("a quarter litre is not a litre", 4 same-market pairs at a median `0.20` of `Litre`), and `ehcvm_nsu_nat_ben2021.dta` weighs a `Litre / Quart` of six cooking oils at a median `0.234 kg`. Neither file covers juice, and equal unit values of different purchases do not measure a quantity. Options: (A) keep bare `1.0 L` (`12.0 kg`); (B) serve `Litre (Quart)` at `0.25 L` (`3.0 kg`, `-9.0 kg`). A sized label with no declared factor is not a refusal: the ladder infers one from prices (`10.56 kg`).
2. **`#1451` `Senegal` `2018-19` `1` row of `Kg / Moyen` (`Poisson frais thiof`)**: unit value `1,500 XOF` (`0.60x` of bare `Kg` median `2,500 XOF`; `1.00x` of `Morceau (Moyen)`); no NSU row weighs a sized `Kg`. One purchase does not say whether the unit or the size was mis-entered. Keep bare `Kg`, or leave it uncounted?
3. **`#1454(a)` `Senegal` code `7` (`Très petit` vs `Très petite`)**: normalizing `Très petite -> Très petit` merges `Sachet` across waves (`144 -> 143` labels) and moves `2` rows' inferred factor (`0.0381 -> 0.0342 kg/unit`). Bundle into the next scheduled Senegal/EHCVM re-warm?
4. **`#1454(b)` `Togo` `2018` size code `98` (`208` source / `210` served rows)**: the 2021-22 NSU table labels `98` as `Autre taille 1`, on `0` weighed rows. That is a later instrument's label; no held 2018 document prints one, so it does not establish what the 2018 enumerators meant. Simulated: relabelling to `(Autre taille 1)` moves `0` factors and collides with no existing label; folding to bare changes the inferred total by `-85.569 kg`, which measures the price ladder and not the food. Relabel, or keep the code?
5. **`#1454(c)` & `#1454(d)` framework edits**: `#1454(c)` has no bare-to-sized `u_kg` miss in the three countries whose served labels were checked. `#1454(d)`: stripping the prefix changes the parse of `4` raw org-table keys (`Niger`, `Senegal`; all relabelled before serving) and of Senegal's two raw labels (`51,151` rows) for a reader who opens `var/food_acquired.parquet` directly. Editing `transformations.py` re-warms `GhanaLSS`, `Uganda`, and `Ethiopia`. Hold both for the next scheduled framework re-warm?

---
### Phase 3 — verification
- The module reuses `transformations._parse_explicit_metric`, `KNOWN_METRIC`, `food_kg_factors` and `Country._unit_kg_factors`; it holds no metric table of its own.
- `prefix_stripping_changes_parse` reports a difference between two parses, no more.
- `audit_bare_to_sized_ukg` separates a sized label that has its own factor from one that would need its base's; an unchecked country is `NA`, not `0`.
- `simulate_food_kg_counterfactual` raises if a factor frame is not aligned with its input, and gives `NaN` where no row has a factor.
- `tests/test_gh1454_1451_ehcvm_sized_units_nonisa.py`: offline synthetic tests, import isolation, and `@pytest.mark.requires_s3` tests on `Benin`, `Senegal` and `Togo`.
