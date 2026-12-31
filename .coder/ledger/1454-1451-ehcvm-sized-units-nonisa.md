# Prior-Art Ledger — GH #1454 & GH #1451 (Non-ISA EHCVM Sized-Unit & Metric-Size Pre-Ruling Audit)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`
> and complementing `.coder/ledger/1454-served-unit-fingerprint.md`.

**Search tier used:** ripgrep + git + AST floor (local read-only inspection of `lsms_library/`, `tests/`, and `Senegal`/`Togo`/`Benin`/`Burkina_Faso` `_/CONTENTS.org`).

## §1 Task, restated
Deliver a zero-hash-movement, pre-ruling empirical audit and test suite for the remaining non-ISA EHCVM slices of GH `#1451` and GH `#1454` (without mutating `ehcvm.py`, `transformations.py`, or any country config/`CONTENTS.org`):

1. **GH `#1451` — Metric units carrying a recorded non-size-free size** across `Benin` (`2018-19`, `2021-22`), `Senegal` (`2018-19`, `2021-22`), and `Togo` (`2018`, `2021-22`):
   - Adjudicate `Benin` `2018-19`'s `8` rows of `Litre / Quart` (all `s07bq01 == 133`, `Jus de fruits`) against same-wave bare `Litre` household purchases, `ehcvm_nsu_nat_ben2021.dta`, `ehcvm_conso_ben2018.dta`, and in-memory `food_kg_factors` counterfactuals (`0.25 L` vs `1.0 L` vs unseeded).
   - Adjudicate `Senegal` `2018-19`'s `1` row of `Kg / Moyen` (`s07bq01 == 36`, `Poisson frais thiof/seudd`) against same-wave bare `Kg`, `Morceau (Moyen)`, and `ehcvm_nsu_sen2021_nat.dta`.
2. **GH `#1454` — Four post-`#1224` sized-unit residuals**:
   - **(a) `Senegal` size synonym**: code `7` served as `Très petit` (`2018-19`, `4,145` served rows across `5` bases) vs `Très petite` (`2021-22`, `149` served rows on `Sachet`), NSU join impact (`0` misses because NSU joins by numeric `tailleID`), and cross-wave pooling simulation (`144 -> 143` distinct `u`, `2` non-NSU rows change factor).
   - **(b) `Togo` code `98`**: `2018` `s07bq03c == 98` (`208` source rows / `210` served rows across `8` units and `26` items; `0` in `2021-22`), held questionnaires (no size list in `2018` `.xls` or `2021-22` `.pdf`), and the new finding that `Togo/2021-22/Data/ehcvm_nsu_tgo2021.dta` explicitly defines `tailleID` `98: 'Autre taille 1'` (`99: 'Autre taille 2'`), plus relabel vs fold-to-bare counterfactuals.
   - **(c) Bare-to-sized `u_kg` lookup**: merged `Country(c)._unit_kg_factors()` across all `5` non-ISA EHCVM countries (`Benin`, `CotedIvoire`, `Guinea-Bissau`, `Senegal`, `Togo`) audited against served `food_acquired` `u` labels (`0` bare hits, `0` sized misses in `Benin`, `Senegal`, `Togo`).
   - **(d) Code-prefixed metric labels** (`_parse_explicit_metric('100. Kg') -> 100.0`): corpus-wide scan of all `40` countries' `u` tables (`4` raw keys in `Niger` & `Senegal`, all mapped away), raw Stata Section 7B labels, L2 `var/food_acquired.parquet` direct-read exposure (`Senegal`: `44,338` `'100. kg'` + `6,813` `'101. litre'` = `51,151` rows), served `food_acquired` (`0` hits), and zero-false-positive prefix disambiguation rule.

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
- **Zero cache-hash movement**: `lsms_library/_ehcvm_sized_units_nonisa_audit.py` MUST NOT be imported by any framework, country, or wave module and registers zero `@build_transform` hooks; no `ehcvm.py`, `transformations.py`, or `countries/*` file is touched.
- **Positional counterfactual alignment**: any in-memory simulation that relabels index level `u` must align `Quantity` and `kg_per_unit` positionally (`.to_numpy()`) so pandas index alignment never drops relabelled rows.
- **Privacy**: aggregate counts, medians, and ratios only; zero real household identifiers (`grappe`, `menage`, `i`, `hhid`) in tracked files.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Served bare unit resolution & size normalization | reuse `ehcvm.served_unit_labels`, `ehcvm.size_label`, `ehcvm._unit_key`, `ehcvm._EXACT_METRIC_LABELS` | Single authoritative build-path vocabulary definitions |
| Food kg factor ladder & explicit-metric regex | reuse `transformations.food_kg_factors`, `transformations._parse_explicit_metric`, `transformations.KNOWN_METRIC` | Canonical read-path ladder; counterfactuals call it directly in memory |
| Declared `u_kg` resolution & key-column selection | reuse `Country._unit_kg_factors`, `country._categorical_key_column` | Avoids duplicating org-table merge or positional column guessing |
| Pre-ruling diagnostic & counterfactual suite (`#1451` & `#1454(a)-(d)`) | new in `lsms_library/_ehcvm_sized_units_nonisa_audit.py` | Unimported read-only audit keeps `0` cache hashes moved while staging exact evidence for maintainer rulings |

## §6 Open questions for the human
1. **`#1451` `Benin` `2018-19` `8` rows of `Litre / Quart` (`Jus de fruits`)**: empirical evidence is split — Benin's own `ehcvm_nsu_nat_ben2021.dta` (`0.234 kg` median across 6 cooking oils) and `s05_co_ben2018.dta` (`0.20x` of `Litre`) establish that `(101, 4)` semantically means `0.25 L`, whereas the `8` household `Jus de fruits` rows price at median `200 XOF` vs `200 XOF` for `186` bare `Litre` rows (`1.00x`, because local street-sold juice dominates bare `Litre` at `200 XOF` while commercial cartons sit at `1,500 XOF`). Decide between: (A) keep bare `1.0 L` (`12.0 kg`); (B) serve `Litre (Quart)` at `0.25 L` (`3.0 kg`, `-9.0 kg`, matching NSU/`s05_co`/`_food_iu` semantics).
2. **`#1451` `Senegal` `2018-19` `1` row of `Kg / Moyen` (`Poisson frais thiof`)**: unit value is `1,500 XOF` (`0.60x` of bare `Kg` median `2,500 XOF`; `1.00x` of `Morceau (Moyen)` median `1,500 XOF`; `0` NSU rows for `(100, !=0)`). Recommend keeping bare `Kg = 1.0 kg` (no universal metric multiplier exists for qualitative size `Moyen`).
3. **`#1454(a)` `Senegal` code `7` (`Très petit` vs `Très petite`)**: `0` within-wave `unit_match` disagreements and `0` NSU misses; normalizing `Très petite -> Très petit` merges `Sachet` across waves (`144 -> 143` labels) and moves `2` non-NSU `unit`-rung rows (`0.0381 -> 0.0342 kg/unit`). Bundle into the next scheduled Senegal/EHCVM re-warm?
4. **`#1454(b)` `Togo` `2018` size code `98` (`208` source / `210` served rows)**: Togo's own `2021-22/Data/ehcvm_nsu_tgo2021.dta` explicitly defines `tailleID = 98: 'Autre taille 1'` (`99: 'Autre taille 2'`). Relabelling `(98) -> (Autre taille 1)` is an exact 1-to-1 bijection (`0` kg change), analogous to GH `#1557` (`659/660/662`); folding to bare is harmful (`-85.569 kg`, crushing `Unité (98)` into Maggi-cube bare `Unité`). Approve relabelling at the next Togo re-warm? (Bonus: `ehcvm_nsu_tgo2021.dta` also labels `uniteID = 114: 'Caisse'`, covering Togo 2018's lone remaining numeric-base row `'114 (Petit)'`.)
5. **`#1454(c)` & `#1454(d)` framework edits**: `#1454(c)` has `0` live bare-to-sized `u_kg` misses across non-ISA EHCVM countries today (`Guinea-Bissau`'s `Quilograma`/`Grama` are `plot_inputs`-only). `#1454(d)` (`strip_code_prefix` before `_parse_explicit_metric`) fixes all `4` raw org-table hazards (`Niger`/`Senegal`) and `Senegal`'s `51,151`-row L2 direct-parquet hazard with `0` false positives across all `40` countries, but editing `transformations.py` re-warms `GhanaLSS`, `Uganda`, and `Ethiopia`. Hold both for the next scheduled framework re-warm.

---
### Phase 3 — verification
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::parse_explicit_metric_disambiguated` — `OK (anchored on §2, §3, §5)`: delegates to `transformations._parse_explicit_metric` after stripping `CODE_PREFIX_RE`; `0` false positives across all `40` countries' `u` tables while neutralizing `'100. Kg'` / `'101. Litre'`.
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::resolve_sized_metric_factor` — `OK (anchored on §2, §3)`: reuses `transformations.KNOWN_METRIC` and `_FLUID_UNITS` without duplicating metric tables; discriminates fractional vs qualitative sizes and `volume_as_mass`.
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::normalize_senegal_size_synonym` — `OK (anchored on §3)`: normalizes Senegal's code-7 feminine `Très petite` to `Très petit` without touching other sizes.
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::audit_bare_to_sized_ukg` — `OK (anchored on §2, §4)`: compares served `u` against `Country._unit_kg_factors()` with exact vs bare-to-sized classification.
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::simulate_food_kg_counterfactual` — `OK (anchored on §2, §4, §5)`: reuses `transformations.food_kg_factors` with positional `.to_numpy()` alignment and zero input mutation.
- `lsms_library/_ehcvm_sized_units_nonisa_audit.py::audit_nonisa_metric_with_size`, `audit_senegal_size_synonyms`, `audit_togo_code_98`, `audit_nonisa_bare_to_sized_ukg`, `audit_code_prefixed_metric_labels` — `OK (anchored on §2, §4)`: sanctioned IO only, reuse pre-loaded `food_acquired` frames, zero household IDs exposed, zero build-closure coupling.
- `tests/test_gh1454_1451_ehcvm_sized_units_nonisa.py` — `OK (anchored on §4)`: offline synthetic controls + AST/`_BUILD_TRANSFORMS` closure/deterministic 64-hex hash proof + module-scoped `@pytest.mark.requires_s3` held-data verification on `Benin`, `Senegal`, and `Togo`.
