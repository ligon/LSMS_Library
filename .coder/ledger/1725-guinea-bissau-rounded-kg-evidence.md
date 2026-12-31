# Prior-Art Ledger — GH #1725 (`Guinea-Bissau` `2021-22` Rounded-Key Rows in `food_kg_factors` Evidence)

> Inherits the repo §0 baseline in `.coder/ledger/STANDING.md` — cited rather
> than re-copied. Keep `§N` numbers; code comments and the verification report
> cite them.

**Search tier used:** ripgrep + git floor (GitNexus not queried in this isolated
diagnostic session). Anchors verified at pinned `development` commit
`ae1792a243f603ce9269a035233b84ca93b21297`.

## §1 Task, restated

Pre-ruling counterfactual audit for GH `#1725` (*Scope Guinea-Bissau 2021-22's
rounded-key rows out of the kilogram evidence*). On `development`,
`Country('Guinea-Bissau').food_acquired()` serves two waves (`2018-19` and
`2021-22`), stamping `Derivation` key
`Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even` on all
`129,384` positive-quantity `2021-22` rows (and
`Guinea-Bissau::food_acquired::s07bq03a-rounded-to-zero-withheld` on the
`3,945` zero-rounded withheld `2021-22` rows). Because
`transformations.food_kg_factors` pools priced purchase rows across all waves
(GH `#1487`, `#1509`), `2021-22`'s even-integer rounded purchase quantities
enter the price-ratio estimator and shift **`2018-19`** `food_quantities(units='kgs')`
and `food_prices(units='kgvalue')` at read time. Because editing
`lsms_library/transformations.py` moves 75 of 555+ cached table hashes across
`GhanaLSS`, `Uganda`, and `Ethiopia` and requires a maintainer ruling on the
open `2021-22` serving question (Option A vs Option B), this task delivers an
**unimported, read-only** diagnostic module
(`lsms_library/_guinea_bissau_rounded_kg_evidence_audit.py`) plus synthetic and
held-data tests (`tests/test_gh1725_guinea_bissau_rounded_kg_evidence.py`)
moving **0** cache hashes and modifying no existing library/country files.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `transformations.food_kg_factors` | `lsms_library/transformations.py:2827` | Per-row kg-per-unit ladder (`survey_kg` > `metric` > `item_unit` > `item_unit_tight` > `item_unit_nonpurchase` > `unit` > `unit_nonpurchase` > `none`) pooling priced purchases across waves (`serve_waves=` for GH `#1487`) | yes (`tests/test_gh2033_mass_references.py`, etc.) | reuse (unchanged; wrapped in read-only audit prototype) |
| `transformations._purchase_evidence` / `_nonpurchase_evidence` | `lsms_library/transformations.py:2740` / `2777` | Blanks `Expenditure` on non-purchase (or purchase) rows before calling `_pooled_kg_rungs`, preserving row positions so every row is still served a factor | yes | reuse (pattern for evidence-blanking counterfactual) |
| `transformations._apply_kg_conversion` | `lsms_library/transformations.py:3566` | Positionally applies a per-row `kg_per_unit` Series to produce `Quantity_kg` (preserving `survey_kg` where present) | yes | reuse |
| `transformations.food_quantities_from_acquired` / `food_prices_from_acquired` | `lsms_library/transformations.py:5407` / `5560` | Canonical derived `food_quantities(units='kgs')` (carry rule for `none`) and `food_prices(units='kgvalue')` (`Expenditure / Quantity_kg`, median over non-canonical recall levels) | yes | synthetic comparison |
| `transformations.PURCHASE_GAP_DONOR_CLASSES` / `_purchase_gap_donors` | `lsms_library/transformations.py:3689` / `4857` | Classifies `food_acquired` `Derivation` keys for purchase-gap valuation and `Metrology.capeau_dercon` (`MULTI_SEP = '+'` splitting); currently classifies `s07b-quantities-rounded-to-even` as `'own-evidence'` | yes (`tests/test_purchase_gap_valuation.py`) | cite (contrasting precedent) |
| `derivations.MULTI_SEP` / `parse_key` / `union_keys` | `lsms_library/derivations.py:137` / `164` / `191` | Canonical `'+'`-separated multi-key `Derivation` column contract | yes (`tests/test_derivations.py`) | reuse (plus defensive splitting on `|`, `;`, `,` in prototype) |
| `Guinea-Bissau/2021-22/_/mapping.py:food_acquired` | `lsms_library/countries/Guinea-Bissau/2021-22/_/mapping.py:422` | Stamps `KEY_ROUNDED` (`s07b-quantities-rounded-to-even`) and `KEY_ZERO_WITHHELD` (`s07bq03a-rounded-to-zero-withheld`) on `2021-22` rows | yes (`tests/test_gnb_2021_wave.py`) | read-only reference |
| `lsms_library/_volume_unit_kg_fallback_audit.py` | `lsms_library/_volume_unit_kg_fallback_audit.py:1` | Precedent unimported read-only counterfactual audit module for `food_kg_factors` policy adjudication (`0` cache hashes moved) | yes (`tests/test_gh2090_volume_unit_kg_fallback.py`) | pattern reuse |
| `lsms_library/_guinea_bissau_rounded_kg_evidence_audit.py` | new | Read-only `exclude_derivation_keys` counterfactual simulator, `2018-19` decomposition, and `2021-22` Option A vs Option B comparator | new (`tests/test_gh1725_guinea_bissau_rounded_kg_evidence.py`) | new (unimported diagnostic) |

## §3 Definitions & conventions in force

- **Canonical food derived tables & `kgvalue` naming**: per `STANDING.md §3`
  and `lsms_library/transformations.py:5407` / `5560`.
- **Cross-wave kg pooling (`GH #1487`)**: `Country.food_quantities` /
  `Country.food_prices` read all waves of `food_acquired` and pass
  `serve_waves=waves` to `food_kg_factors` (`lsms_library/country.py:12553`), so
  a single-wave request is an exact slice of the all-waves pool.
- **Purchase-only kg evidence (`GH #1509`)**: `food_kg_factors` estimates from
  `s == 'purchased'` rows (`_purchase_evidence`, blanking `Expenditure` on
  non-purchase rows while keeping row positions so every row is served).
- **`Derivation` multi-key grammar**: keys are `country::table::name` joined by
  `MULTI_SEP = '+'` in sorted order (`lsms_library/derivations.py:137`); in
  `Guinea-Bissau` `2021-22`, purchased positive rows carry
  `Guinea-Bissau::food_acquired::7day-purchase-at-last-purchase-unit-value+Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even`.
- **Guinea-Bissau `2021-22` rounding contract**: documented in
  `lsms_library/countries/Guinea-Bissau/_/CONTENTS.org:1268-1391` and
  `lsms_library/countries/Guinea-Bissau/_/derivations.yml:162-243`. Every
  positive `s07bq03a` (`128,229` source rows -> `129,384` served rows) and
  `s07bq07a` (`96,262`) is rounded to an even integer; `3,945` consumed rows
  rounded to `0` are served with `Quantity = NA, Expenditure = NA` under
  `s07bq03a-rounded-to-zero-withheld` (`3,260` purchased, `685` `s='other'`).
- **Sized units & Portuguese labels**: `ehcvm.sized_unit` (`GH #1224`,
  `CONTENTS.org:555,1355-1368`) formats sized units as `Monte (Pequeno)` etc.;
  `Inteiro` joined `transformations._UNIT_SIZE_WORDS` on 2026-12-21 (`GH #1726`,
  28 `Carcaça (Inteiro)` rows in `2021-22`, 0 in `2018-19`). Portuguese
  `Litro` is NOT in `transformations.KNOWN_METRIC` or `Guinea-Bissau` `u_kg`
  (`{'quilograma': 1.0, 'grama': 0.001, 'quintal': 100.0}`), so all `5,397`
  `2018-19` and `6,532` `2021-22` `Litro` rows sit on inferred rungs.

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4` (sanctioned IO only, no in-tree
  parquets, pandas 3.0 hygiene, no hardcoded 64-hex hashes in tests).
- **Zero runtime/cache-hash coupling**: the new audit module MUST NOT be
  imported by any runtime module (`lsms_library/__init__.py`, `country.py`,
  `transformations.py`, `_build_registry.py`, or any country/wave script), and
  zero existing `lsms_library/` or country config files are edited -> `0` of
  `Country._table_cache_hash` / `Wave._input_hash` / `build_transforms_fingerprint`
  values move.
- **Exact single-wave parity check**: on `Guinea-Bissau`, blanking `Expenditure`
  (and any `Quantity_kg` in the evidence frame, while preserving `df`'s own
  `Quantity_kg` for `survey_kg`) on rows carrying `s07b-quantities-rounded-to-even`
  must reproduce `food_kg_factors(fa_2018_19)` on `2018-19` rows across all 13
  output columns. The attributes describe different evidence pools. If an
  excluded wave introduced a sized unit sibling (e.g. `Foo (Pequeno)`) that
  never occurred in the clean wave, simply blanking `Expenditure` would still
  trigger `_size_pooled_frame` on bare `Foo`. No general guarantee is made.
  On `Guinea-Bissau` `2018-19`, the column comparison passes at the tested tolerances (`0` diffs
  across all `126,925` rows and all 13 columns, `kg_size_pooled` identical at
  `28,892` rows on `['Pacotinho', 'Unidade']`).
- **Non-purchase evidence exclusion**: `exclude_derivation_keys` also excludes
  flagged non-purchase rows from `_nonpurchase_evidence` so rounded produced /
  in-kind rows cannot enter `item_unit_nonpurchase` / `unit_nonpurchase` on
  general multi-wave frames (on Guinea-Bissau non-purchase `Expenditure` is all
  NA anyway, so `fallback.ran == False`).
- **Privacy**: never record real household IDs (`i`) in tracked files or reports.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Per-row baseline kg factors | reuse `transformations.food_kg_factors` | Single authoritative implementation of the 8-rung ladder |
| Derived `food_quantities` / `food_prices` aggregation | reuse `transformations._apply_kg_conversion`, group quantities and prices locally | Pass the counterfactual factors positionally. Compare values and columns to canonical transforms on synthetic data. Attribute and drop-ledger parity are outside that comparison |
| Evidence-filtered `food_kg_factors` prototype (`exclude_derivation_keys`, Option A / Option B) | new (read-only wrapper in `_guinea_bissau_rounded_kg_evidence_audit.py`) | Editing `transformations.py` directly is forbidden pre-ruling (moves 75+ hashes across GhanaLSS/Uganda/Ethiopia) |
| Held-data loader | reuse `Country('Guinea-Bissau')` | Sanctioned API; reads `unit_kg` and `no_kg` directly from `Country` |

### Review correction, 2026-12-31

The diagnostic restores direct survey kilograms and optionally withholds
inferred weights after fitting. Recount final sources, item-wave spread and
size pooling whenever the selected source changes. Retain the original
estimator diagnostics under `kg_factor_before_serving_policy` in that case.
Those include fallback and refusal counters that require internal fit masks.
Reuse the ladder constants, factor validation and spread threshold. The
diagnostic and its tests are the only callers found in the repository.
The production transformation, its cache fingerprint and served data stay
unchanged. Check the parent and subprocess hashes under the #1966 fixture.

## §6 Open questions for the human

1. **GH `#1725` Option A vs Option B on `2021-22`**: Once `s07b-quantities-rounded-to-even`
   rows are scoped out of `food_kg_factors` estimation evidence (restoring exact
   single-wave `2018-19` factors: `226,906.88 kg` and `64.91M XOF`, eliminating
   `StatedVsInferredKgWarning` on `Saco (25 Kg)`), should `2021-22` rows:
   - **Option A**: still be served clean `2018-19` donor factors (`99,760` of
     `129,384` positive rows / `77.10%` converted, `169/176` items, `179,147.86 kg`,
     `62,744` price rows; `29,624` rows in `26` `2021-22`-only units drop cleanly
     to native carry `none`), or
   - **Option B**: have all inferred factors withheld on rounded-key `2021-22`
     rows, serving only direct metric (`Kg`, `Saco (25 Kg)` — `11,856` rows /
     `9.16%`, `100/176` items, `79,508.00 kg`, `7,155` price rows, a `-90.84%`
     converted-row / `-68.02%` kg / `-91.13%` price-row drop from baseline)?
2. **Bundled `transformations.py` re-warm & `PURCHASE_GAP_DONOR_CLASSES` alignment**:
   When bundling the `#1725` edit into the next `transformations.py` re-warm
   (75+ table hashes across GhanaLSS/Uganda/Ethiopia), should
   `PURCHASE_GAP_DONOR_CLASSES['Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even']`
   also be reconsidered (currently `'own-evidence'` at `transformations.py:3700`)
   and should Portuguese `Litro` be checked separately for `KNOWN_METRIC` / `u_kg`?

---
### Phase 3 — verification (filled at task end)

- `lsms_library/_guinea_bissau_rounded_kg_evidence_audit.py` — `OK (anchored on §§2, 4, 5)`:
  unimported read-only diagnostic module reusing `transformations.food_kg_factors`,
  `_apply_kg_conversion`, `food_quantities_from_acquired`, and
  `food_prices_from_acquired`; zero runtime imports or cache-hash coupling.
- `tests/test_gh1725_guinea_bissau_rounded_kg_evidence.py` — `OK (anchored on §§3, 4)`:
  offline synthetic unit tests (Option A, Option B, composite multi-separator
  `Derivation` tokens, AST / `_BUILD_TRANSFORMS` closure / 64-hex zero-hash-coupling
  checks) plus `@pytest.mark.requires_s3` held-data parity and coverage tests on
  `Country('Guinea-Bissau')` with zero hardcoded hashes and zero real HH IDs.
