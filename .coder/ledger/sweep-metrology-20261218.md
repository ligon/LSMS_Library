# Prior-Art Ledger — Metrology lane, ISA backlog sweep 2026-12-18 (issues 2035, 2136)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md` and the Metrology
> ledger `metrology-iu.md` (cited, not copied). Base: GitHub development
> `5f4dfd09b`. Branch `sweep/metrology-20261218`. Owner: Sue (Metrology lane).

**Search tier used:** ripgrep + git floor. The GitNexus MCP server did not
connect this session (CONNECTION_CLOSED); substitutes per CLAUDE.md
"Code intelligence": `rg` call-site sweeps, reported below.

## §1 Task, restated

Two framework fixes to the read-time Metrology layer; no country config,
build input or served default-mode table may move.

1. **Issue 2035.** `lsms_library/_food_iu.py::_read_size` (and its public face
   `explicit_unit`) does not recognise four whole-label metric fractions that
   Burkina Faso's EMC 2014 `u` codebook serves (`Demi-Kg`, `Quart-Kg`,
   `Demi-Litre`, `Quart-Litre`; raw `demi kg`, `quart de kg`, `demi litre`,
   `quart de litre`, `Burkina_Faso/_/categorical_mapping.org:411-420`), nor
   Malawi's bare English other-specify spellings (`Half Kg`, `Quarter Kg`,
   `Half Liter`). Teach them locally, by exact whole-label lookup. Do not touch
   `transformations.KNOWN_METRIC` (that would move served `units='kgs'`
   kilograms; `transformations.py` belongs to in-flight PR 2155's area).
2. **Issue 2136.** `metrology/_capeau_dercon.py` reports immediate support
   (`price_n`, `factor_n`, `native_n`) but not how many metric-unit reports
   connect a connected component to the standard unit. Expose that count.

## §2 Existing machinery

| symbol | path:line (base) | what it does | tested? | decision |
|---|---|---|---|---|
| `_read_size`, `explicit_unit` | `lsms_library/_food_iu.py:43,89` | Dimension and scale of one stated size; ambiguity flag for ranges, partial containers, multipacks | `tests/test_food_iu_ladder.py:17-65`, `tests/test_food_iu_api.py:401` | **extend** (exact-label table before the pattern logic) |
| `_SIZE_QUALIFIER`, `_UNCERTAIN_SIZE` | `lsms_library/_food_iu.py:18,23` | The partial-container / multipack / bound guards (`half`, `quarter`, `demi`, `quarts?`, ...) | same | **keep unchanged** |
| `_unit_info`, `_Reports` | `lsms_library/_food_iu.py:99,127` | Per-label seeds, `ambiguous` -> `blocked`; donors for the ladder | same | reuse; behaviour moves for the new labels (§4) |
| `KNOWN_METRIC`, `_EXPLICIT_METRIC_PATTERNS`, `_parse_explicit_metric` | `lsms_library/transformations.py:1621,1704,1781` | The shared metric vocabulary of the kg ladder | `test_volume_as_mass_kwarg.py`, `test_metric_decimal_comma.py` | **do not touch** |
| callers of `explicit_unit` | `metrology/_capeau_dercon.py:39,160,206,281`; `metrology/_contract.py:89,110,197,315`; `metrology/_fit_food.py:91` | anchor edges, definitions, acquisition-mapping check, native unit normalisation | `test_capeau_dercon.py`, `test_metrology_reader.py` | reuse |
| `annotate_food` (served `units='iu'`) | `lsms_library/country.py:11399` (`food_quantities`), `:11733` (`food_acquired`) | The only served modes that read `_food_iu` | `test_food_iu_api.py` | not edited (country.py is in PR 2155) |
| `_solve`, `_Solution`, `_components`, `_conversion`, `_estimate_block` | `metrology/_capeau_dercon.py:58-260` | Grouped OLS per connected component; `anchored = any(k is None)` | `test_capeau_dercon.py` | **extend** (count anchor reports per component) |
| `PRICE`, `UNIT`, `OUTPUT`, `MEASURES`, `reference`, `_scope` | `metrology/_contract.py:15-30,138-190` | The v1 catalogue contract: `fields()` demands the EXACT value set | `test_metrology_reader.py` | **extend with optional columns** (§6 decision) |
| `_catalogues`, `_lookup`, `measurements` | `metrology/__init__.py:62-90,355-420` | Read path; `_lookup` zero-fills unmatched `*_n` | same | extend |

Call-site sweep (substitute for `gitnexus_impact`): `rg -n 'explicit_unit|_read_size'`
-> 1 definition-site module plus 3 Metrology modules (12 call sites above); no
country `_/*.py` or wave script imports `_food_iu` or `metrology`
(`rg -ln '_food_iu|metrology' lsms_library/countries/*/_/*.py lsms_library/countries/*/*/_/*.py` -> empty).

## §3 Definitions & conventions in force

- IU sources and rungs: `docs/guide/metrology.md` "Where the numbers come from".
  `exact` = conversion as coded from an explicit size.
- Partial containers are not sizes: ledger `metrology-iu.md` §6 "Review
  corrections" (a range endpoint or partial container must not be served as one
  explicit size).
- Capéau-Dercon support fields: `*_n` counts immediate support, `*_places` /
  `*_periods` its reach (`docs/guide/metrology.md`, "Fit prices and unit
  equivalents"); supplier contract `docs/api/metrology.md` "Catalogue columns".
- Burkina Faso EMC 2014 (the idiosyncrasy that bears on 2035):
  `Burkina_Faso/_/CONTENTS.org:498-523` — a pre-EHCVM survey with **four
  quarterly passages** to the same households; **only passage 1 fields the
  quantity grid** (`qachat/uachat` C04, `qautocons/uautocons` C05,
  `qcadeau/ucadeau` C06; `CONTENTS.org:1518-1562`, served block by block since
  2026-11-03, GH 864). Passages 2-4 carry `u='Unknown'` and no quantity. So
  every row the new spellings can move is 2014, `visit` 1, in one of the three
  `s` blocks.

## §4 Invariants & assumptions

- A half bottle, quarter bag, `Demi-Yorouba`, `Quart-Yorouba`, `demi baguette`
  must NOT acquire a metric factor by this route (issue 2035 body; guard list in
  `test_food_iu_ladder.py:46-65`).
- `units='kgs'` and every default-mode table must be frame-equal (nothing outside
  `_food_iu` / `metrology` changes).
- The new labels are not merely unrecognised at base: `_read_size` returns
  `ambiguous=True` for them (`kg`/`litre` lands in `extra`), so they are
  `blocked` from inference and from donor evidence, and `fit_food` masks their
  `u`. After 2035 they become seeds and donors in `annotate_food`, anchors in
  `capeau_dercon`, and inputs to `_fit_food._dimensions`. Measured below.
- Metrology v1 snapshots are content-pinned (`fit_id` = SHA-256 of the canonical
  body). A required new catalogue field would make every base-saved snapshot
  fail `fields()` on `Metrology.open`.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| whole-label metric fractions | extend `_read_size` with an exact-match table | dict lookup on the normalised label, never a search: a partial container that merely contains the word keeps its guard |
| anchor support | extend `_solve` (one count per component) and the catalogue with optional nullable counts | an exact-set required field would break every saved snapshot and every supplier |

## §6 Open questions for the human

1. **Column names (issue 2136).** The brief asked for one `anchor_n`. Shipped
   instead: `price_anchor_n` (prices) and `factor_anchor_n` (conversions), for
   three reasons. (a) The issue asks to "distinguish the price and package
   components when they differ", and they do differ under a shared package
   scope (`test_anchor_counts_follow_the_price_and_package_components_separately`:
   B's price rests on its own n kg bills, its tin equivalent on A's two). (b)
   A bare `anchor_n` would sit beside `anchor_price`, which is the price
   component's one-unit price, while the equivalent's count belongs to the
   package component. (c) The `_support(prefix, ...)` convention
   (`price_n`, `factor_n`, `native_n`). A rename is a one-line change in
   `_contract.OPTIONAL` if the maintainer prefers `anchor_n`.
2. **Optional, not required, catalogue fields (issue 2136).** `reference()`
   demands the exact v1 field set, so a required field would make every
   base-saved snapshot fail `Metrology.open` and would force every
   `from_tables` supplier (quotes, weighings) to invent a count that means
   nothing for them. The counts are therefore optional: validated when
   supplied, stored only when supplied, served missing (`Int64` NA) when
   absent. Consequence: a snapshot saved at base keeps its `fit_id` and opens
   unchanged; a new Capéau-Dercon fit on the same data gets a new `fit_id`
   (its content has two more columns and a longer `options.support` text).
   The schema label stays `lsms-metrology/1`.
3. **What the count counts.** Reports, not grouped design rows: twelve kg
   purchases in one market are one row of the grouped design (`_solve` groups
   identical regressors), so a count of rows could not separate the issue's
   fits 1 and 2. Counted after holdouts and every other exclusion (edges are
   built from admitted reports only), within the fit block, which is already
   one standard unit (kg or L), so mass and volume are never pooled.
   `exact` rows: missing (a definition has no anchor), `unanchored` and
   `unsupported`: 0.
4. **A Burkina Faso fit saved at base no longer opens (issue 2035, measured).**
   `Metrology.open` re-checks every acquisition mapping against today's
   `explicit_unit` (`_contract._check_acquisition`). A Capéau-Dercon fit of
   Burkina Faso 2014 saved at base gave 10 rows a `kg` target on a raw
   `Demi-Litre` (8) or `Quart-Litre` (2) label (goods Sorgho 3, Tomate fraîche
   2, Cube alimentaire 2, Pomme de terre, Maïs, Riz 1 each), because at base
   those labels stated nothing and the good's unique metric dimension was kg.
   At head that label states L, so the saved fit is refused: `ValueError:
   Acquisition mapping contradicts a stated unit or package size`. This is the
   check doing its job (the stored mapping now contradicts the vocabulary),
   not a 2136 effect (a fit saved at commit 1 opens at head with its fit ID).
   No vocabulary version is recorded in a v1 snapshot, so there is no way to
   open the old fit under the old reading. Decision for the maintainer:
   accept (Metrology is new; refit) or record the vocabulary in the manifest
   in a later schema.
5. **One stray volume report now removes a good's dimension (issue 2035,
   measured).** `_fit_food._dimensions` gives a native unit the dimension of
   the good's admitted metric purchases only when they all agree. Before 2035
   the named fractions stated nothing; now they state kg or L, and in Burkina
   Faso 2014 five purchases name a litre fraction for a good otherwise bought
   by weight: Cube alimentaire (2 Demi-Litre against 3 kg reports), Riz
   (1 Demi-Litre against 5,199), Tomate fraîche (1 Demi-Litre and 1
   Quart-Litre against 176). Those three goods lose the unit target on every
   unstated-unit row: 19,328 measurement rows (Cube 9,939, Tomate 7,578,
   Riz 1,811), against 14,403 rows that gain one: 12,834 on the named labels
   themselves and 1,569 on unstated units of seven goods that had no metric
   purchase at base (Bières et vins traditionnels 681 rows, L, from 2,532
   Demi-Litre bills; Autres légumes et tubercules 152, kg, from 1,630
   Quart-Kg; ... and Oeufs 621 rows, L, from a single Demi-Litre bill). The
   unanimity rule is pre-existing and unchanged (at base one kg bill could
   already set a good's dimension, and one stray bill veto it); a user can
   pass `unit=`. Whether one report in 5,200 should veto a dimension, or one
   report set it, is a rule question, filed as a residual, not changed here.

---
### Phase 3 — verification (fill at task end)
