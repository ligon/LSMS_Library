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
  `capeau_dercon`, and inputs to `_fit_food._dimensions`. Measured: in the
  served IU modes the unblocking moved nothing outside the named rows (0 other
  reports in Burkina Faso or Malawi, `price_equivalent` counts unchanged); in a
  Capéau-Dercon fit it moved a great deal (§6 items 4-5).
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
   absent. Consequence: a snapshot saved without the counts keeps its `fit_id`
   and opens unchanged (measured: the Burkina Faso fit saved at commit 1 reopens
   at head with its fit ID; one saved at base is refused, but for the 2035
   reason in item 4); a new Capéau-Dercon fit on the same data gets a new `fit_id`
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
   Faso 2014 five admitted purchases (positive quantity and value,
   `s='purchased'`, passage 1) name a litre fraction for a good otherwise
   bought by weight: Cube alimentaire (2 in L against 3 in kg), Riz (1 in L
   against 4,635 in kg), Tomate fraîche (1 Demi-Litre and 1 Quart-Litre
   against 157 in kg). [Review of PR 2171: the first draft said 5,199 and
   176, which count every source, not the admitted purchases.] Those three
   goods lose the unit target on every unstated-unit row: 19,328 measurement
   rows (Cube 9,939, Tomate 7,578, Riz 1,811), against 14,403 rows that
   gain one: 12,834 on the named labels
   themselves and 1,569 on unstated units of seven goods that had no metric
   purchase at base (Bières et vins traditionnels 681 rows, L, from 2,532
   Demi-Litre bills; Autres légumes et tubercules 152, kg, from 1,630
   Quart-Kg; ... and Oeufs 621 rows, L, from a single Demi-Litre bill).
   In-fit reports go 67,510 -> 67,734 (+224): +17,039 on the named labels,
   -17,286 on the three goods' other labels (21,573 -> 4,287; 4,800 with
   their 513 named-label rows), and +471 on other goods' rows that gained a
   target (Oeufs 470, Autres stupéfiants 1). The
   unanimity rule is pre-existing and unchanged (at base one kg bill could
   already set a good's dimension, and one stray bill veto it). **A constant
   `unit=` does not override it** (the first draft said it did; review of
   PR 2171): `unit='kg'` now raises `Incompatible dimensions` for Riz and
   Cube alimentaire, as it already did for Tomate fraîche at base, because
   a kilogram target on a stated litre is an error. The check reads every
   report, not only purchases, so Pomme de terre, Oeufs, Bières et vins
   traditionnels and Autres stupéfiants newly raise too (round-2 review;
   see "Side effects"). A per-report Series that
   gives each stated label its own dimension and kg to the rest fits them:
   Riz 5,730, Cube 9,604 and Tomate 6,752 reports in fit (against 5,255 and
   9,601 under `unit='kg'` at base; measured locally on the base frame and
   by the reviewer). `docs/guide/metrology.md` now says so. Whether one
   report in 4,600 should veto a dimension, or one report set it, is a rule
   question, filed as a residual, not changed here.

---
### Phase 3 — verification (fill at task end)

Compute: node job 43407955 (`n0041.savio4`), one private `LSMS_DATA_DIR` per
step under `/local/job43407955/data/<step>`, `DVC_SITE_CACHE_DIR` under the
job's `/local`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, import identity asserted
by `step.sh`. Durable outputs: `/global/scratch/users/ligon/tmp/sue-compute/out/met-*`;
scripts: `.../sue-compute/scripts-metrology/`.

| check | steps / files | result |
|---|---|---|
| `explicit_unit` over every served `u` (table as shipped vs emptied) | local, `out/met-base-{bf,mw}/*/labels.csv` | BF 114 labels: exactly the 4 named change, 17,333 positive reports; MW 1,279 labels: exactly the 3 named, 6 reports |
| served IU modes, base vs commit 1, cold | `met-base-{bf,mw}`, `met-c1-{bf,mw}`, `out/met-compare-{bf,mw}.txt` | BF +17,333 resolved, all named, 0 spill-over; MW +6; native columns and index identical |
| default-mode tables, base vs commit 1, cold | same | BF 27/27 and MW 28/28 frame-equal with `attrs` |
| served IU modes at head | `met-c2-bf` (copy of the commit-1 root; 0 build hashes differ) | `met-compare-bf-c1c2.txt`: all five IU calls identical to commit 1; 26 default tables equal, `interview_date` only `visit` `int64` (warm) vs `Int64` (cold), the recorded cold/warm difference (CLAUDE.md id_walk limit 3), equal after the cast |
| Capéau-Dercon fit, BF 2014 | `met-cd-{base,c1,c2}` | §6 items 4-5; head vs commit 1: every existing column equal, `fit_id` differs; c1 snapshot reopens at head |
| `units='kgs'` factors for the named labels | `met-kgs-c2` | PR body residual 1 |
| hash probe | `met-hp-{base,c2,ctl}` | head 0/547, 0/2,280, 0/44, 0/38; control 72, 483, 0, 3 |
| tests at head, `-n 2 --dist=loadfile` | `met-tests-c2` | 527 passed; api audit, example, diff-check exit 0 |
| mutants | `met-tests-c2/mutant-*.log` | 6/6 killed (+1 local) |
| PR 2155 file intersection | `gh pr view 2155 --json files` at `53cb61d90` | empty |
| `mkdocs build --strict` | — | not run (mkdocs not installed) |

### Review round (PR 2171: REQUEST_CHANGES on `fa0906968`, 2026-12-18)

Review: `~/.sucoder/dispatch/c9c059db0f6543a68e366b68649506b4/evidence/review.md`. Development `c0eaf47da` (PR #2169) merged first (`fcdb19bf0`, no conflict). Steps on the same node, private roots as above.

| finding | commit | verification |
|---|---|---|
| 1 Senegal reads `Quart de litre` / `Demi-litre` | `85f9a31a0` | `met-base-sn` vs `met-c2-sn` cold, `out/met-compare-sn.txt`: +4,650 resolved, all on the two labels, 0 spill-over, L +7,405.391 = Σ Q × size, 25/25 default tables equal. Vocabulary diff on Senegal's 144 served labels (with `Unknown`; corrected 2026-12-19 from 143, round-2 review): exactly the two change. Oil medians and table weights from the served `food_acquired` (local). Fits: `met-snfit-base`, `met-snfit-head2`, `met-sncmp` |
| 2 `unit=` does not override | `8e551c1a9` | local, base frame, this branch's code: constant `kg` raises for Riz, Cube, Tomate; per-report Series 5,730 / 9,604 / 6,752 in fit (reviewer: same) |
| 3 partial holdout | `aa6151ea0` | new test passes; the reviewer's survivor mutant fails exactly it (local, and in `met-tests-85f9a`) |
| 4 saved fits | ledger only | `met-snfit-head2` (base Senegal fit opens, same ID, 214,716 IU-resolved; base BF fit refused; `catalog` raises), `met-snopen-base` at `c0eaf47da` (head Senegal fit: "Supply exactly one of each field"; `5fb736505` BF fit: "Wrong conversion for a defined unit") |
| 5 numbers, `_anchors`, guide | `6c846a6cc` + ledger | re-derived from `met-cd-{base,c1}` measurements: +17,039 / −17,286 / +471 (Oeufs 470, Autres stupéfiants 1); admitted purchases Riz 4,635 kg / 1 L, Tomate 157 / 2, Cube 3 / 2; re-solved table at 1e-9 relative. Refusal chosen over a doc change: the `5fb736505` BF fit (no counts) and the head Senegal fits open at `6c846a6cc`, and the `c2d00eac1` BF fit (counts, saved before the refusal) opens at `85f9a31a0` with its fit ID |
| hash probe | — | `met-hp-c0eaf` vs `met-hp-85f9a`: 0 of 547 `tch`, 0 of 2,280 `wih`, 0 of 44 `btf`, 0 of 38 `fwimp`; control (`met-hp-85f9a-ctl`, no-op in `food_kg_factors`) 72, 483, 0, 3 |
| tests and mutants | — | `met-tests-85f9a`: 529 passed (`-n 4 --dist=loadfile`, 7m51s); api audit, `examples/metrology.py`, `git diff --check c0eaf47da...HEAD` exit 0; 9 of 9 mutants killed, the review's survivor among them; the clone ends clean |

## Draft PR body

**Title:** Metrology: read EMC 2014 half and quarter kg/litre as stated sizes; count metric anchors per component

Two framework fixes to the read-time Metrology layer, plus the lane ledger and one review round.
No country config, build input or default-mode table moves (hash probe and frame comparisons below). The one country file touched is `Senegal/_/CONTENTS.org`, which is documentation.

- `5fb736505` Resolves #2035.
- `c2d00eac1` Addresses #2136. The count is delivered; the anchors' geographic reach is a residual.
- `969a60d89`, `8e7a48764`, `fa0906968`: the ledger `.coder/ledger/sweep-metrology-20261218.md`.
- `fcdb19bf0`: merge of development `c0eaf47da` (PR #2169), no conflict; it touches no file of this PR.
- Review round (REQUEST_CHANGES on `fa0906968`), one commit per finding group:
  - `85f9a31a0` (finding 1): Senegal named in the `_NAMED_FRACTIONS` comment, a data-free test, a dated `Senegal/_/CONTENTS.org` entry. This is the code head.
  - `8e551c1a9` (finding 2): `docs/guide/metrology.md`, a constant `unit='kg'` raises for a good bought in stated litres; the remedy is a per-report Series.
  - `aa6151ea0` (finding 3): the partial-holdout test (5 of 12 kg households held out gives 7).
  - `6c846a6cc` (finding 5): a supplied anchor count may not be missing on an estimate (code, test, `docs/api`); guide wording on `_n` fields and on unmatched requests.
  - Finding 4 (disclosures) and the corrected numbers of finding 5: this body and the ledger.

No file intersects open PR #2155 (checked again against its file list at `c217d35b2`: Senegal's `CONTENTS.org` is not in it; Burkina Faso's is, and this PR does not touch it).

## #2035: half and quarter kg/litre labels in Burkina Faso, Malawi and Senegal

`_food_iu._read_size` looks a whole label up, after normalising case and spacing, in `_NAMED_FRACTIONS`. The table has no country scope, and three countries serve its spellings: Burkina Faso (four EMC 2014 labels, the issue), Malawi (three other-specify answers) and **Senegal (`Quart de litre`, `Demi-litre`; found in review, see "Senegal" below)**.

| labels | size |
|---|---|
| `demi kg`, `Demi-Kg` | (kg, 0.5) |
| `quart de kg`, `Quart-Kg` | (kg, 0.25) |
| `demi litre`, `Demi-Litre`; Senegal's `Demi-litre` | (L, 0.5) |
| `quart de litre`, `Quart-Litre`; Senegal's `Quart de litre` | (L, 0.25) |
| `Half Kg`, `Quarter Kg`, `Half Liter` (Malawi other-specify) | (kg, .5), (kg, .25), (L, .5) |

The raw spellings are the `u` codebook at `Burkina_Faso/_/categorical_mapping.org:411-420`; the served ones are what `Country('Burkina_Faso').food_acquired()` serves. It is a lookup, never a search, so the qualifier and multipack guards are untouched.

At base these labels were not merely unknown. `kg` or `litre` landed in the parser's second-unit set, so each was flagged **ambiguous**. That blocked it as ladder evidence and masked its `u` in a Capéau-Dercon fit. `KNOWN_METRIC` and its parser are untouched, so `units='kgs'` is unchanged (residual below).

Malawi idiosyncrasy: these labels are other-specify free text tidied by `malawi._clean_freetext_unit` (title-cased, a leading count of one dropped), which is why the served spelling is `Half Kg`.

Burkina Faso idiosyncrasy (`Burkina_Faso/_/CONTENTS.org:498-523, 1518-1562`): EMC 2014 visits households in four quarterly passages, and only passage 1 fields the quantity grid. C04 `qachat/uachat` maps to `purchased`, C05 `qautocons/uautocons` to `produced`, and C06 `qcadeau/ucadeau` to `inkind`; passages 2-4 carry `u='Unknown'`. So every row this can move is 2014, `visit` 1.

**What `explicit_unit` changes on the real vocabularies** (every served `u`, the table as shipped against the table emptied):

| country | labels in vocabulary | labels whose reading changes | positive reports on them |
|---|---|---|---|
| Burkina Faso | 114 | `Demi-Kg`, `Quart-Kg`, `Demi-Litre`, `Quart-Litre`, from None to an exact size | 4,640 + 5,815 + 5,302 + 1,576 = **17,333** (the issue's count) |
| Malawi | 1,279 | `Half Kg`, `Quarter Kg`, `Half Liter` | 4 + 1 + 1 = **6** (the issue comment's count) |
| Senegal | 144 | `Quart de litre`, `Demi-litre` (EHCVM codes 565, 566) | 3,829 + 821 = **4,650** |

The lookup has no country scope. The first draft swept only Burkina Faso and Malawi; the review swept every served `food_acquired` label of the 20 countries that build here (Peru and Nepal do not) and found exactly these nine labels, served in these three countries.

Real strings the guards still refuse (each `None`): `Half Suck 50Kg`, `Half Chigoba 5 Liter`, `Halfof250Grams`, `Half Dozens`, `Half Litr`, `Halflitre`, `5-Litre Pail`, `Half Bottle`, `Half Cup.`, `Quarter`, `Half Loaf`, `Demi-Yorouba`, `Quart-Yorouba`.

**Served modes that read `explicit_unit`**, cold, in private roots, base `5f4dfd09b` against `5fb736505`. That is commit 1: commit 2 touches only `lsms_library/metrology/{_contract,__init__,_capeau_dercon,_fit_food}.py`, and at head `c2d00eac1` the five Burkina Faso IU calls, re-run on a copy of the commit-1 root (no build hash differs), equal commit 1 exactly (0 rows moved, same coverage). Of the default-mode tables read warm there, 26 are equal. `interview_date` differs only in its `visit` level's dtype, `int64` warm against `Int64` cold: the cold/warm difference CLAUDE.md already records for Burkina Faso and others, which disappears once the level is cast.

| | Burkina Faso | Malawi |
|---|---|---|
| `food_acquired(units='iu')`, `Metrology.ladder().feature('food_acquired')(…, units='iu')`: resolved reports | 452,451 → 469,784 (**+17,333**) | 1,299,707 → 1,299,713 (+6) |
| rows moved | 17,333, every one on a named label, `unsupported` → `exact`; 0 on any other label; the 3 NaN-quantity `Quart-Kg` rows stay | 6, all named, `unsupported` → `exact`; 0 other |
| where | 2014, visit 1 only: purchased 17,067, produced 144, inkind 122 | 2016-17 1, 2019-20 1, 2024-25 4 |
| index, `Quantity`, `Expenditure`, `Quantity_kg`, `Derivation`, `visit` | identical | identical |
| `price_equivalent` rows (no donor spill-over) | 101,589 → 101,589 | 365,538 → 365,538 |
| `food_quantities(units='iu')`, and `Feature('food_quantities')(…, units='iu')` | 452,245 → 469,558 rows (17,313 new, 17 re-summed); kg 811,922.0 → 821,487.7 (+9,565.75); L 33,789.1 → 70,604.6 (+36,815.5) | 1,299,614 → 1,299,620 rows; kg +2.06; L +0.5 |
| `food_quantities(units='iu', allow_inferred=False)` | 350,700 → 368,013 rows | 934,162 → 934,168 rows |

The added kilograms and litres are exactly Σ Quantity × stated size: Burkina Faso Demi-Kg 5,058.5 + Quart-Kg 4,507.25 kg, and Demi-Litre 35,987 + Quart-Litre 828.5 L. In these modes the labels also become seeds and donors, but that moved no other report in either country.

**Every default-mode table is frame-equal, `attrs` included**, base against commit 1. The same scripts compare them with `assert_frame_equal(check_exact=True)`; `panel_ids` is compared as JSON.
- Burkina Faso, 27 tables: `assets`, `cluster_features`, `community_prices`, `crop_production`, `food_acquired`, `food_coping`, `food_expenditures`, `food_prices`, `food_prices(units='unitvalue')`, `food_quantities`, `food_quantities(units='kgs')`, `food_security`, `household_characteristics`, `household_roster`, `housing`, `individual_education`, `interview_date`, `livestock`, `months_food_inadequate`, `panel_ids`, `people_last7days`, `plot_features`, `plot_inputs`, `plot_labor`, `sample`, `shocks`, `subjective_well_being`.
- Malawi, 28 tables: the same list plus `anthropometry`.

### Senegal (found in review; the reading is kept)

Senegal's EHCVM codes 565 and 566 serve `Quart de litre` and `Demi-litre` (`Senegal/_/categorical_mapping.org`, table `u`), and `_NAMED_FRACTIONS` reads them as (L, 0.25) and (L, 0.5). The reviewer judged the reading right, and the numbers agree:
- 2018-19 soya oil, median FCFA per purchase unit: 225 a quarter litre, 450 a half litre, 900 a litre (554, 54 and 1,496 purchases). Red palm oil: 300, 600, 1,200.
- The survey's unit-weight table (GH #1452) gives these rows 0.25 kg (0.2375 for red palm oil) and 0.43 kg at the median.

Every moved row is size-free: no sized form (`<unit> (<Size>)`, GH #1224) of either label is served. 4,649 of the 4,650 already carry a survey `Quantity_kg`, which the default kg ladder reads first (`survey_kg`), so no default mode moves. `ehcvm._stated_kg` reads only labels with a digit, so the build's stated-label check (#1452) never saw them. Under `units='iu'` they are now served in litres beside that survey mass, as `Bouteille de 1 L` already was.

Cold, private roots, base `5f4dfd09b` against `c2d00eac1` (later commits change no reading):

| | Senegal |
|---|---|
| `food_acquired(units='iu')` and through `Metrology.ladder()`: resolved reports | 431,809 → 436,459 (**+4,650**: 2018-19 2,236 + 388, 2021-22 1,593 + 433, quarter + half), all `unsupported` → `exact`; 0 rows on any other label; index and native columns identical |
| `food_quantities(units='iu')` | 431,596 → 436,245 rows; L 56,235.1 → 63,640.5 (**+7,405.4**, exactly Σ `Quantity` × stated size); kg unchanged |
| `food_quantities(units='iu', allow_inferred=False)` | 430,360 → 435,009 rows |
| default-mode tables | 25 of 25 frame-equal, `attrs` included |

Capéau-Dercon, one fit per wave, `market='v'`, `unit=None`, base against `6c846a6cc`:

| | 2018-19 | 2021-22 |
|---|---|---|
| in-fit reports | 130,313 → 131,997 | 147,386 → 148,844 |
| of which the two labels | 0 → 1,684 | 0 → 1,458 |
| other rows entering or leaving the fit | 0 | 0 |
| other rows, `reference_price` re-solved (relative change > 1e-9) | 1,987 (median 0.999, 11 beyond 2x) | 2,374 (median 1.006, 0 beyond 2x) |
| other rows gaining a `reference_price` / losing one | 302 / 0 | 309 / 0 |

These match the reviewer's figures. `Senegal/_/CONTENTS.org` has a dated entry with the same numbers and how the reading sits with GH #1224 and #1452. `tests/test_food_iu_ladder.py::test_senegal_quarter_and_half_litre_read_as_stated_litres` pins both labels, data-free.

### Side effects on a Capéau-Dercon fit (measured; not changed here)

The test fit is `Metrology.capeau_dercon` on Burkina Faso 2014 passage 1 from the served `food_acquired`, with `market='v'` and `unit=None`: 171,787 reports. Both arms fit the same base frame, base `5f4dfd09b` against `5fb736505`.

- The named labels enter the fit: 17,336 rows gain a native unit, and 17,039 of them are admitted. **But in-fit reports go only 67,510 → 67,734 (+224)**:

  | rows | in fit, base → head | change |
  |---|---|---|
  | named labels | 0 → 17,039 | +17,039 |
  | the three goods below, other labels | 21,573 → 4,287 | −17,286 |
  | other goods, other labels | 45,937 → 46,408 | +471 |

  The 471 are rows of two goods that gained a unit target and had none at base: Oeufs 470 (from one Demi-Litre bill) and Autres stupéfiants 1. No row of another good leaves the fit.
  - Estimated prices: 7,751 → 11,340.
  - Exact conversions: 57,515 → 67,898.
  - Price equivalents: 2,400 → 2,803.
- **Three goods lose their unit target.** `_fit_food._dimensions` keeps a good's metric dimension only when every admitted metric purchase agrees. Five litre-fraction purchases (positive quantity and value, 2014 passage 1) now disagree with the purchases stated in kg:
  - Cube alimentaire: 2 in L against 3 in kg;
  - Riz: 1 Demi-Litre against 4,635 in kg;
  - Tomate fraîche: 1 Demi-Litre and 1 Quart-Litre against 157 in kg.

  That removes the target from 19,328 rows (Cube 9,939, Tomate 7,578, Riz 1,811), 17,286 of them training bills. Meanwhile 14,403 rows gain one: 12,834 on the named labels and 1,569 on seven goods with no metric purchase at base (Oeufs gets a litre target on 621 rows from one Demi-Litre bill). Net unit targets: 91,073 → 86,148. The unanimity rule predates this PR.
- **A constant `unit=` does not get those goods back.** A kilogram target on a stated litre is an error, so `unit='kg'` now raises `Incompatible dimensions` for Riz and Cube alimentaire. Tomate fraîche already raised at base. The check reads every report, not only purchases, so four more goods newly raise (round-2 review of PR 2171): Pomme de terre (344 in fit at base; its only litre report is one own-produced `Quart-Litre` row), Oeufs (470; one bought and one produced `Demi-Litre` row), Bières et vins traditionnels (0) and Autres stupéfiants (1). A per-report Series fits them: 369, 471, 2,532 and 43. A per-report Series works: it gives each stated label its own dimension (`explicit_unit(u)[0]`) and kg to the other reports. Reports in fit:

  | good | `unit='kg'`, base | `unit='kg'`, head | per-report Series, head |
  |---|---|---|---|
  | Riz | 5,255 | raises | 5,730 |
  | Cube alimentaire | 9,601 | raises | 9,604 |
  | Tomate fraîche | raises | raises | 6,752 |

  Head figures: this branch's code on the base frame, run locally; they match the reviewer's. `docs/guide/metrology.md` now names the remedy.
- Values on the other (non-named) rows:
  - Rows that lost a value are exactly the three goods: `native_price` 18,167, `reference_price` 1,681, `price_equivalent` 1,437.
  - Rows that gained one: `reference_price` 3,604, `price_equivalent` 2,653, `native_price` 585.
  - Values re-solved in place under new anchors, ratio new/old, counting a row as moved when the relative change exceeds 1e-9. [The first draft compared floats exactly; that counted solver round-off as movement: 10,821, 12,860 and 1,933 rows, medians near 1.000.]

    | column | rows moved | median | p10-p90 | beyond 2x |
    |---|---|---|---|---|
    | `reference_price` | 9,397 | 1.013 | 0.88-1.24 | 244 |
    | `native_price` | 7,580 | 1.013 | 0.91-1.18 | 109 |
    | `price_equivalent` | 1,791 | 0.992 | 0.70-1.41 | 131 |
### Saved fits across this PR (disclosed; not changed here)

All three are under the same schema label, `lsms-metrology/1`, which records no vocabulary version. Measured on the node, with the snapshots in `/local/job43407955/data/`.
- **A Burkina Faso fit saved at base is refused at head.** `Metrology.open` re-checks each acquisition mapping against today's `explicit_unit`. The base fit maps 10 `Demi-Litre`/`Quart-Litre` rows to `kg`, so the head raises `ValueError: Acquisition mapping contradicts a stated unit or package size`.
- **`Metrology.catalog(directory)` then fails for the whole directory.** It opens every snapshot, so one base-saved Burkina Faso fit in a directory raises the same `ValueError` and the catalog lists nothing (measured with that fit beside a Senegal fit that opens).
- **A fit can keep its fit ID and serve different quantities.** The Senegal 2018-19 fit saved at base (`240e1a6c4590…`) opens at head with the same fit ID, but `fit.feature('food_acquired')(…, units='iu')` serves 214,716 resolved reports where base served 212,092 (litres 27,926.7 → 32,080.3), because the IU reading is today's, not the fit's.
- **A fit saved at head does not open at base.** The Senegal 2018-19 head fit raises `ValueError: Supply exactly one of each field […]` at development `c0eaf47da` (its anchor-count columns). A Burkina Faso fit saved at `5fb736505`, without the counts, raises `Wrong conversion for a defined unit` there (its exact `Demi-Kg` conversion).
- In the other direction things hold: the `5fb736505` Burkina Faso fit opens at head (`6c846a6cc`, with the anchor-count refusal) with its fit ID.

## #2136: metric anchors per connected component

`_solve` now counts, per connected component, the admitted reports in a stated size of the block's standard unit (`_Solution.anchors`). It counts reports, not grouped design rows: twelve kg bills in one market are one design row but count twelve. Holdouts and exclusions are already out, and a fit block is one unit, so mass and volume are never pooled. Two counts are served:

- `price_anchor_n` (prices and measurements) counts the component behind the standard price.
- `factor_anchor_n` (conversions and measurements) counts the component behind the package equivalent. It is missing on `exact` rows and 0 when `unanchored` or `unsupported`.

They differ when a shared package effect pairs with a price from another component. That is why the issue's single `anchor_n` became two prefixed columns; `anchor_price` already names the price component's price. A rename is one line in `_contract.OPTIONAL`.

**A fit saved before #2136 still opens after it, with its fit ID** (the reverse does not hold: "Saved fits across this PR"). The counts are optional catalogue fields:
- validated when supplied: an estimated price or an equivalent needs at least 1, an unanchored or unsupported row has 0, and a definition has none. A supplied column counts every estimate, so a missing count on any of those four statuses is refused with "Supply … for every estimate, or omit the column" (`6c846a6cc`; the first version let it through, contrary to `docs/api/metrology.md`, review finding 5). That breaks no saved fit: base fits carry no column, and Capéau-Dercon fills every row. Measured: the `5fb736505` Burkina Faso fit (no counts) and the head Senegal fits open at `6c846a6cc`, and the `c2d00eac1` Burkina Faso fit, saved with counts before the refusal existed, opens at the code head `85f9a31a0` with its fit ID (`met-c2open-85f9a`);
- stored only when supplied;
- served as `Int64` NA when absent, except for a request that matches no catalogue cell, which reads 0 like every other count (`_lookup` zero-fills unmatched `*_n`; the guide now says so).

A result saved without them keeps its content and fit ID, and quote or weighing suppliers need not invent one. A new fit on the same data gets a new fit ID. Docs: `docs/guide/metrology.md` (support fields; uncertainty) and `docs/api/metrology.md` (supplier columns).

Tests cover:
- the issue's three fits: anchors 12, 1, 1, with `price_n`/`factor_n`/`native_n` 24/12/12 and the same SE;
- the no-kg control, and the single kg bill held out (unanchored, with the native price kept at XOF 100);
- 5 of 12 kg households held out: both counts are 7, not 12, while the component stays anchored. The review's mutant, which adds the held-out metric reports back into an anchored component's count, passed every earlier test and fails this one;
- distinct price and package components under a shared scope;
- the optional-field contract, including the refusal of a missing count on an estimate.

**On a real fit** (the Burkina Faso 2014 passage-1 fit above, `5fb736505` against `c2d00eac1`):
- All 18, 29 and 50 existing columns of prices, conversions and measurements are equal.
- `fit_id` differs on every row, as expected from the new fields and the longer `options.support` text.
- Of 2,803 price equivalents, **1,360 rest on one metric report** in their package component; 191 of those have `equivalent_se_log` < 0.1. The median is 2 reports and the maximum 11.
- Of 11,340 estimated prices, 4,076 rest on one metric report (median 2).
- A fit saved at `5fb736505`, without the counts, reopens at head with the same fit ID and serves `factor_anchor_n` missing on all 81,433 conversion rows.

## Cache and hashes

Hashes from the probe (`scripts-notes/hash_probe.py`), development `c0eaf47da` against the code head `85f9a31a0` (re-run after the review round; the first run, `5f4dfd09b` against `c2d00eac1`, gave the same zeros):

| fingerprint | moved |
|---|---|
| `Country._table_cache_hash` | 0 of 547 |
| `Wave._input_hash` | 0 of 2,280 |
| `build_transforms_fingerprint` | 0 of 44 |
| `framework_imports_fingerprint` | 0 of 38 |

Positive control: a no-op statement in `transformations.food_kg_factors` moves 72, 483, 0 and 3 (Ethiopia, GhanaLSS, Uganda), so the probe sees a closure edit. `_food_iu` reaches no build closure, including the `food_quantities_from_acquired` closure those three countries import. The metrology package is read path only. No country script imports either (`rg`).

## Tests and mutants

All results here are at the code head `85f9a31a0`; the branch head adds a ledger commit only.

At `85f9a31a0`, on the node with a private root, `-n 4 --dist=loadfile`, BLAS pinned and `LSMS_BUILD_WORKERS=1`, **529 passed in 7m51s** (527 at `c2d00eac1`, plus the partial-holdout and Senegal tests). The files run were `test_food_iu_ladder`, `test_food_iu_api`, `test_capeau_dercon`, `test_metrology_reader`, `test_metrology_provider`, `test_feature_attrs_carriers`, `test_gh1983_mali_food_quantities`, `test_issue2163_senegal_paquet`, `test_volume_as_mass_kwarg`, `test_metric_decimal_comma` and `test_api_discoverability`. Also there: `scripts/api_surface_audit.py --strict` and `examples/metrology.py` (which goes through `from_tables` under the new refusal) exit 0, and `git diff --check c0eaf47da...HEAD` is clean (re-run locally at the branch head).

Mutants, each applied in a step clone and reverted (the clone ends clean). All nine are killed:

| mutant | failing tests |
|---|---|
| drop `quart-kg` from `_NAMED_FRACTIONS` | `test_a_named_fraction_of_a_metric_unit_is_an_exact_size[Quart-Kg…]`, `test_named_fractions_keep_the_reports_and_stay_out_of_the_kg_modes` |
| drop `half liter` | `test_a_named_fraction_of_a_metric_unit_is_an_exact_size[Half Liter…]` |
| drop `quart de litre` (Senegal's spelling) | `…is_an_exact_size[quart de litre…]`, `test_senegal_quarter_and_half_litre_read_as_stated_litres` |
| `anchors` counts every edge (not only metric ones) | 20, including the anchor-count tests; the older scope tests fail through the contract check (an unanchored row with a positive count) |
| `anchors` counts grouped edges, not reports | `test_anchor_counts_separate_fits_that_immediate_support_cannot[12-…]`, `test_held_out_metric_reports_leave_the_count_while_the_component_stays_anchored`, `…follow_the_price_and_package_components_separately[1,2]`, `…cover_the_whole_shared_component` |
| equivalent takes the price component's count (`a.anchors`) | `…follow_the_price_and_package_components_separately[1]` |
| contract validation of `factor_anchor_n` disabled | `test_supplied_anchor_counts_are_served_and_validated` |
| **the review's survivor**: held-out metric reports added back into an anchored component's count | `test_held_out_metric_reports_leave_the_count_while_the_component_stays_anchored` (only; every earlier test passed it) |
| a missing count on an estimate allowed again | `test_supplied_anchor_counts_are_served_and_validated` |
| (local, first round) anchor columns left out of `MEASURES` | `test_anchor_counts_separate_fits…` |

## Residuals (drafts)

1. **`units='kgs'` still infers kilograms for these labels.** `KNOWN_METRIC` was left alone, as the lane brief instructed. `transformations.py` is not in #2155's file list at `53cb61d90`, but teaching it these labels moves served kilograms, which is a corpus decision of its own. Median kg per unit served at base, from `food_kg_factors` on the served `food_acquired`, against the stated size:

   | label | median served | stated | served kg against stated |
   |---|---|---|---|
   | Burkina Quart-Kg | 0.375 | 0.25 | 6,138 vs 4,507 |
   | Burkina Quart-Litre | 0.46 | 0.25 | 1,489 vs 829 |
   | Burkina Demi-Kg | 0.5 (p90 0.83) | 0.5 | 5,759 vs 5,059 |
   | Burkina Demi-Litre | 0.5 | 0.5 | 35,869 vs 35,987 |
   | Malawi Half Kg (4 rows) | 3.17 | 0.5 | 12.7 vs 2.0 |
   | Malawi Quarter Kg (1) | 5.04 | 0.25 | 1.26 vs 0.06 |
   | Malawi Half Liter (1) | 0.69 | 0.5 | 0.69 vs 0.5 |

   At the median the ladder already serves Demi-Kg and Demi-Litre at their stated size. It serves Quart-Kg 1.5x and Quart-Litre 1.8x high, and Malawi's six reports far off.
2. **Burkina Faso `CONTENTS.org` note**, owed after #2155 (which edits that file). Dated 2026-12-18: the four EMC 2014 fraction labels are exact sizes for Metrology/IU. Passage 1 only. The `units='kgs'` ladder still infers them.
3. **Dimension rule.** In `_fit_food._dimensions`, one stray metric bill vetoes a good's dimension, and one bill sets it (Oeufs). A rule question for the maintainer.
4. **Saved fits across a vocabulary or contract change.** A v1 snapshot records neither the vocabulary version nor the optional fields its reader must know, and all of the following happen under the one label `lsms-metrology/1` (measured, "Saved fits" above):
   - a base-saved Burkina Faso fit no longer opens at head, and `Metrology.catalog(directory)` raises for the whole directory when that one fit is in it;
   - a base-saved fit that does open keeps its fit ID but serves today's IU reading: Senegal 2018-19, 212,092 → 214,716 resolved reports under `units='iu'`;
   - a fit saved at head does not open at base ("Supply exactly one of each field"), nor does one saved at `5fb736505` ("Wrong conversion for a defined unit").
   Options for the maintainer: accept (Metrology is new; refit), record the vocabulary and optional fields in the manifest under a new schema label, or let `catalog` report an unopenable file rather than raise.
5. **#2136 remainder: geographic reach of the anchors.** The issue asks for the places and periods of the metric reports, not only their count. `price_places`/`factor_places` give the component's reach, not the anchors'.
6. **Malawi strings left unsupported.** Five reports of `N-Litre <container>` (the issue comment kept them separate) and the misspellings `Halflitre` / `Half Litr`.

## Not done

- `mkdocs build --strict`: mkdocs is not installed in the venv.
- GitNexus: the MCP server did not connect. `rg` call-site sweeps were used instead (ledger §2).
- Malawi was measured at commit 1, not re-run at head. The Burkina Faso head run read a warm copy of the commit-1 root, not a cold build. Both are covered by 0 build hashes differing and by commit 2 touching only `metrology/`.
- The real Malawi guard strings (`Half Suck 50Kg`, `Half Chigoba 5 Liter`, `Halfof250Grams`, `Half Litr`, `Halflitre`) were checked by hand, as listed above. They are not pinned in tests.
- `tests/test_gh1051a_provider_diagnosis.py` (data providers, not Metrology) ran locally only: 28 passed.
- Senegal's served modes were measured at `c2d00eac1` and its fits at `6c846a6cc`, not at the code head `85f9a31a0`. No later commit changes a reading or a fit: they add tests, docs, a comment, `CONTENTS.org` and the supplier refusal, and 0 build hashes differ.
- The re-solved Burkina Faso table and the in-fit decomposition were re-derived from the stored base and commit-1 measurements, not from a new fit. Commit 2 left every existing column equal (above).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
