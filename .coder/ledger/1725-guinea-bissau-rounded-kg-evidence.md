# Prior-art ledger — Guinea-Bissau rounded quantities and kilogram evidence (#1725)

Inherits [STANDING.md](STANDING.md). Search used ripgrep and local Git
(AGENTS.md, “Code intelligence”). Reviewed the complete change from
`ae1792a243f603ce9269a035233b84ca93b21297` to
`028764fa8172ec5e24d8fea4b4c06dffab739b43`, including the serving recount
and #1966 fixture in `a36a939aa`. Anchors below refer to that starting tree.
`T` denotes `lsms_library/transformations.py`. Country paths are relative to
`lsms_library/countries/Guinea-Bissau/`.

## §1 Task, restated

Repair the private #1725 diagnostic for the two EHCVM waves. Compare the
current pooled estimate with excluding the 2021-22 rounded reports from
kilogram estimation. A allows those reports to borrow estimates supported
by 2018-19. B withholds price-inferred factors on the rounded reports.
Keep the original acquisitions, weights and production ladder intact.
The maintainer accepted the existing series with disclosure on 2026-11-13.
The supplied issue has no later comment choosing A or B.

At the starting revision all four review findings reproduced on invented
data. A one-shot key list gave 56/56/56 positive conversions instead of
56/48/28. An exhausted declaration changed A from 38 to 48. Eight lost
conversions contributed zero instead of −8 kg and −800 in summed per-kg
values. An absent donor, missing labels, an extra wave, pooled reports
and reversed factors passed. Both alternatives promoted registered litre
copies to survey weights with volume conversion disabled.

## §2 Existing machinery

| Symbol | Source | Role and checks | Decision |
|---|---|---|---|
| `food_kg_factors`, `FOOD_KG_FACTOR_LAYERS` | T 2827, 2235, 3386–3508 | Eight sources, positional serving, spread and size-pool counts. See #850 and #1509 tests and ledgers | Reuse |
| `_priced_rows`, `_purchase_evidence`, `_nonpurchase_evidence` | T 2488, 2745, 2775 | Eligibility and separate fallback estimators. `_pooled_kg_rungs` at 2652 also covers size pooling | Reuse |
| `_without_metric_totals`, `_apply_kg_conversion` | T 1261, 3123, 3624–3669 | #2444 screens registered metric copies for both estimation and conversion. Genuine survey totals win even without a usable quotient | Reuse for serving and attribution |
| `food_quantities_from_acquired`, `food_prices_from_acquired` | T 5407, 5560, 5746–5762 | Aggregate converted or native quantities and take medians of per-kg values over visits | Compare against both on invented frames |
| `MULTI_SEP`, `parse_key`, `union_keys` | `lsms_library/derivations.py` 144, 174, 201 | Registry separator is `+`. Other punctuation can occur in a key | Follow the registry for key unions |
| `refuse_pooled` | `lsms_library/_pooled.py` 53–61 | Prevent aggregation of different countries' local household keys and currencies | Reuse |
| `Country._unit_kg_factors`, `_no_kg_factor_cells` | `lsms_library/country.py` 4507, 4581, 12570–12579 | Declarations apply to the estimate over all waves, including when serving one | Reuse even with a supplied frame |
| `food_acquired`, `_withheld_rows` | `2021-22/_/mapping.py` 378–428 | Per-source quantity and withheld keys, covered by `tests/test_gnb_2021_wave.py` | Read only |
| `_guinea_bissau_rounded_kg_evidence_audit.py` | `lsms_library/` | Only this diagnostic and its #1725 tests call these helpers. Compare #2090's isolated volume audit | Extend in isolation |

## §3 Definitions and conventions in force

- See STANDING §3, CLAUDE.md “Derived Tables” and “Derived Values”,
  `lsms_library/data_info.yml` 122, 151–152, 4241 ff. and `_/data_scheme.yml`
  103–113. Kilograms are summed only on output `u='kg'`. The sum of grouped
  `Expenditure / Quantity_kg` values is a diagnostic in XOF/kg, distinct from
  spending. Distinguish input reports, positive quantities, output groups and items.
- `_/CONTENTS.org` 1276–1279, 1308–1322 and `_/derivations.yml` 198–211,
  278–296 qualify the issue's “Every row carries”. The notes say “every
  row of the wave with a quantity carries” the rounded key. Zero-rounded
  consumption has its own key with quantity and expenditure missing.
  “One purchased row each” in the older mapping comment (307–308) misses
  the never-bought group served as `s='other'`. The implementation and
  registry agree with the notes. Total consumption and last purchase have
  the even-integer signature. Own production and gifts have odd exceptions.
  Test provenance, never parity of a reported number.
- `_/CONTENTS.org` 1361–1390 and 1605–1615 record the size convention,
  historical pooled movements and unresolved weight file. `Inteiro` joined
  the size vocabulary on 2026-12-21. The older issue's top-ten share,
  unit-rung contribution and median ratio of separate estimates are
  historical observations unless independently checked.

## §4 Invariants and assumptions

- STANDING §4 applies. Only sanctioned private country reads and metadata
  checks. Retain aggregate evidence and warning categories without row
  examples. No external weight validation or reconstruction of rounding.
- Require the two named waves and a single country for the comparison.
  The two keys must be disjoint, complete in 2021-22 and absent in 2018-19.
  Mask expenditure and any direct kilograms on excluded rows before both
  price estimators. The rows and labels remain, so a sized sibling can
  still trigger pooling (T 2422–2478). A label match alone proves no vote.
  `no_kg` acts after estimation (T 3330–3362).
- Preserve the fit record under `kg_factor_before_serving_policy` when the
  selected source changes. Recount served sources, spread and pooled sizes
  after the overlay. Preserve direct mass even if native quantity is missing.
  The B comparison must not silently retain a price-inferred factor.
- Compare all factor columns against the older wave alone at numeric
  `rtol=1e-12`, `atol=1e-15`, matching missing values and exact source
  labels. Fit attributes intentionally describe different evidence pools.
- No production importer was found. `country.py` 2196, 2653–2689,
  7173–7200 excludes `CONTENTS.org` from build inputs and folds framework
  imports into cache keys. Check the scoped keys before and after. The
  #1509 re-warm in AGENTS.md 823 concerned changes to reachable transforms.
  The #1966 parent/child check is a same-revision check.

## §5 Reuse decision

| Question | Decision | Reason |
|---|---|---|
| Which reports vote? | Extend the existing masking wrapper and validate comparisons | Fit through T. Snapshot iterables before repeated calls. Count priced exclusions by source. |
| Which kilograms survive? | Reuse T's metric screening and conversion | A restated volume is not an independent weight. The volume opt-out and genuine survey priority both matter. |
| What changed? | Extend the local decomposition | T accepts no precomputed counterfactual factors. Use actual converted totals and one price per native output group. Separate matched changes, signed losses and gains for cells and source transitions. Refuse ambiguous assignment. |
| How to check? | Extend the #1725 tests | Invented controls for each defect, aggregate held comparisons, unchanged #1966 isolation. Local aggregation omits runtime drop ledgers. |

## §6 Open questions for the human

The maintainer still needs to choose whether 2021-22 rounded reports may
borrow inferred factors from 2018-19. Keep the zero-withheld rows separate.
Neither this comparison nor the historical shifts establish physical
accuracy. Purchase-gap donor classification (T 3761–3762), Portuguese
liquid units and the #1727 weights remain separate questions.

---
### Phase 3 — verification

Pending focused checks of the repaired diagnostic.
