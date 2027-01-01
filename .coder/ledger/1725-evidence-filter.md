# Prior-art ledger for #1725, Guinea-Bissau kilogram evidence

Search used ripgrep and Git at `4790785935`. Paths below are relative to
`lsms_library/` unless marked otherwise. `T` means `transformations.py`.
This ledger inherits `STANDING.md` §§2–4 and the `food_acquired` contract in
`data_info.yml`.

## §1 Task

On 31 December the maintainer chose “Allow earlier-wave factors, with
provenance.” Exclude Guinea-Bissau's registered rounded quantities from
estimating kilogram factors for either wave. Retain each report for
conversion. Check the earlier wave against its standalone estimates and
measure how many positive later reports can still be converted.

## §2 Existing machinery

| Symbol | Base location | Use | Tests in `tests/` |
| --- | --- | --- | --- |
| `quantity_as_released` and zero withholding | `countries/Guinea-Bissau/2021-22/_/mapping.py` 378–428 and `_/derivations.yml` 198–212, 278–297 | Reuse the exact identity key and preserve the second key | `test_gnb_2021_wave.py` |
| `MULTI_SEP` and `_without_metric_totals` | `derivations.py` 144 and T 1261 | Match a whole registry key in a union. Preserve the metric-copy screen | `test_gh2444_nigeria_metric_purchases.py` |
| `_purchase_evidence`, `_nonpurchase_evidence` and `_kg_evidence_ledger` | T 2745–2824 | Reuse the source filters on a separate frame. Extend the account of what they read | `test_gh1509_1068_1129_food_unit_evidence.py` and `test_gh1509_nonpurchase_fallback.py` |
| `food_kg_factors` and `_pooled_kg_rungs` | T 2827, 2652 | Filter before estimating on purchases, fallback, size and tableless variants. Keep the serving order and the original measured totals | `test_food_kg_size_pool.py`, `test_gh1452_older_rows.py` |
| `_served_rows` and `Country._FOOD_DERIVED` | T 2262, `country.py` 12356, 12534–12644 | Read all waves, then slice. Reuse declarations, conversions, grouping and the #1509 record in T 5514–5556, 5702–5781 | `test_gh1487_kg_subset_is_a_slice.py` |
| `per_country` | `_pooled.py` 126–216 | Apply the country label from the rows, or the per-country attribute after reduction | `test_feature_attrs_carriers.py` and the new #1725 controls |

## §3 Definitions and conventions

- `countries/Guinea-Bissau/_/CONTENTS.org` 1308–1322 says “every row of the
  wave with a quantity carries” the rounded key. The issue's “Every row
  carries” misses 3,945 withheld reports. The note says never-bought rows
  “are served at =s='other'=”. This qualifies “one purchased row each”
  in the mapping comment at 307–308. The implementation and registry
  agree with the note.
- The key is `Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even`
  and `MULTI_SEP = "+"`. No numeric parity or wave test identifies it.
- T 2488–2505 defines priced rows as positive finite value and quantity on
  a non-currency unit. T 2731–2742 uses `s == 'purchased'` when `s` exists.
  The #1509 purchase veto on fallback uses eligible prices in the cell.
- `KgFactorSource` partitions input rows (T 2235, 3411–3442). #1487 scopes
  serving counts to requested waves while evidence can come from any
  wave read. A sum of grouped unit values has units of XOF/kg. Expenditure
  has units of XOF.

## §4 Invariants

- `CONTENTS.org` 1372–1391 describes the historical two-wave estimate.
  `CONTENTS.org` 1605–1615 records the separate #1727 weight-table problem.
  Keep its ruling, the two acquisition keys, native answers, category,
  bills, purchase-gap donor classes and missingness unchanged.
- Keep `conversion_to_kgs` generic for crops too, following the #1509
  ledger §2. The live IU path passes `Derivation` to the food ladder
  (`_food_iu.py` 194–222). `feature.py` 373–393 records the loss of
  `kg_factor_evidence` at multi-country concatenation.
- `tests/test_gh1509_build_time_food_api_dependency.py` records three
  framework import closures. Check both country and wave hashes in fresh
  processes before and after. Leave the global schema unchanged.

## §5 Reuse decisions

| Quantity | Decision | Reason |
| --- | --- | --- |
| Eligibility | Add one exact, country-scoped key check | `no_kg` is a serving veto. A label or year would also screen unrelated rows |
| Weights and prices | Reuse the existing estimators and serving paths | Blank numeric evidence only for the fit. Keep every position for measured, declared, metric and inferred results |
| Provenance | Extend `kg_factor_evidence` only on a match | Report exclusions over the fit, direct and inferred coverage on served positive reports, and distinguish eligible waves from an identifiable donor |
| Comparison | Use the independent diagnostic at `46ae150bce` as a reference | The production path needs no configurable comparison policy |

## §6 Open questions

The December ruling resolves #1725. The meaning of the #1727 weight
codes remains a separate question and no such table enters this fit.

## Phase 3 verification

- `_GNB_ROUNDED_KEY` and `_rounded_kg_rows` are OK under §§2–4.
  The check matches a complete `+`-separated token and trims each part
  as `derivations.union_keys` does. The same constant retains the
  `own-evidence` classification for purchase-gap decisions. Substrings,
  unrelated keys, the zero-withheld key and a different country leave
  the fit unchanged.
- `food_kg_factors` is OK under §§2–5. With both waves present, the
  complete 2018–19 factor frame equals a standalone fit. Grouped totals
  recover 226,906.88 kg and a sum of unit values of 64,909,901.59 XOF/kg.
  Country subsets match the joint result. Both single-country Feature
  outputs agree on keys and values. The comparison uses the existing
  conversions, including the measured-mass priority and vetoes.
- `_rounded_kg_record` is OK under §§3–5. The 129,384 positive later
  reports split into 11,856 direct, 87,904 inferred using 2018–19 and
  29,624 without a factor. Only one country and one potential price
  wave permit naming a donor. Synthetic controls cover ambiguous donors,
  source-free input, both fallback rungs, duplicate labels, measured
  baselines, zero bills, invalid quantities, empty selections and volume
  opt-out. See `tests/test_gh1725_evidence_filter.py`.
- The §4 fingerprint check used fresh processes with
  `bench.sentinel_audit.hash_probe` before and after the edit.
  Changes cover 84 of 534 country keys and 555 of 2,338 wave keys,
  confined to Ethiopia, GhanaLSS and Uganda. No Guinea-Bissau hash
  changes. The 18 missing wave hashes stay missing.

### Integration with the mass-reference controls

The full synthetic suite found one obsolete #2033 expectation. Its
Guinea-Bissau case gives the registered rounding key to every observed
row, then expects those same rows to set a price ratio. Under #1725 the
69 direct metric conversions must survive and the other 31 positive
reports have no unrounded donor. A final withheld count is a different
key and never adds a quantity. Retain the original 25 / 27.5 ratio as
the control obtained by removing only the rounding key. This changes
an expectation in a generated example and no production logic.

Independent review of the mass control found four sentences in
food_kg_factors that predate the evidence exclusion. Qualify the
description of price evidence for source-labelled and source-free
inputs. The scope of cross-wave pooling is unchanged.
