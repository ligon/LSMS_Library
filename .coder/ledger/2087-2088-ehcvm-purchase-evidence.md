# EHCVM last bills and mixed purchase keys (#2087, #2088)

Base `60ea6d443`. Git and ripgrep call-site search per CLAUDE.md
“Code intelligence”. The shared prior-art skill was unavailable.
This ledger uses the repository template and inherits STANDING.md.

## §1 Task

Trace Section 7B in Burkina Faso, Mali and Niger in 2018–19 and
2021–22. Distinguish inconsistent last bills from seven-day purchases
and from evidence for a price. Test the consequences of combining food
codes at Wave, Country and Feature. Keep the released valuation rules.

## §2 Existing machinery

Paths are under `lsms_library/` unless indicated.

| Symbol | Base anchor | Purpose and tests | Decision |
|---|---|---|---|
| `unit_match`, `derive_ehcvm_purchase_value`, `food_acquired_ehcvm` | ehcvm.py 584–725 | Two units and sizes, net consumption, provenance. test_ehcvm_7day.py | Reuse |
| `screen_last_purchases` | food_audit.py 842–1017 | Timing and raw lot screen. test_food_audit_last_purchase.py | Reuse, distinguish from delivered values |
| `LastPurchaseUnitCode`, `food_acquired` | countries/Burkina_Faso/2021-22/_/mapping.py 41,166 and Burkina_Faso/_/missing_codes.yml 10 | Both samples, #1965 sack spelling and #2054 panel-only read. test_issue1965_burkina_unit_spelling.py, test_gh1276_burkina_cs_food_acquired.py | Reuse |
| `rice_ration_rows`, `derive_flagged_purchase_local_median` | countries/{Mali,Niger}/2018-19/_/mapping.py 120,658 respectively | #1707 exclusion, #1708 eligible local prices. test_gh1707_served_corrections.py | Reuse |
| `_normalize_dataframe_index`, `_pairing_record`, `_collapse_duplicate_index` | country.py 16237, feature.py 962–1109 | Separate sums, derivation union, quote and common-grain rules. test_gh2104_food_acquired_price_schema.py | Exercise |
| `_purchase_counts` | _food_expenditure_coverage.py 263 | #1985 on input acquisitions. test_food_expenditure_coverage.py | Cross-check |
| `food_acquired_valued`, `_purchase_gap_donors`, `food_prices_from_acquired`, `food_kg_factors` | transformations.py 3888,4852,5555,2827 | #2084, #2147, native and kg ratios. test_gh2084_prior_donor_report.py, test_purchase_gap_valuation.py | Reuse |
| `generate` | repository scripts/promote_recall_records.py 222 | Promotes .coder/coverage/food_recall.csv into country recall.yml. test_recall_record.py | Regenerate from six notes |

## §3 Definitions

STANDING.md §3, CLAUDE.md “Derived Tables” and “Derived Values”,
`lsms_library/data_info.yml` 122,151,4203 and each country's
`_/derivations.yml` seven-day entry govern the interpretation.
See ledgers 1985-purchase-coverage, 2054-burkina-panel-amount,
2147-purchase-gap-valuation and 1452-ehcvm-survey-unit-weights.
Compare each country's CONTENTS.org entries for #876 and Section 7B
with the later entries for #1224, #1452 and #2084.

## §4 Invariants

STANDING.md §4 and CLAUDE.md “Panel ID Transitive Chains and the
`attrs` Flag” apply. Check both Burkina Faso namespaces before applying
the panel map once (#1276). Keep Mali's unmatched sample households
(#2001). A sample half does not imply a second recall (#1997).
The last-bill screen uses the native carrier before #1983 decoding.
A blank, a zero, an explicit negative response and a missing response
have different evidentiary meanings. Preserve measured quantities,
money, volume treatment, native answers and #1708's donor restrictions.

## §5 Reuse decision

Extend documentation and add a synthetic comparison using the existing
transformations. The private audit needs source-line membership across a
many-to-one reduction. Neither #1985's served counts nor #2032's later
Feature report retains that information. Compare independent sums and
household sets to both boundaries. Re-run the released valuation and kg
machinery on copies for sensitivity only. No product decoding (#2086),
new classifications, public columns, warning or pricing policy.

## §6 Decisions reserved

Any recency exclusion or change in the eligibility, denominator or
disclosure of combined purchases needs a maintainer decision. Evidence
of different product codes alone does not establish a price for a gap.

### Phase 3 — verification

* `_/derivations.yml` seven-day rules and assumptions, recall notes and
  `CONTENTS.org` — OK (§§2–4). Only prose changed. Checked the generated
  text and parsed the registries against the base. No input, function,
  classification, recall day or ask count changed.
* `_section` and `_country` in `tests/test_ehcvm_purchase_evidence.py` —
  OK (§§2, 5). Synthetic inputs reach the existing screen, hook and reducer.
* Timing and distinct-size tests — OK (§§3–4). Timing is separate from
  unit comparison, a positive net quantity and usable price evidence.
* Sum, median and hidden-gap tests — OK (§§2, 5). Independent sums,
  all-blank, zero, several codes and a fully paid control distinguish
  mixed coverage from the effect of changing the averaging operation.
* Volume and optional valuation tests — OK (§§2, 4). The same published
  rules value the synthetic examples. No new donor or conversion rule.
* Private comparison program — OK (§5). Compares native and decoded
  answers, checks one-pass household and source joins, and measures
  effects on copies. The worker tested the verifier with synthetic
  inputs only. The authorized reader must supply current counts.

All 13 new cases passed. The focused source-free selection passed 454
cases and skipped two inapplicable argument combinations. The new tests
exercise the refusal of both. No held-file result is inferred from a skip.
