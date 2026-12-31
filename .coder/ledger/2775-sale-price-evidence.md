# #2775 | Sale evidence in Metrology

Search used ripgrep and local Git history at
`4790785935d3e3d49409c40fa5fba3d38d57fcf1`.
Inherits [STANDING.md](STANDING.md).

## §1 Task

Distinguish a recorded crop sale from usable price evidence in both
sale-only and joint fits. A positive total on each side can combine
quantities and receipts from different lines. Keep the amounts visible.
A caller changing the provenance policy must never turn an unsupported
ratio into evidence for training or validation.

## §2 Existing machinery

| Location at base | Role and controls |
|---|---|
| `metrology/_fit_sales.py:40,78–145` | Project sale fields, select reports and retain native keys. Preserve the sale's own unit, condition, recorded amounts and provenance. #2210 and #2128. |
| `metrology/_fit_sales.py:215–295,299–386` | Apply the separate provenance masks before the majority metric vote and report evaluation. Check the no-key branch fixed in `0b50c962f`. |
| `metrology/_fit_food.py:341–361,429–492,543–562,600–650` | Reuse the same sale role in the joint fit after cross-role household exclusion. Keep purchase eligibility independent. See `040aebc22` and `tests/test_metrology_sales.py`. |
| `metrology/_capeau_dercon.py:366–392`, `metrology/_hierarchical.py:657–690` | Existing eligibility decides the training rows, candidate dimension votes and tuning inputs. Joint validation scores purchases. No solver changes needed. |
| `metrology/__init__.py:333–420`, `metrology/_contract.py:375–410` | The stored report includes the original fields and evaluation. A report with unknown evaluation receives no validation ratio. Verify save and reopen. |
| `lsms_library/data_info.yml`, `Columns.crop_production` | Sale amounts are additive on compatible relabels. Diagnostic labels are optional, non-additive strings. |

## §3 Definitions in force

[metrology-sales.md](metrology-sales.md) and
[sweep-crop-kg-step2-20261222.md](sweep-crop-kg-step2-20261222.md)
record Q-S2-1. A supplied `eligible` governs training. Only
`validate_non_donors` admits flagged held-out bills for comparison.
These switches govern the derivation screen. Neither establishes
that the two reported totals cover the same transactions.

The Malawi note on Modules I and Q gives the sale its own unit and
condition. Module Q has no shelled/unshelled field before 2016–17.
Keep the missing-unit fallback of Q2210-2. Preserve the #1702 value and
the #2161 exceptions. No quantity or receipt is recoded by the fit.

## §4 Invariants

- The seller's original amounts, unit source and flags survive in the
  attached report. A sale with a positive quantity or receipt remains
  a report on a complete key. Keep zero/zero out of the sale role.
- Apply line support before the provenance opt-ins on both roles' sale
  paths and before deciding the dimension. Hold out whole groups even
  when the flag was placed on a row that cannot supply a price.
- Missing optional fields contributed by another country in a pooled
  table must leave unrelated providers unchanged. Mixed and standalone
  admissions must agree within each provider.
- Cash totals, diagnostic screens, physical weights, external catalogues
  and the country producer's attachment decisions are separate concerns.

## §5 Reuse decision

Carry the two source diagnostics through the shared sale projection and
apply one support check to the two admission masks. Preserve the
derivation registry, estimators, snapshot format and existing reader.
Exercise both public suppliers with invented households, partial and
disjoint totals, independent override combinations, rejected extreme
prices, positive controls, holdouts, dimension votes and pooled frames.

## §6 Limits and verification

A fit cannot recover line membership from marginal sums. The country
producer owns the gate and coverage labels. This ledger covers the shared
schema and the two Metrology adapters. The opt-in price-implied harvest
factor (`quantity_audit._sale_price_reference`, `transformations._price_implied_offer`)
and `transformations.median_price_valuation` are separate price consumers.

On the base an invented frame with four complete, four partial and
four disjoint reports trained both fits on all twelve. Holding the eight
unsupported reports out gave all eight a validation ratio, including with
both provenance opt-ins. Both fits discarded the diagnostic fields.
The regression criteria are four retained donors, zero unsupported
comparisons, unchanged evidence under changes to rejected amounts and
preserved validation of eligible held-out controls.
