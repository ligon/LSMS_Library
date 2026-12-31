# #2775 | Sale evidence in Metrology and crop price donors

Search used ripgrep and local Git history at
`4790785935d3e3d49409c40fa5fba3d38d57fcf1`.
Inherits [STANDING.md](STANDING.md).

## §1 Task

Distinguish a recorded crop sale from usable price evidence in both
sale-only and joint fits. A positive total on each side can combine
quantities and receipts from different lines. Keep the amounts visible.
A caller changing the provenance policy must never turn an unsupported
ratio into evidence for training or validation. Apply the same requirement
when sold quantities and receipts supply price-implied weights or the
standard median crop price. Leave the non-sale and sum rules to the
country producer.

## §2 Existing machinery

| Location at base | Role and controls |
|---|---|
| `metrology/_fit_sales.py:40,78–145` | Project sale fields, select reports and retain native keys. Preserve the sale's own unit, condition, recorded amounts and provenance. #2210 and #2128. |
| `metrology/_fit_sales.py:215–295,299–386` | Apply the separate provenance masks before the majority metric vote and report evaluation. Check the no-key branch fixed in `0b50c962f`. |
| `metrology/_fit_food.py:341–361,429–492,543–562,600–650` | Reuse the same sale role in the joint fit after cross-role household exclusion. Keep purchase eligibility independent. See `040aebc22` and `tests/test_metrology_sales.py`. |
| `metrology/_capeau_dercon.py:366–392`, `metrology/_hierarchical.py:657–690` | Existing eligibility decides the training rows, candidate dimension votes and tuning inputs. Joint validation scores purchases. No solver changes needed. |
| `metrology/__init__.py:333–420`, `metrology/_contract.py:375–410` | The stored report includes the original fields and evaluation. A report with unknown evaluation receives no validation ratio. Verify save and reopen. |
| `lsms_library/data_info.yml`, `Columns.crop_production` | Sale amounts are additive on compatible relabels. Diagnostic labels are optional, non-additive strings. |
| `_pooled.py:31–47` | Resolve country level or column before an inherited single-country attribute. |
| `quantity_audit.py:1847–1880`, `transformations.py:7241–7264` | Reuse the existing positive sale and unit masks before grouping. Both sides of the comparison require eligible prices. |
| `transformations.py:12136,12527` | Filter the standard crop price donors before all median, weighting and geographic fallback steps. Preserve the recipient rows, custom value columns and food pools. |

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

The 31 December 2026 decision requires an affirmative, fully matched
positive pair. Malawi amounts with `Sale_gate=yes` and
`Sale_coverage=complete` can qualify. A group with explicit No throughout
and both fields wholly blank gets 0/0 at production, identifiable from
`no` and `blank`. Preserve recorded amounts. A known Malawi frame that
predates the change or drops a required marker cannot establish coverage.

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
- Positive finite native quantity and receipt are both necessary on
  affected providers. Even an explicit kg denominator cannot establish
  the missing match. A rejected donor can still be valued as a recipient.
- Cash totals, individually labelled ratios, external catalogues and
  the country producer's attachment decisions are separate concerns.

## §5 Reuse decision

Carry the two source diagnostics through the shared sale projection and
apply one support check to both admission masks and the two other price
pools. Place it in a private library helper because the existing
provenance and numeric masks cannot detect incompatible line coverage.
This keeps the price code independent of any fitted model. Preserve the
derivation registry, estimators, snapshot format and existing reader.
Exercise both public suppliers with invented households, partial and
disjoint totals, independent override combinations, rejected extreme
prices, positive controls, holdouts, dimension votes and pooled frames.

## §6 Limits and verification

A fit cannot recover line membership from marginal sums. The country
producer owns the gate and coverage labels. Its build fingerprint must
change so normal Malawi refreshes provide both columns. For an older
snapshot or a forced stale read, rebuild before fitting. Verify the two
additional price consumers separately from the two Metrology adapters.

On the base an invented frame with four complete, four partial and
four disjoint reports trained both fits on all twelve. Holding the eight
unsupported reports out gave all eight a validation ratio, including with
both provenance opt-ins. Both fits discarded the diagnostic fields.
The regression criteria are four retained donors, zero unsupported
comparisons, unchanged evidence under changes to rejected amounts and
preserved validation of eligible held-out controls.

### 31 December follow-up to §§1–6

At `b2e0b4c127b61e43fe718a9f067173e4582a4391` independent synthetic
checks found two points where the evidence in §3 could disappear.

- The sale projection in `metrology/_fit_sales.py:_sale_rows` discarded
  the only diagnostic when it belonged to a zero pair or a report
  lacking a complete native key. It also dropped an explicit country
  column, and a conflicting argument could hide a country attribute.
  Compute the provider requirement on the original frame before
  selecting sales. Preserve that decision in the CD and joint HCD
  admission controls. Keep the existing household exclusion and
  dimension rules in `_fit_food.py` and `_fit_sales.py`.
- A supplier can attach a held or external sale to a price catalogue
  through `Metrology.from_tables`. Its `measurements` check previously
  depended on the evaluation claim and a positive bill and count alone.
  Use the same coverage requirement for the sale role before comparing
  any bill, including a saved view, country selection or thin wave.
  `docs/api/metrology.md` permits original count and bill field names.
  Read those fields as supplied. Do not permit another field to
  contradict available native sale amounts.

Reuse `_sale_evidence.py` (§§2, 5). Preserve the source report, archive
format, pinned identity, dependency-group and duplicate bill checks.
A reader cannot refit a historical catalogue or infer transactions no
supplier reported. This safeguard covers the library's admission and
validation, including fresh supplier reports, without rewriting a
provider's statement of how it estimated its catalogue. Leave unrelated
roles, custom valuation columns, unmarked providers and all-empty union
columns for those providers unchanged. Add invented controls for these
boundaries, both provenance switches, native and mapped fields and
save/open. Repeat the joined Malawi checks against the producer.

The two standalone `quantity_audit` wrappers also know the country even
when the input lacks a country axis or attribute. Carry that information
to the existing factor audits on a shallow view. Retain the per-provider
axis for mixed inputs. Restrict the native amounts in §4 to positive
finite numbers or numeric text. A date, a Boolean answer or a complex
number is insufficient even with caller-supplied sold kg.

The #2210 and Malawi sale-basis release checks need constant skip and
failure messages. The generic `tests/released_data.py` helper explicitly
leaves assertion output and local variables to pytest. Guard these checks
across assertions, fixture setup and chained exceptions. As in
`tests/served_data.py` skip a missing source only on `FileNotFoundError`.
The sale-specific guard omits the exception itself from the skip reason.
Keep the original checks and mark the #2210 release case `requires_s3`.

### Agreement of redundant supplier amounts and scope of retained sales

At `a57f3750d033d029e7a04039c910a1a6928d574f` an invented supplier
declared an integer count or bill differing from the native column by
one above 2**53. The report retained distinct integers. The comparison
in `_sale_evidence.supported_sale_prices` converted them both to the
same float. As in `metrology/_contract.py:pack_report` and
`_frames.py:_numeric` for support counts, preserve the original numeric
scalars when testing agreement. Numeric text may occur in the optional
native copy. Verify agreement and disagreement across integer, float
and text forms with held and external reports. Keep the provider masks,
price arithmetic and canonical fitter paths unchanged.

The five-wave release replay also found zero-only groups without a
harvest match. The #1457 alternate-unit and Farm-level placements require
a positive quantity or receipt. Clarify the scope of the #2775 note in
Malawi’s `_/CONTENTS.org`. The sale sums preserve recorded pieces on
retained reports. Do not change the existing placements or add rows.

### 31 December follow-up on source pairs

At `ab7a5e14b4866104458c6ec608292d45e73cb77f` invented totals built
from positive quantities beside zero receipts and the converse
trained a sale and validated another in both public fits with both
overrides. The same occurred with an additional genuine pair. The
producer marked all these groups `complete`. See the companion
[Malawi ledger](2775-malawi-sale-coverage.md) for the line correction.

Keep the existing affirmative and complete check in
`_sale_evidence.supported_sale_prices`. Test the new `unmatched`
diagnostic through both estimators, held and external comparisons,
archived reports, median prices and kilogram price screens. Leave
other providers, custom valuations and cash sums alone. Explain the
positive line requirement in the Metrology guide and API. Earlier
totals alone cannot recreate that evidence. Rebuild from source
before fitting an older frame.
