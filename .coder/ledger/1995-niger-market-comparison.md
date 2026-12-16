# #1995 Niger EHCVM market comparisons, 2026-12-16

Search used git and ripgrep on `ade1c0a45`. GitNexus is unavailable.
See [STANDING.md](STANDING.md).

## §1 Task

Supply a reproducible aggregate diagnostic comparing positive 2018–19
purchase unit values with S05 quotes. Distinguish unusually high household
reports from high assigned regional medians. Preserve the current data,
donor eligibility, flags and derivation inputs.

## §2 Existing machinery

- `Niger/2018-19/_/mapping.py:313–376,419–696` implements the #1708
  off-quarter-grid test, consumption and purchase cells, #876 prices,
  median calculation, fallback and source registry. See
  `tests/test_gh1707_served_corrections.py::TestNigerRule` and
  `tests/test_ehcvm_7day.py::TestFunction`.
- `Niger/2018-19/_/community_prices.py:1–62` and
  `Niger/_/niger.py:2478–2610` match item codes and unit-size codes and
  retain the two price slots under #823. See
  `tests/test_community_prices_variety.py`. The quantity per quote is
  one by instrument design, recorded in the registered derivation.
- The public `Country.derivation_inputs` exposes the complete price donor
  frame. The public `food_acquired` and `community_prices` paths allow
  a second comparison on the served item and unit labels.

## §3 Definitions

Use [STANDING.md §§3–4](STANDING.md), `lsms_library/data_info.yml` and
`Niger/_/CONTENTS.org:1387–1464,4185–4349`. The #1708 rule requires
“Region floor of 3” and “Only previously valued”. A genuine report
means an eligible unflagged report for this rule. No claim of price
accuracy follows from that definition.

## §4 Invariants

Compare equal product, unit and size, with at least five distinct
quoting clusters. Use the highest national quote and strict greater-than
tests. Do not equate a household's last bill with a week of expenditure.
Never count a revaluation twice. Do not export household identifiers.

## §5 Reuse decision

Reuse the actual #876, #1708 and #823 helpers and the source registry.
The new diagnostic adds the reference-price comparison and separate
direct and downstream totals. A synthetic fallback demonstrates two
eligible reports dominating a median of three.

## §6 Open questions

High relative prices alone cannot establish a replacement amount, a
unit conversion or which donor to remove. A served flag or donor-policy
change would require a separate decision.
