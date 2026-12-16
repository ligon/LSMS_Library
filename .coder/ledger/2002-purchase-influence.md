# Prior-art ledger for #2002 — influential food purchases

2026-12-16. Ripgrep and Git floor at 22db596b0, including a001c319a and
c8a77b3eb. No usable GitNexus index here. The L1 snapshots were staged
at 11c6544da. No country source inputs changed before 22db596b0.

## §1 Task, restated

Measure how much spending depends on unusually large food payments,
quantities and unit values. Show where comparable evidence is missing,
preserve the amounts and any price or derivation supplied with them,
and keep repeated purchases observable.

## §2 Existing machinery

| Symbol | Location | Reuse and check |
|---|---|---|
| _numeric, _group_stats | quantity_audit.py L743, L753 | Nullable conversion and finite group medians. Pin to direct pandas calculations. |
| _usable_units | quantity_audit.py L1293 | Exclude missing units and money labels. Apply #1984's trimming and explicit dash rule. |
| _scope, valuation_support | food_audit.py | Reuse the single-country acquisition checks and report style. Compare within money and recall scopes. |
| _level_or_column | transformations.py L4887 | Read named keys on either axis without resetting or joining duplicate observation keys. |
| food_expenditures_from_acquired | transformations.py L3917 | Independently reconcile positive purchase amounts to the ordinary output. It sums across units so cannot supply the audit pairs. |

All paths are relative to lsms_library/. The original diagnosis in
diagnose.py (unit_screen) is a separate cross-check of the medians.

## §3 Definitions in force

STANDING.md §§3–4 and lsms_library/data_info.yml define acquisition
source, native unit, currency and recall occasion. #1984 identifies
unpriced placeholders. #1998 counts the separate median valuation pool.
#1995 checks the provenance of independent quotes in Niger.

## §4 Invariants and assumptions

- Work at the supplied acquisition grain. Never infer separate contributions
  from a bill the country producer has already combined across visits.
- One positive finite pair contributes one observation. Its own value is
  in the median. Compare within the same period, item, unit, observed
  package size and visit. Share denominators include unassessable payments.
- The combined flag counts an observation once. Indicators have no effect
  on reported money, declared quantities, price inputs or derived values.
- A source price on the acquisition may itself be a ratio. Keep it and
  any associated derivation. Do not claim independent corroboration.

## §5 Reuse decision

Add a second opt-in diagnostic in food_audit.py and reuse the existing
quantity auditor's numerical helpers. No automatic warning, cache change
or treatment policy is needed.

## §6 Open questions

Where an item combines unlike products or an acquisition already combines
purchases, actual prices cannot be determined from influence alone.

### Phase 3 — verification

Pending synthetic controls, examples and sensitivity results.
