# Prior-Art Ledger — #2275 Ethiopia employee pay

Base cfea9c0ae. Searched the repository, programs, declarations and ledgers
with git grep and ripgrep following AGENTS.md. GitNexus was unavailable.
See STANDING.md §0 for the common conventions.

## §1 Scope

Extend labor with section 4 annual wage jobs in the five Ethiopian
household interviews. Start with the last two interviews. Keep the
period of the last payment separate from the job's reference year,
usual work schedule and any allowances. Keep the original screen and
distinguish a written zero from a blank. Check job coverage against
the questionnaire and native answers. No annual wage estimate.

## §2 Prior art

| Existing implementation | Reuse and limits |
|---|---|
| GhanaLSS and Uganda labor in their country schemes | Person and job keys, Earnings, EarningsUnit, measured hours or weeks. Keep existing rates distinct from Ethiopian payments. |
| #2182 stage 2, ledger sweep-agw-uganda-earnings-rate-20261222 | Raw terms belong on the job. Household earnings and member estimates have another grain. |
| Ethiopia section 4, ethiopia.people_last7days_for_wave and the five roster declarations | Use the roster's wave-native IDs. The short-window screens are independent of annual employment. |
| Wave.column_mapping and Wave.grab_data | A single section 4 file per wave. YAML can select original numeric fields and apply a row reshape. |
| data_info.yml and feature._harmonize_country_frame | Common vocabulary, caller-facing levels including v, existing optional fields, currency retained as data. |
| currency.currency_for, conversion.convert and tests/test_monetary_columns.py | Label native Ethiopian amounts with the ISO code. The existing labor table has no registered conversion. |

## §3 Definitions in force

See STANDING.md §3, AGENTS.md on grain, derived numbers and missing
codes, and the labor entries in lsms_library/data_info.yml and the
country schemes. Ethiopia/_/CONTENTS.org records two successive panels,
the W2 and W3 ID change, hours of 98, blank work screens and the
eligibility age. Agriculture's planting and harvest visits do not
create additional household interviews in section 4. Each household
file supplies one t. Employer code 5 changes meaning in 2018-19.

## §4 Invariants and assumptions

See STANDING.md §4. A recorded job carries its own payment, its own
period and employer. An affirmative annual screen is evidence even
when further answers are blank. Keep contradictory answers visible.
A status assigned from a wage-only section must be identified as such.
Exclude separate annual totals for casual and public works. Preserve
the original rate and period on other countries' rows.

## §5 Decision and checks

Use the existing labor name and (t, i, pid, job) grain. Follow #2480
on native money, with the Currency column following the naming used
by consumption. Check both single-country behavior and mixed-country
results through Feature. Exercise the country and pooled caches,
annual job windows, blank and exceptional records, the two annual
payment periods, panel identifiers and each original survey unit.

## §6 Open questions

No global decision on converting job pay, owner income or the meaning
of coded answers in other countries is part of this change. Establish
the interpretation of the early Ethiopian entries from those forms
and published files first.
