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

## §7 Evidence and review points

Compared the five section 4 household forms, file metadata and original
answers. The 2015-16 form labels the two method questions 17b and 28b.
Their source variable names end in 17a and 28a. Later employer code 5
is an NGO. The five waves span two panels and change identifier fields. The
country notes record these details and per-job counts.

- 8,530 records, all with a matching roster entry. 8,430 positive wages,
  12 written zeros, 88 blanks. Five positive wages have no period and
  twelve more with a period lack a decoded employer. Employment as an
  employee follows the annual wage screen, employer or positive payment.
  Six records have coded job details alone and retain a blank status.
  The early occupation and industry codes preserve this evidence.
  No text fields are needed or served.
- Among the 4,592 records in the later pair, 4,591 have a positive payment
  and a period. The other answered Yes in 2018-19 with no further details.
  863 paid household and person keys occur in both rounds. Of the 939
  positive allowances, 482 cover another period than the last wage.
- The shared index includes v in the order callers already saw. A shared
  numeric Earnings declaration recast GhanaLSS float64 to nullable Float64
  in a trial. Country-specific declarations preserve all ten existing
  comparisons of default and requested country and pooled outputs,
  including dtypes and index order. The newly registered index also makes
  the null-key audit report 20 existing GhanaLSS jobs missing v, one in
  1987-88 and 19 in 1988-89. Strict reads raised NullReadError before and
  after, including each wave alone. The rows are retained by default.
- Pooling the three providers gives 59,813 jobs in either country order.
  Labor remains outside table conversion. Currency on the Ethiopian jobs
  identifies the original money. An explicit standalone conversion must
  name both payments as only Earnings appears elsewhere as a registered
  monetary column. See docs/guide/feature.md. Any future change to how
  job money is converted requires a separate decision.
- The country schema, mapping and wave resources change the input hashes
  of the 31 existing Ethiopian tables and 155 wave builds. The additional
  table and its five waves leave every other country and all 55 build
  and 38 framework import fingerprints unchanged.

## §8 Dating the explicit conversion

A replay of the guide on the two later rounds showed how much the date
source matters. The household module records no wage payment day.
The 2021-22 lookup draws on the farm holder's visit and 1,813 of 2,030
positive wages use a nominal 2021 date. Four use a date in 2014. The
country note records every FX factor used by the wage and allowance
answers. Supplying 2019 and 2022 reference dates in an example changes
the factors on four and 1,817 positive wages respectively. These are
analyst choices. Neither the automatic lookup nor any date is changed.

The synthetic conversion test now supplies an empty interview map and
refuses a real interview lookup. Its earlier form needlessly attempted
to load survey dates for invented keys.
