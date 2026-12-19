# #1045 Mali EAC-I month code integrality

## 1. Task

Reject fractional and non-finite crop month-of-year values instead of
inventing a calendar month or aborting the table. The declared domain is
whole months 1–12. Missing values use the existing nullable carrier.

## 2. Reuse

Only the two EAC-I scripts call the Mali shared `crop_production_finalize`
and only it calls `_month_num`. Keep this owner and codec, not the generic
Gregorian MONTH parser whose alias vocabulary includes English spellings.
Keep the French table, whitespace/case handling, known sentinels, stock
numeric text syntax and the 2017-18 source-local three-label projection.
See [STANDING.md](STANDING.md), [Kind 3 inventory](1045-calendar-inventory.org)
and [the own 2017-18 labels](1045-mali-eaci17-crop-month-labels.md).

## 3. Authority

Catalogs 2583 (2014-15) and 3409 (2017-18) identify, respectively,
`s1cq11b / s3aq07b` and `s11cq14b / s7fq12b`. The earlier bound source
trace records discrete 1–12 month codes and documented missing codes,
not fractions. The private 2017-18 alias change explicitly left invalid
number policy outside that task. This follow-on does not reinterpret any
released code. No known fractional meaning or country-note contradiction.
The harvest duration is separate, and EHCVM calendar months deliberately
remain structural null. This is not a native occurrence claim.

## 4. Preserve

Keep the existing nullable integer Wave representation and unchanged
canonical public normalization. Do not change country, scope, raw
operands, selection, grouping, units, quantity, prices, attachment,
tree-duration math, labels or missing rules. Admit no English names,
strict lever, warning, inferred dates or new registry entry.
Judge text integrality exactly after the existing numeric syntax gate.
Binary float can round literals such as `1.0000000000000001` onto 1.

## 5. Verification

Actual finalizer baseline on invented operands has previously served
April for 4.5 and December for `12.9` and raised on infinity. Verify on
the exact stacked parent too, compare both EAC-I finalizer outputs on
identical finite fixtures and exercise a separate non-finite arm.
Test full stock 2017-18 Stata script aliases and non-month controls.
No held input, incidence inference or cache reuse experiment.

## 6. Scope

A change in the country-level Python module is a registered build input
under existing conservative Mali hashing. This changes no framework
cache rule. Report the key reach and use a compatible grouped refresh.
