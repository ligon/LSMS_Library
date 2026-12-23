# GH #2326: RecallWindow on Nigeria's nonfood_expenditures

**Search tier used:** ripgrep + git. No GitNexus index here.

Requested by Sue for AgWelfare, 2026-12-23. Base: development ae2415eb1.

## §3-§4 Definitions and invariants

- `RecallWindow` is canonical (`lsms_library/data_info.yml`, optional, str) and
  a column, as in Togo: `j` determines the window within a round.
- Reported amounts are never annualised in this table.
- Nigeria: `t` is the round; each wave folder holds two.

## §2, §5 Existing machinery and reuse

- Every nonfood file is one submodule with one amount question and its own
  item-code block. In every round each label has one code (raw CSV recount,
  independent of the wave scripts): 464,930 positive rows as recorded, 0 labels
  shared, 0 household-items reported twice. So `(t, j)` identifies the
  submodule, no served amount pools two windows, and no index or extra column
  is needed.
- The wave scripts' comments ("past month" for every s11 question after the
  first) were copied and wrong. They are removed.
- `Country._nigeria_w5_nonfood_answer` pins the digests of the four wave scripts
  and the compiler. Any edit to those files must move the pins.

## §6 Ruling: windows where the documents conflict

Maintainer, 2026-12-23: serve the questionnaire's window for both. 2018Q3 items
401-441 are 6 months; 2013Q1 items 401-430 are 6 months and 501-517 are 12. No
window is unknown now. "30 days" stays the wording for the monthly list.

Sources, quotes and pages are in Nigeria's `CONTENTS.org`, "Recall windows, by
round and submodule".

| round | items | rows | share of the round's rows / reported spending | says 6 or 12 months | dissents |
|---|---|---|---|---|---|
| 2018Q3 | 401-441 | 35,942 | 52% / 71% | questionnaire, variable labels, World Bank consumption script | manual p. 49: "12 months" and "PAST 6 MONTHS" |
| 2013Q1 | 401-430, 501-517 | 25,408 | 47% / 74% | questionnaire, manual, file labels | variable labels: "SINCE THE LAST INTERVIEW" |

The 2013Q1 labels stay a caveat in `CONTENTS.org`: read out as printed there,
those amounts would cover the time since the post-planting visit.

## §7 Measured

Base ae2415eb1 against f512b167d, cold, private data roots.

- `Expenditure`, keys and row counts equal: 464,929 rows, all waves, one-round
  requests, `Feature`, `market='Region'`, the wave object. The other 24 Nigeria
  tables are frame-equal.
- Raw recount: 464,929 served rows match on household, item, amount and window.
  The one raw row not served is the 999 naira that development decodes as
  missing (2010Q3, item Water).
- Merged with PR #2328 (b5dd306b0): 464,930 rows. The extra row is that one, with
  window 30 days; every other row is equal.
- Warm equals cold. The `make` backend serves the same rows and values, in another
  order, as it does on the base.
- The build stops on an item code or label that `nonfood_items.json` does not name.
  No released row has one.
- Hashes: 25 of 576 country tables and 250 of 2,415 wave tables move, all
  Nigeria. 0 build-transform and 0 framework-import fingerprints.

## §7 Merging with PR #2328

It rewrites the same four pinned digests in `country.py`. Keep both sides'
script edits, then recompute the digests. For #2328 at b5dd306b0 (4b115122a has
the same four scripts) the merged digests begin 89f6c9e6, d6ccbe5c, 9a4d12d0,
2590e5be; the compiler's, 5c8393d0, does not change.
