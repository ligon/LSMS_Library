# Prior-art ledger for #2014 — Uganda purchase prices

Search used Git and ripgrep at `6836f7b03`, including `c8d8f5253` and
`9dddd806b`, and again at `110319658`. GitNexus was unavailable.
Uganda paths refer to `lsms_library/countries/Uganda`.

## §1 Task

Determine which split quotes belong in the purchased `Price` of the
2018–19 and 2019–20 UNPS food modules. Preserve native observations, all
quantities and expenditures, and farmgate and missing-price semantics.

## §2 Existing machinery

| Location | Role | Coverage |
|---|---|---|
| `2018-19/_/food_acquired.py:13–31` and `2019-20/_/food_acquired.py:10–28` | Rename CEB14a/b/c and CEB15 and call the shared country reader | `tests/test_uganda_food_purchase_quotes.py:35` runs both scripts on synthetic inputs |
| `_/uganda.py:1127–1206` | `food_acquired` uses the direct market field where declared and a row median otherwise | Direct price control at `tests/test_uganda_food_purchase_quotes.py:60` |
| `_/uganda.py:1209–1332` | `food_acquired_to_canonical` folds home and away values and quantities, separates sources, masks value-only prices and delegates duplicate handling | `test_sources_are_classified_separately_and_wide_prices_survive` in `tests/test_962_unit_sentinel.py` |
| `lsms_library/transformations.py:4232` | `food_prices_from_acquired` distinguishes reported prices and unit values | `tests/test_food_prices_units_kwarg.py` |
| `tests/test_uganda_invariance.py:82,297` | Exact hashes for both affected wave files and the country parquet | `tests/fixtures/uganda_baseline.json:790,913,1305` |

## §3 Definitions

Use `STANDING.md` §3 and the `food_acquired.Price` entry at
`lsms_library/data_info.yml:2073`, “Value per unit at the relevant point
of acquisition.” Uganda’s canonical source rules are in
`_/uganda.py:1245–1260`. The #845 account in
`6836f7b03:lsms_library/countries/Uganda/_/CONTENTS.org:1343–1357`
called CEB14c an own-production price. The labels and matching source
ratios in `_/CONTENTS.org:1355–1366` associate it with in-kind receipts.
The production field is CEB15.

## §4 Invariants

Follow `STANDING.md` §4. The six earlier waves supply one `market`
column. Keep that column authoritative. Keep all split quote columns
available in the wide data, including the historical `market_own` alias
referenced by `_/kg_per_other_units.py:9`. Preserve `Value`, `Unknown`,
unit decoding, the #1990 decision boundary and household keys.
The #967/#1509 decisions in `_/CONTENTS.org` concern the nutrition
baseline. The three food acquisition references for the price correction
are measured separately under `tests/test_uganda_invariance.py` using
`tests/generate_baseline.py`, following the approach of `e15aff9cf`.

## §5 Reuse and verification

**OK (anchored on §2 and §3).** Searching the split field names and
median operations found only the existing reader. It now selects
`market_home` and `market_away` by name at `_/uganda.py:1155–1159` and
reuses the median’s missing-value handling. Source tests cover home,
away, both and neither, alongside different gift and farmgate quotes.

**OK (anchored on §4).** Cold and warm comparisons over all eight waves
confine the changes to purchased `Price` and its two quote modes in
2018–19 and 2019–20. Missing price positions, quantity, expenditure,
kilogram factors and both unit value modes match the parent.
Only the content hashes of those two wave files and the country
`food_acquired` file differ among the ten protected outputs inspected.

## §6 Open questions

The linked price change is independent of #1990. Any new in-kind
price exposure would require a separate decision.

## Verification of the three changed content hashes before #1990

Cold builds from the same source files reproduced all 53 registered
outputs on the parent. On the corrected code, the 2018–19 and 2019–20
wave files and the country food acquisition file each differ only in
the content hash. All three new hashes agree exactly between SkylakeX
and Haswell, with BLAS pinned to one thread. The second comparison
covers the eight wave food files and four country files (food, sample,
food composition and nutrition). Each processor retains its existing
nutrition hash. No shape, dtype, column, index or nutrition pin moves.

The comparison across all eight waves includes 355,571 acquisitions.
Exactly 32 purchase prices change, 17 in 2018–19 and 15 in 2019–20.
Home and away purchase reports determine these prices. Nine changes
exceed 25% of the corrected purchase quote. The tests for the source fields and the invariance
reference update are separate commits for independent review.

## Purchase quotes after restoring the #1990 units

A second comparison used all 69,962 purchase records in the last
two rounds, including three without a payment. Home and away
quantities, amounts and purchase quotes agree with the source fields,
including missing values. Excluding the in-kind sale quote changes 17
purchase prices in 2018–19 and 16 in 2019–20. The extra case has
`CEB03C` 999. It contributes a reported price in its original unit,
with no kilogram price. The count of corrected kilogram quotes stays
at 32. Of the 33 native price changes, nine exceed 25% of the corrected
quote and 14 exceed 25% of the former quote.
