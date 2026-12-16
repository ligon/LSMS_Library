# Prior-art ledger for #2014 — Uganda purchase prices

Search used Git and ripgrep at `6836f7b03` including `c8d8f5253` and
`9dddd806b`. GitNexus was unavailable. Paths under Uganda refer to
`lsms_library/countries/Uganda`.

## §1 Task

Determine which split quotes belong in the purchased `Price` of the
2018–19 and 2019–20 UNPS food modules. Preserve native observations, all
quantities and expenditures, and farmgate and missing-price semantics.

## §2 Existing machinery

| Location | Role | Coverage |
|---|---|---|
| `2018-19/_/food_acquired.py:13–31` and `2019-20/_/food_acquired.py:10–28` | Rename CEB14a/b/c and CEB15 and call the shared country reader | Invariance tests check cached outputs. A direct split-quote test is needed. |
| `_/uganda.py:1127–1203` | `food_acquired` uses the direct market field where declared and a row median otherwise | `tests/test_962_unit_sentinel.py` exercises direct market and unit handling |
| `_/uganda.py:1206–1329` | `food_acquired_to_canonical` folds home and away values and quantities, separates sources, masks value-only prices and delegates duplicate handling | `test_sources_are_classified_separately_and_wide_prices_survive` in the same test file |
| `lsms_library/transformations.py:4232` | `food_prices_from_acquired` distinguishes reported prices and unit values | `tests/test_food_prices_units_kwarg.py` |
| `tests/test_uganda_invariance.py:82,297` | Exact hashes for both affected wave files and the country parquet | `tests/fixtures/uganda_baseline.json:790,913,1305` |

## §3 Definitions

Use `STANDING.md` §3 and the `food_acquired.Price` entry at
`lsms_library/data_info.yml:2073`, “Value per unit at the relevant point
of acquisition.” Uganda’s canonical source rules are in
`_/uganda.py:1242–1257`. The historical #845 account in
`_/CONTENTS.org:1343–1357` calls CEB14c an own-production price.
Check that interpretation against the released variable labels and
matched source ratios before including it in any source.

## §4 Invariants

Follow `STANDING.md` §4. The six earlier waves supply one `market`
column. Keep that column authoritative. Keep all split quote columns
available in the wide data, including the historical `market_own` alias
referenced by `_/kg_per_other_units.py:9`. Preserve `Value`, `Unknown`,
unit decoding, the #1990 decision boundary and household keys.
The #967/#1509 reference approvals in `_/CONTENTS.org` require separate
review of any measured digest changes.

## §5 Reuse

Narrow the inputs of the existing split median if source evidence
confirms the mismatch. Reuse its missing-value handling, the country
canonicalizer, the four price modes and the invariance fingerprint.
A new synthetic regression should distinguish a third quote from both
purchase fields and protect the direct-price route.

## §6 Open questions

Adopting new invariance hashes needs maintainer review. Any new
in-kind price exposure would require a separate decision.
