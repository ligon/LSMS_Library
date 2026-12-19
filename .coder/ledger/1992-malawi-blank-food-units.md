# Prior-Art Ledger — Malawi IHPS 2013–14 blank food units (#1992)

2026-12-16 · base `ade1c0a45` · git and ripgrep search tier. Inherits [STANDING.md](STANDING.md).

## §1 Task

Preserve food acquisitions with no recorded source unit through the last 2013–14 group in Malawi. Reconcile G05 at the Wave, Country and Feature levels while retaining native quantities and all other waves.

## §2 Existing machinery

| Location under `lsms_library/` | Existing behavior and checks | Decision |
|---|---|---|
| `countries/Malawi/2013-14/_/food_acquired.py:59,85–112` | Blanks become missing. Code 23 and off-list codes get separate treatment. A final sum merges duplicate labels. See `test_gh1042_missing_unit_spellings.py`. | Extend the existing fallback for blank unit codes. Keep null keys through the final grouping. |
| `countries/Malawi/_/malawi.py:720–784` | Melt G04/G05, G06 and G07, then harmonize food names. | Reuse unchanged. |
| `build_transforms.py:144–216` | Filter to positive quantity or expense and group with `dropna=False`, `sum(min_count=1)`. See `test_gh905_vectorised_min_count_sum.py`. | Reuse this policy after harmonization. |
| `country.py:11124`, `transformations.py:3893,4070,4218,4778` | Runtime derivations and the missing-unit gate. See `test_962_unit_sentinel.py`. | Reuse the existing derivations and check both physical price modes. |

## §3 Definitions

Use `STANDING.md` §3, `CLAUDE.md` “Derived Tables”, `data_info.yml:107,252` and Malawi `_/data_scheme.yml:125–136`. The wave key is `(t, i, j, u, s)`. Malawi `_/CONTENTS.org:5306–5320,7287–7317` describes the panel-only wave and G05 “How much did you spend?” in MWK. G06/G07 carry quantities only.

## §4 Invariants

Follow `STANDING.md` §4 for IO, cache, panel ID conversion and the sample join. Per `data_info.yml:62–85`, “A survey that records an amount and no unit must put `Unknown` on `u`, NOT a null.” Use `transformations.U_UNKNOWN` like the existing code-23 and unprinted-code paths (#1042). Verify the blank-code subset separately from those pre-existing rows. A missing unit cannot identify a kilogram conversion or unit price. Preserve positive cash when quantity is zero or absent, all-missing sums as missing, and duplicate reduction at the canonical key after item renaming.

## §5 Reuse decision

Resolve a missing source unit before constructing the index. Apply the existing null-safe sum at the last grouping. The standard country melt already filters by quantity or expenditure, retains blank units and preserves all-missing measures. Do not modify shared inference, fill quantities from spending, invent unit spellings or touch other waves. Exercise the wave script with synthetic G and cover tables to cover the step after the shared reducer.

## §6 Open questions

None for the loader. Compare the optional valuation routes separately because #1984 concerns donor and recipient eligibility across countries. The historical #828 count of non-purchases in `CONTENTS.org` describes the earlier served frame.
