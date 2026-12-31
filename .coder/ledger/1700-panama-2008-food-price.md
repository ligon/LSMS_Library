# Prior-Art Ledger: GH #1700, Panama 2008 `food_acquired.Price`

Inherits `.coder/ledger/STANDING.md`. Search: ripgrep and git.

## 1. Task
Ruling (@ligon, 2026-12-31, #1700): where several 2008 purchases combine on one
key, `Price` is total paid divided by total quantity, labelled as derived. The
script averaged the lines' ratios instead.

## 2. Existing machinery

| piece | where | decision |
|---|---|---|
| wave script | `Panama/2008/_/food_acquired.py` | extend: price after the groupby, stamp the key |
| `Derivation` column and registry | `lsms_library/derivations.py`, `Columns > food_acquired` in `data_info.yml` | reuse; first `derivations.yml` for Panama |
| `min_count=1` sums (GH #905) | same script | reuse |
| donor classes for purchase-gap valuation | `transformations.PURCHASE_GAP_DONOR_CLASSES` | add the key as `own-evidence`, so it is not reported as unclassified |
| `food_prices` modes | `transformations.food_prices_from_acquired` | reuse, unchanged |

## 3. Conventions in force
- A derivation the index already shows (`u = 'Value'`) takes no key
  (`docs/guide/derivations.md`, "What is NOT labelled").
- A key names an operation, not a row shape, so a row from one line and a row
  from three carry the same key. `derivation_inputs` returns the lines.
- An additive collapse in the core leaves a summed `Price` blank (Q-2104 (c)).
  It does not run here: the wave script sums, and the ruling prices the sum.
- `999` in `s11a6a` is served as recorded (GH #2161).

## 4. Open
- 1997 and 2003 compute `Price` the same way, with no combined purchases, and
  carry no key.
- `other` quantities are doubled where two source boxes are ticked: 10 rows in
  1997, 16 in 2003, 5 in 2008 (GH #2274). See `CONTENTS.org`.
