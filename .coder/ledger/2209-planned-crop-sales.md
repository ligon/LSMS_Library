# Prior-Art Ledger -- 2209 planned_crop_sales (Burkina Faso, Mali, Niger)

**Search tier used:** ripgrep + git (GitNexus not used).
**Base:** `e73e1dfe1`.

## 1 Task, restated

Serve the EHCVM's planned sale from stock and the unit price the household expects, for the
three countries, both rounds. A forecast is never a flow, and its price shares no name with a
price received or a market price.

## 2 Existing machinery

| symbol | path | decision |
|---|---|---|
| `crop_disposition` | `lsms_library/crop_disposition.py` | not extended: its design note puts planned sales out of scope, and a plan is not a use. `native_units` reused |
| crop, unit, state and id decoders | `mali.py`, `niger.py`, Burkina's `mapping.py` and tables | reused by reference, unedited |
| `_raw_crop_frames` | Burkina 2021-22 `mapping.py` | reused (R34's panel-only read, crops by code) |
| `hh_crop_records` | `lsms_library/ehcvm.py` | refuses Niger's 212 near-copies; `one_record_per_crop` keeps one only where they say nothing here |
| YAML entry plus hook | Mali 2021-22 `crop_disposition` | same pattern; no Makefile is touched |
| Site Q | `lsms_library/quantity_audit.py` | not extended; see 5 |

## 3 Decisions (coordinator, 2026-12-24)

1. Burkina's expected price of 9999 is blank, `coded`.
2. Prices that look like totals are served as recorded, never divided, with no flag column.
3. Stock kept for sale with no forecast is its own response, `sale-purpose-no-forecast`.
4. A "no" has a blank quantity.
5. Burkina's 2021-22 cross-section is left out (R34).
6. The other five EHCVM countries are a follow-up.

## 4 Invariants

- One row per crop record that answered the stock question; unique on `(t, i, plot_id, crop)`.
- An amount appears on a `planned` row only.
- An answer no rule covers stops the build (`PlannedCropSalesError`).
- No other table changes.

## 5 Site Q on `Price_expected`, measured and not added

One entry in `_SCREENED_COLUMNS` is enough. It moves no cache hash and no other table changes.
Under `LSMS_QUANTITY_STRICT=1` Burkina Faso 2021-22 would newly raise. It names 2 of the
2,318 prices: Burkina Faso 2021-22 cotton per kilogram at 810,000 and 270,000 FCFA. It cannot see the
prices that look like totals: they sit below its threshold of 100 times the 90th percentile.
Its last rung pools units, and 291 prices would be judged there.

## 6 Tests

`tests/test_gh2209_planned_crop_sales.py`.

## 7 Measured

- Cold, base against the branch: 79 existing tables, 9,623,598 rows, equal in values, attrs and
  warnings. Only `planned_crop_sales` is new.
- Hashes moved: 82 country tables and 164 wave tables, all in the six edited waves; 0 elsewhere.
- An edit to `planned_crop_sales.py`, or to `crop_disposition.native_units`, moves the same six waves.
- The rules of `responses`, the amount codes and the repeats were each broken once and the tests
  caught them. Section 8 has what they did not catch.

## 8 After the review of PR #2401 (2026-12-24)

- **The 412 blanks.** The first text put them down to a skip on the form. That was wrong: Burkina
  Faso's 2018-19 form prints none, and 262 of them are there. Counted again in the raw files,
  they are every purpose-3 stock of Burkina Faso vague 2 (262), Mali vague 2 (72) and Niger
  vagues 1 and 2 (13, 65), and no purpose-2 stock. That the interview program passed over them is
  an inference.
- **Constants outside the build hash.** `EHCVM1`, `EHCVM2` and `FARM_LEVEL` were read by the hooks
  as attributes, and `YES_NO`, `PURPOSES` and `REASONS` were default arguments; the fingerprint sees
  neither. All six are now read by name in `planned_sales`. `TestBuildHash` edits every constant
  of the module and requires all six hooks to move. Only `RESPONSES` and `AMOUNT_RESPONSES` are
  exempt: no build reads them.
- **Refusals the tests did not hold:** a blank key, and keys or reads that do not line up. Both are
  tested now, and so is Niger 2021-22's own state table.
- **New refusals**, for answers no file holds today: a reason for not selling without a No, a planned
  quantity of zero or less, and an amount that is not a number.
- **Served without a word, by choice:** a plan with an amount and no unit. None occurs. The row shows
  a blank `u`, and any part of a forecast counts as a plan.
