# Prior-Art Ledger — sweep/ehcvm-payments-20261223 (issue 2214, remaining EHCVM countries)

Sue (EHCVM purchases owner).  Branch `sweep/ehcvm-payments-20261223` from `74adb7836` (PR #2394's
head, #2343), merged with GitHub development `179d73893` (#2371 is in it).  Coordinator order,
2026-12-23 (maintainer's order of the same day).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve `s16bq09c` as `plot_inputs.Value_purchased` in Togo, Côte d'Ivoire, Benin, Senegal and
Guinea-Bissau, 2018-19 and 2021-22, on #2371's terms (Niger ruling U11, PR #2260):

- as recorded, monetary, never masked with the quantity sentinels, never a reason to serve a row;
- a missing report stays distinct from a zero;
- a household payment is counted once (each applied s16b line is one served row);
- the purchase's quantity (`Quantity_purchased`) and unit (`Unit_purchased`) stay beside it.

Impute nothing.  Decide no value: all-nines, 9998-type codes, extreme payments and "no purchase"
lines with a value are served as recorded and listed (quantity, unit, price per unit), with
questions and counts for the coordinator.  Report purchase lines, lines with a payment, with a
quantity, with a unit and with all three, per country, wave and input.  Check whether GB 2021-22
can be fetched through `get_dataframe` / `get_data_file`.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| Niger s16b `Value_purchased` | `Niger/20{18-19,21-22}/_/plot_inputs.py` | U11: `pd.to_numeric(srcn['s16bq09c'])` beside the purchase | the model |
| Burkina / Mali s16b `Value_purchased` | `Burkina_Faso/_/s16b_2021.py`, `Burkina_Faso/2018-19/_/plot_inputs.py`, `Mali/_/s16b_header_adapter.py` | #2371 | the model |
| Togo / CIV / Benin / Senegal 2018-19, GB 2018-19 scripts | `<C>/<w>/_/plot_inputs.py` | self-contained, `_finish_plot_inputs` keep-list | extend: one column + keep-list |
| Togo / CIV / Benin 2021-22 scripts | `<C>/2021-22/_/plot_inputs.py` | GH #1697 template, one frame literal | extend: one column |
| Senegal 2021-22 adapter | `Senegal/_/s16b_2021.py` | lossless raw transport (keeps raw `s16bq09c`) + `AMOUNTS` aliases | extend: `s16bq09c -> Value_purchased` |
| `tests/test_gh2214_value_purchased.py` | tests | config + oracle for the U11 / #2371 cells | extend to the new cells (no `plot_id` level here) |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml` (`plot_inputs`, optional float, monetary; note:
  "NA where the survey records no payment, 0 where it records 0").  Not touched (coordinator,
  2026-12-23: four open PRs edit that file).
- Monetary: `currency._DEFAULT_MONETARY['plot_inputs']`.
- Missing-value codes: tier A generated, tier B in `countries/{C}/_/missing_codes.yml`.  Senegal
  2021-22 `s16bq09c` 9,999 is ALREADY tier B (ruling GH #2161, 2026-12-21: "decode every non-age
  candidate of the #1983 tier-B queue"), so those 16 cells reach `Value_purchased` as NA.  Not my
  decision; reported.
