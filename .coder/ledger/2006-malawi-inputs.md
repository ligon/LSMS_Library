# Prior-art ledger for #2006, Malawi input purchases

Search used ripgrep and Git on development at `5d46293a5`. GitNexus was unavailable.

## §1 Task

Check 2016–17 agricultural Module F against the form published for the panel,
the release and `Country('Malawi').plot_inputs()`. Preserve the answers, public
rows, corrections and flags. Record what the dates can establish about the
conflicts between F04 and the subsequent quantities or payments.

## §2 Existing machinery

| Symbol | Source | Role | Decision |
|---|---|---|---|
| `_input_purchase_block` | `Malawi/_/malawi.py:5606` | Carries the reported answer and marks each purchase after No | Verify through the public table |
| `_correct_input_payments` | `Malawi/_/malawi.py:5828` | Corrects reviewed payments and suppresses repeated coupons | Keep both decisions |
| `_raw`, `TestReleased._rows` | `tests/test_malawi_input_payments.py:332,473` | Reads native codes and locates a served row by file, row and quantity field | Reuse |
| `test_every_recorded_purchase_is_one_row_and_as_recorded` | Same test class | Checks all retained rows against the release after approved corrections | Extend coverage of the disputed subset |

## §3 Definitions and conventions in force

See `STANDING.md` §3, `lsms_library/data_info.yml` under `plot_inputs`,
`Malawi/_/data_scheme.yml:527–542` and
`sweep-malawi-input-payments-20261224.md` §6 decisions 2–4, 10 and 11.
The earlier source check in `sweep-agw-docs-20261221.md` predates #2476.

## §4 Invariants and assumptions

- See `STANDING.md` §4 for data access. Release fields are read as codes.
- IHS4 agriculture pp. 21–26 and the IHPS 2016 Basic Information Document
  pp. 15–16 cover the same rainy-season module. F04 No goes to F37. The
  panel has three quantity fields and only two payment fields.
- Count positive payments separately from the presence of either quantity
  or payment, which includes recorded zeros. Preserve missing answers.
- Multiple times for one household in the panel metadata cannot establish
  which visit supplied a particular answer. No date selects or changes a value.

## §5 Reuse decision

Use the existing checks for per-row decoding, the panel crosswalk and unit
corrections. Add independent checks of the denominators, the flagged totals
before and after the two corrections, and the distribution by input and time.
The only changes are documentation and tests. No table or cache input changes.

## §6 Open questions

The published paper routing is known. The cause of the contradictions in
the released records remains open. Establishing the exact electronic routing
or any recoding would require further evidence from the survey producer.

### Phase 3 — verification

Pending the released-data checks.
