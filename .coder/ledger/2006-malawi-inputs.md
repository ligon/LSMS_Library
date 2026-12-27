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

- **OK (§§2–4)**. `test_2016_payments_after_no_before_and_after_corrections`
  locates all 1,558 flagged F rows. Of 1,222 positive raw panel F19 amounts
  after No, 1,220 remain positive. Two totalling MWK 11,500 count on Module E
  alone. All 31 positive F29 amounts remain, as do all 262 positive
  cross-section F10 amounts, one of which changes from 42 to 42,000.
- **OK (§4)**. `test_2016_panel_purchase_gate_by_input_and_visit` checks
  uniqueness at household and input, the contrast with organic fertilizer
  and the 1,149 matches to both cover dates. No selection by visit.
- **OK (§4)**. `test_2016_cross_section_gate_by_module_f_date` checks all
  8,204 dated F04 answers outside organic fertilizer. The two directions
  of disagreement disappear in the final 4,563 answers.
- **OK (§§1, 3)**. Both official 2016 agriculture forms (catalogue 3819,
  document 49069 and catalogue 2939, document 48104) have the held
  questionnaire's MD5, `15107f083eac4477bd4d25fc0e33fc2b`. The public notes
  now distinguish those instructions from what the releases contain.
- **OK (§5)**. Both payment test files passed together on `72fea6fe1`
  (76 passed, no skips). See the joint verification in
  `2006-burkina-faso-inputs.md`.
