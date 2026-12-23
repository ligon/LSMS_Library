# Prior-Art Ledger — issue 2327, Ethiopia nonfood_expenditures

**Search tier used:** ripgrep + git (GitNexus not available on this node)

## §1 Task, restated
Declare the existing table `nonfood_expenditures` for Ethiopia, all five waves, on the
YAML path: Birr as recorded, item labels backed by the forms, the instrument's window in
`RecallWindow`, nothing annualised.

## §2 Existing machinery
| symbol | where | what it does | decision |
|---|---|---|---|
| schema of the table | `lsms_library/data_info.yml`, `nonfood_expenditures` | `(t, v, i, j)`, `Expenditure`, optional `RecallWindow` | reuse |
| contract test | `tests/test_nonfood_expenditures_schema.py` | finds declarers itself | extend: totals, recorded zeros |
| Togo wave scripts | `Togo/*/_/nonfood_expenditures.py` | mixed windows, window as a column | same shape |
| `shocks` hook | `Ethiopia/_/ethiopia_shocks.py` | an answer asked only after Yes makes a row | same rule for 31 lines |
| `ethiopia.nonfood_expenditures()` | `Ethiopia/_/ethiopia.py` | wide helper reading a file that does not exist; no caller | removed: the hook has its name |

## §3 Definitions in force
- Sparsity: an item not bought has no row (`data_info.yml`).
- Missing codes: `docs/guide/missing-codes.md`. No new entry.

## §4 Invariants
- A block with two files reads a misnamed variable as blank (`grab_data`, `missing_ok`);
  the hook refuses a list with no Yes or no amount.
- Item numbers repeat across lists and change meaning by wave.

## §5 Decision
New: one hook module. Everything else is reused.

## §6 Open for the maintainer
1. An unanswered item: A, a row with NA (built); B, no row; C, a row for every line and a
   new column for the answer; D, A's rows and a new column for the answer.
2. The 57 households of 2011-12 with a whole list blank: NA rows (built), or no rows.
3. 31 amounts beside a screen that is not Yes: served (built), or withheld.
4. 35 recorded zeros: 31 served as 0 (built), 4 beside a No with no row.
5. `1 month` and `30 days` as the forms word them (built), or one token.
6. Labels kept apart where the form changed the item (built), or merged.

### Phase 3 — verification
See the PR body for the measurements.
- `ethiopia_nonfood.nonfood_expenditures` — OK (anchored on §2, §3).
