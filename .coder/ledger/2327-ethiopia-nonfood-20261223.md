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

## §6 Decided by the maintainer (2026-12-23)
1. An unanswered item has a row with an NA amount, and the column `Answer` gives the
   recorded answer. Not taken: no row; a row for every line asked.
2. The 57 households of 2011-12 with a whole list blank keep their NA rows.
3. The 31 amounts beside a screen that is not Yes are served; `Answer` marks them.
4. Of 35 recorded zeros, 31 are served as 0; 4 beside a No have no row.
5. The monthly window is `30 days` in every wave.
6. Labels are kept apart where the form names a different or wider item.
7. Amounts that look like missing-value codes (117 of 97, 98 or 99, and two more) are
   served as recorded.

### Phase 3 — verification
See the PR body for the measurements.
- `ethiopia_nonfood.nonfood_expenditures` — OK (anchored on §2, §3).
