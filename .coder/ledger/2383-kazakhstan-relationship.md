# Prior-Art Ledger — Kazakhstan 1996: relationship from question 9 (issue 2383)

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task
Serve `household_roster`'s `Relationship` from the answers to question 9, not from the recode `relhead`. No other column, row or table may change.

## §2 Existing machinery
| symbol | where | use |
|---|---|---|
| `dfs:` with `merge_on`, `merge_how: left`, `drop` | `Wave.grab_data`, `Wave._merge_subframes` | reused: joins `KZ96REL.dta` and `KZ96INF_PUF.dta` on `respond` |
| a function named for the variable, given several columns | `Wave.column_mapping`, `df_data_grabber` | reused: `Relationship` in the wave's `mapping.py` |
| `kinship.yml` | `lsms_library/categorical_mapping/` | unchanged: every label was already a key |

## §3 Decisions
- Joined on `respond`, not `(rn, personnr)`: household 805 has three lines twice, in both files.
- Step-parents and stepchildren are served as answered. The stepchildren are confirmed by `stdad` / `stmom`; 9 of the 10 step-parents look reversed.
- Reversed-looking answers are served as recorded (ruled with the issue) and counted in `Kazakhstan/_/CONTENTS.org`.
- An answer outside the printed list raises. The one -4 is missing.

## §4 Left alone
`subjective_well_being.py` finds the head with `relhead == 1`, which is right for all 1,996 households.
