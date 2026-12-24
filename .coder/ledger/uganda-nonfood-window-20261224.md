# Uganda nonfood_expenditures: RecallWindow (2026-12-24)

- Reused: the `RecallWindow` column and its spelling `30 days`, as in Ethiopia, Nigeria and Togo. A column, not an index level: each label has one window in a round.
- Stamped in `uganda.nonfood_expenditures()`, which every wave script calls.
- Sources by round and the "[RECALL]" question: `Uganda/_/CONTENTS.org`, "RecallWindow is 30 days".
- Not changed: codes 506, 507 and 509 share the label `Total Health Expenditure`, so health is counted twice in 2018-19 and 2019-20 (same file).
- Second commit: seven `*_unlisted` columns of Senegal `plot_inputs` are now nullable booleans. `to_parquet` writes any mixed object column as text, so a True/False column that one round lacks must be nullable before the rounds are joined.
