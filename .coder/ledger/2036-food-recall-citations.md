# Prior-Art Ledger — GH #2036 food recall citations

Base `60ea6d443`. Search used git history and ripgrep. The shared ledger
skill and GitNexus were unavailable. This follows the repository template
and inherits [STANDING.md](STANDING.md).

## §1 Task

Check every evidence cell in [food_recall.csv](../coverage/food_recall.csv).
Repair references for the recorded country, survey round and question.
Keep all other fields fixed, including evidence grades. Document review for
the 15 cells in #1950 is separate.

## §2 Existing machinery

| Source | Role | Decision |
|---|---|---|
| `scripts/promote_recall_records.py` · `validate`, `generate` | Checks internal consistency and writes packaged records | Reuse |
| `tests/test_recall_record.py` · `TestHonesty`, `TestPromotion`, `TestCoverage` | Requires citations for stated windows and compares generated files with the checkout | Reuse |
| `lsms_library/recall.py` · `RecallRecord`, `TABLES_WITH_RECORD` and `recall_table.py` | Carries evidence on the food tables and in the public inventory | Preserve |
| `lsms_library/countries/*/_/CONTENTS.org`, wave scripts, `Documentation/` sidecars, `slurm_logs/2026-09-11_ghanalss_visit_dates/` | Local quotations, section and question numbers, visit schedules and exact document paths | Cite |

## §3 Definitions

See `STANDING.md` §3, `CLAUDE.md` under Derived Tables,
`lsms_library/data_info.yml` under food_acquired and
[food_recall.org](../coverage/food_recall.org) under Columns.
[The period ledger](851-period-api-current-port.md) §§3–4 and
[the attachment ledger](851-recall-record-food-tables-20261224.md)
define the scope of the record. Counts in older narrative snapshots predate
Niger ECVMA (#1997) and Nigeria W5 (#2000).

## §4 Invariants

- Apply `STANDING.md` §4. Inspect text and sidecars only. A document name
  can be checked offline. It cannot certify the text on a page.
- Distinguish Nigeria W4's last purchase from seven-day consumption, Ethiopia
  5A from 6A, and the four Tanzania UPQ round panels from the union panel.
  The 2020–21 citation must include J1A as well as J1.
- Preserve four EMC expenditure asks and one released quantity ask (#1148),
  two pooled EACI asks (#1999) and Ghana's distinction between interviewer
  visits and food asks. See the respective country notes.

## §5 Reuse decision

Use the existing promoter and generator comparison. Add a source-only test
for paths, sidecar targets and distinctive anchors. Neither validation nor
generated-file equality checks that a citation still resolves to its subject.
Preserve original quoting outside edited evidence cells.

## §6 Open questions

No period or grade ruling is needed here. Leave conflicting manual
instructions and any questionnaire-grade decisions to a separate review.
