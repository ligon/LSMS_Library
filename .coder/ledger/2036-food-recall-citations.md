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
| Country `_/CONTENTS.org`, wave scripts, `Documentation/` and data sidecars, `slurm_logs/2026-09-11_ghanalss_visit_dates/` | Local quotations, question numbers, schedules and registered targets | Cite |
| Tanzania, deletion in `80a47c0f7ba693468327b13047a5ea65c5cace2e` | The comment is the source of “at home during the last week”. The live `_/demands.org` § Prices describes purchases only. | Cite the deletion as history |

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

No period or grade ruling is needed here. Review the first GLSS4 spending
interval separately. The 1998–99 transcript under “Visit protocol” quotes
the manual's six-day instruction and the supervisor's since-last-visit rule.
The frozen Ethiopia W4–5 notes still say 5A. The instruments use 6A.

### Phase 3 — verification

- CSV `evidence` and generated `Recall.*.evidence` — OK (§§1–4).
  All 76 keys retain their other fields and both column exposures. Promotion
  reproduces all 20 packaged files. The 15 records in #1950 remain at
  `config-comment`.
- `_check_text`, `_check_forms`, `_check_references` and `folder_maps` in
  `tests/test_gh2036_food_recall_citations.py` — OK (§§2, 4–5).
  Resolve each file and quotation in context. Reuse the multi-round folder
  maps and read only the registered output name for a provider file.
- `test_recall_citations_resolve`, `test_existing_wrong_target`,
  `test_existing_heading_and_quote_in_the_wrong_section` and
  `test_bad_secondary_reference_fails` — OK (§5). The tests cover each
  record, missing paths and wrong targets that still exist. They complement
  the existing promotion and honesty checks.
