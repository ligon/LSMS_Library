# GH #1950 — Questionnaire evidence for 15 food recall records

Base `6477b9cd0d` includes the [#2036 citation review](2036-food-recall-citations.md).
Search used git history and ripgrep. No GitNexus index was present.

## §1 Task

Promote eight Nigeria GHS visits, six Tanzania NPS rounds and Burkina Faso
EMC 2014 from `config-comment` to `questionnaire`. The maintainer approved
“upgrade all 15 and document the first-visit limit”. Keep every recorded
period, ask count, exposure, item count and within-wave distinction.

## §2 Existing machinery

| Source | Reuse |
|---|---|
| [food_recall.csv](../coverage/food_recall.csv) and [its guide](../coverage/food_recall.org) | Edit the evidence base and its live counts. |
| `scripts/promote_recall_records.py`, `validate`, `basis_counts`, `generate` | Regenerate all packaged headers and records. `tests/test_recall_record.py::TestPromotion` compares the result. |
| `lsms_library/recall.py`, `RecallRecord.exposure_days` and `unavailable_reason`, `lsms_library/recall_table.py`, `recall` | Compare every public record and both flow exposures. See `tests/test_recall_period.py` and the #851 ledgers. |
| `tests/test_gh2036_food_recall_citations.py`, `_check_references` and `_check_forms` | Keep the country and wave, visit, UPQ panel, alternate list and secondary citation checks. |
| `lsms_library/data_access.py`, `get_data_file` | Reuse the verified questionnaire readings. A document registration alone does not establish a quotation. |

## §3 Definitions

Inherit [STANDING.md](STANDING.md) §§3–4, the food conventions in
`CLAUDE.md` and `lsms_library/data_info.yml`, and [the #851 period
ledger](851-period-api-current-port.md). A stated window can vary by
acquisition source. The CSV's `n_visits` counts food asks. A varying
record omits the single duration and ask count in the public API.

## §4 Invariants from the country notes

- Nigeria, “food_acquired acquisition sources” and #881. W1 and W2 use
  different source question numbers. W4 Q6–7 cover seven days, Q8 screens
  purchases over 30 days and Q9–10 refer to the latest purchase. Keep
  `by-s`. The original issue predates the two W5 records in #2000.
- Tanzania, “Section J reported food-price / own-consumption-value
  capability” and #1972. UPQ p. 87 supplies the common question. Cite
  each reconstructed round panel separately. Keep both J1 and J1A in Y5.
  The UPHI fan-out in WAITING #114 makes no extra food ask.
- Burkina Faso, “printed EMC forms and retained food files differ” (#1148).
  Only the first questionnaire is held locally. Links to forms 2–4 in
  the country notes do not establish released quantities. Four independent
  seven-day expenditure asks and one quantity ask survive.

## §5 Reuse decision

Use direct questionnaire clauses and question locators with the existing
secondary references where they identify the round or explain coverage.
Use the existing promoter, public inventory and citation checks. No
changes to the period calculation, survey extraction, or #881 ruling.

## §6 Open questions

No period discrepancy emerged in the reviewed forms. The EMC screen
does not measure household completion of later passages. The residual
six maintainer assertions and nine unstated windows lie outside this review.

## Verification

The registered instruments were read through `get_data_file`. The earlier
Tanzania R3 form is separately identified in its country notes. The
recovered Nigeria W2 and Tanzania UPQ pages interleave adjacent columns.
Checking Q2 against the neighbouring questions recovered the seven-day
wording in each. The SDD Q2 on p. 53 repeats on p. 54. Y5 Q2 is identical
on pp. 34 and 39. For Nigeria W4 the quotation includes each visit's own
Q9 wording. The question locators are in the CSV.

The release distinction in #1148 contradicted the old `recall.py` phrase
“only the first fields the quantity grid”. The later printed questionnaires
include quantities, but only passage 1 supplies them in the released files.
The revised comments and docstrings describe the released coverage.

| Basis | At `6477b9cd0d` | At `27808fd343` |
|---|---:|---:|
| Questionnaire | 42 | 57 |
| Variable label | 4 | 4 |
| Maintainer assertion | 21 | 6 |
| No stated window | 9 | 9 |

- Fifteen records gained a questionnaire clause, grade and citation.
  Six Tanzania notes dropped the former “informal aside” qualification.
  The other 861 fields in the CSV are byte-identical to #2036.
- All 76 public records agree on exposure, period eligibility, item and
  ask counts, ask count source and variation. Of 67 stated windows, 62
  permit conversion. All nine unstated records are unchanged.
- The promoter reproduces all 20 packaged files. Seventeen changed only
  in the generated header. The 146 remaining file references resolve,
  including the UPQ panel anchors. The six former Tanzania references to
  the purchases-only passage in `demands.org` were superseded by Q2.
- The original #2036, recall record and period tests plus
  `test_gh1950_food_recall_questionnaires.py` passed (285 tests).
  The 640 country hashes, 2,767 wave cells, 60 build transform and
  38 country import fingerprints all matched the #2036 baseline.
