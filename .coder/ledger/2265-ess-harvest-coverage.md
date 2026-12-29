# Ethiopia section 9 coverage and section 11 sales, #2265

Search tier used — repository search, the held questionnaires and manual,
and comparisons of the source sections with Country results.

## §1 Task

Find out whether the W1 section 9 build removes harvests for which the
holder answers No to the section 11 sale question. Also record the
evidence on community weight units for #2632 and #2652 in the survey notes.

## §2 Existing machinery

- The section 11 builder in `_/ethiopia_crop_disposition.py` keeps the
  holder and original crop code in `production_obs`. Use the sale question
  and its response status. A zero on its own cannot identify the answer.
- `tests/test_crop_disposition.py` has an Ethiopia fixture and `_eth_cp`.
  Preserve the farm rows when looking for an existing production match.
- `tests/test_ethiopia_crop_production_observations.py` checks positive and
  zero quantities. Also match the complete W1 section 9 keys including
  blank harvests and check the source separately for the absent codes.
- Reuse `local_tools.id_walk` exactly once on original household identifiers.

## §3 Definitions

See STANDING.md §3, CLAUDE.md on grain, `lsms_library/data_info.yml`,
the country notes on #1457, #1570 and #1959 and the section 11 analysis in
`sweep-crop-disposition-20261221.md`. W1 section 9 Q12 refers to the last
completed season. Section 11 includes a sale in the current season and
storage at the time of interview. See the survey notes for page references.

## §4 Invariants

STANDING.md §4 applies. Keep holder, household, field and code distinct.
A field in section 12 and a farm sale are separate sources. A section 12
sale attached to an existing section 9 row does not erase that row. A
planting record cannot prove a harvest. Retain blank amounts and codes.

## §5 Decision

The W1 source accounts for all 7,746 coded section 9 rows. No original
section 9 key supports adding any of the 3,321 coded missing matches.
Keep the reported tables intact. Document the different periods and
the five lines without a crop code. Record the price checks without
changing prices. The optional diagnostic is separate.

## §6 Open questions

The questions do not establish the reason for each difference. No
correction to a harvest, a sale or a price follows from this comparison.
