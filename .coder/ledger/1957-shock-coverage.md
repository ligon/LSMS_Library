# Household shock questions and coverage (GH #1957, item 9)

Git and ripgrep at `41b106c9f` (GitNexus unavailable). Inherits
[STANDING.md](STANDING.md).

## §1 Task

Check the two Ethiopian Section 9 write-ins, the Nigerian Wave 5
post-harvest action and reason questions, and the Liberian Section 17
loss of rows. Adjudicate Nigeria's 2023Q3 visit against its own household
form and the built table. Preserve all producers and served data.

## §2 Existing machinery

| Location under `lsms_library/` at base | Use and tests |
|---|---|
| `local_tools.py:2401`, `data_access.py:3349` | Read labelled and numeric releases with `get_dataframe` and resolve tracked documents with `get_data_file`. See `tests/test_gh1917_nigeria_shocks_occurrence.py` for source comparisons. |
| `countries/Ethiopia/_/ethiopia_shocks.py:94,134` | The hook counts nonblank evidence and drops the private fields. See `test_gh1917_ethiopia_shocks_occurrence.py`. |
| `countries/Nigeria/2023-24/_/data_info.yml:38`, `countries/Nigeria/_/nigeria_shocks.py:227`, `coping.py:260` | The PH pin, membership and read-time set are covered by `test_gh1917_nigeria_shocks_occurrence.py`. Check the unserved reason against the held release separately. |
| `countries/Liberia/2018-19/_/mapping.py:16`, `country.py:5795` | The hook selects Yes and masks product fillers. The finalizer removes empty rows. `test_gh1562_coping_build.py` covers the product semantics. |
| `coverage_matrix.py:211,300,1117,1250` | Load decisions, grade declared empty visits and upsert measured cells. See `test_coverage_matrix.py` and the private-copy regrade at `eeb45ecd6`. |

## §3 Definitions

Use `data_info.yml` under `shocks` and the
[December 13 ruling](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363).
A text answer naming a shock is distinct from a follow-up specifying its
consequences. The ordered coping slots and the set have separate rules.
Liberia reports forest products. See the respective countries'
`_/CONTENTS.org` entries for #1917 and #1562.

## §4 Invariants

Follow STANDING §4 and CLAUDE.md on data access and cache inputs. A
comment in a wave or country YAML can invalidate caches. Compare the parsed
declarations and the actual fingerprints (`country.py:2144,6083`).
Keep the household × shock keys distinct within each visit. Compare
selected source keys and payloads with the served frame. The global
all-null rule stays in place, as in [#1834](1834-unranked-shocks.md).

## §5 Reuse

Use the existing coverage workflow in `docs/guide/coverage.md`,
“Adjudicating a dropped cell”. Check the built source (D1), supported
modes (D2) and planting questionnaire (C4). Only a confirmed empty
planting visit warrants a decision. Use a cold Nigeria-only shocks
regrade against a private copy before publishing any refreshed rows.

## §6 Decisions

Liberia's treatment of contradictory follow-ups requires a separate
decision. Should `Experienced` survive for every Yes, and should the
table also include a No with a recorded follow-up? The possible evidence
includes one write-in consisting only of digits. This audit leaves
membership, product slots and the all-null rule unchanged.

### Phase 3 — verification

- **Ethiopia Section 9, OK (§2–4).** Both releases label `s9q04_os` as
  the other consequence. Its 22 and 24 answers coincide with the Q4
  Other code on ranked shocks. The event name has 43 and zero answers.
  The two wave comments and country notes now distinguish these fields.
- **Nigeria Section 12, OK (§2–5).** Reconciled 12,238 harvest rows with
  the source keys, year, effects, ordered Q5 answers and sets. All 1,849
  code 22 answers survive. The additional loss condition on Q6 explains
  its 1,124 answers. The planting household form and zero-row builds
  support the sole new decision in `absent_verdicts.csv`.
- **Coverage, OK (§5).** Ran `bench/matrix.py --countries Nigeria
  --features shocks --snapshot <copy> --no-html` before and after
  adjudication. Only 2023Q3 changed between builds. Relative to the
  tracked snapshot, both W5 visits and three earlier harvest rows
  changed. The other 2,763 rows are byte-identical.
- **Liberia Section 17, OK (§2, §4, §6).** The hook returns 3,522 rows.
  Finalization removes 2,164 with no products. Of the 1,358 left, 11
  record No on product use. The country notes and both YAML comments
  now distinguish the recorded products, screen and follow-ups.
- **Inputs and results at `57b70f4ee`, OK (§4).** All four edited YAML files parse
  identically to base. For these edits alone, Ethiopia's 25 country
  and 50 wave hashes change, Liberia's 10 country and 10 wave hashes
  change, and Nigeria's hashes stay fixed. Build-transform fingerprints
  stay fixed. Cold and warm Country reads agree with each singleton
  Feature on keys and values in all three countries. The sorted Country
  frame digests match base. The same 80 focused checks passed on both
  trees.

### Independent review of the instrument descriptions

The Ethiopian W5 manual gives a count of 20 events. The household
workbook names event 116, absent from the release's 19 labels.
Liberia's printed list contains five events
with no matching release name and repeats a code. Record the differences
in each country's `CONTENTS.org`. Preserve all release codes and
existing event membership. The Nigeria W5 YAML comment now records the
Q2 decision. The shared column notes distinguish the Liberian S17_1
severe-impact question from an occurrence screen. Its product slots
alone cannot establish use.

With `ab29d17e2` included, five country YAML files have comment edits.
All five parse identically to base. Holding the framework fixed and
changing just these countries' configs relative to `f9505a222` moves
60 of 60 country hashes and 110 of 405 logical wave hashes. Nigeria
now contributes 25 country and 50 wave hashes because 2023Q3 and
2024Q1 share the W5 folder. Ethiopia and Liberia retain the counts
above. None of the 28 build-transform fingerprints in this comparison
move. The shared Make edits have a separate, corpus-wide cost.
