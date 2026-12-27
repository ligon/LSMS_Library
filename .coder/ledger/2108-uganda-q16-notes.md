# Uganda Q16 notes for #2108

Search with git and ripgrep at 5d46293a5. This follow-up inherits
[the implementation ledger](2108-uganda-crop-disposition.md) and [§0](STANDING.md).

## §1 Task

Count reported Q16 losses above zero and at most one by UNPS wave and visit in
the existing public uses notes. Leave all answers as released.

## §2 Existing machinery

- `Uganda/_/uganda.py:4225` defines the shipped questions in `CROP_USES`.
  `_agsec5_paths` locates both files. Check the raw Q16 columns independently.
- `crop_disposition_uses.py:149–215` reads and attaches each wave's `note` from
  `Uganda/_/crop_disposition_uses.yml` in `country.py:6619`. The carrier at
  `feature.py:273` preserves it. See `tests/test_gh2264_crop_disposition_uses.py`.
- `tests/test_gh2108_uganda_crop_disposition.py::TestServed` already checks
  `Percent`, the 33 answers above 100 and the 28 coded seed answers.

## §3 Definitions

`SkunkWorks/crop_disposition.org:220–221` identifies both Q16 ranges.
`lsms_library/data_info.yml` and `Uganda/_/CONTENTS.org:10792` define
`use=lost`, `Response` and `Percent`. The visit letters identify the files.

## §4 Invariants

Per STANDING §4 and CLAUDE.md, keep observations, codes and missingness intact.
2018–19 visit A asks Q16 but its release omits it. The last two waves use
condition slots. In 2019–20 visit A, the additional 5A1 PART follow-ups
are outside the table under #647. The note describes the whole wave
even after a row selection.

## §5 Reuse

Extend the seven wave notes. Compare the counts with released AGSEC5A/B
answers and the served rows using the existing test fixture. No new reader,
screening rule, warning, field, transformation or build dependency.

## §6 Open questions

The numbers cannot establish whether a respondent intended a fraction.
The separate 2010–11 visit A Q15 code still needs direct documentary evidence.

### Phase 3 — verification

- `crop_disposition_uses.yml` and `CONTENTS.org` — OK (§§2–5).
  The seven notes retain the existing text. Country and Feature
  return the same counts. A one-wave read carries only its own note.
- `test_loss_notes_match_released_q16_and_served_percent` — OK (§§3–6).
  Independent reads of the fourteen files confirm thirteen visits
  with Q16, 250 values in (0, 1] and no Q16 column for 2018–19 visit A.
  All 121,283 ordinary answers match the served values by wave and visit.
  The 5A1 questions have 94 and 3 recorded responses, all zero. They
  remain separate per §4 and `SkunkWorks/crop_disposition.org:76–77`.
  All 33 answers above 100 and the 28 coded seed responses remain.
