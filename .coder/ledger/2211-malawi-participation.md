# Prior-Art Ledger — Malawi livestock and fishing screens (#2211)

Search used ripgrep and git at `5d46293a5`. GitNexus was unavailable.
Source paths in §2 are relative to `lsms_library/`, with `M` for `countries/Malawi`.

## §1 Task, restated

Document the Module X and R disagreement and the 2024-25 panel fishing
question. Retain the coverage of #2267 and #2428. The wave scripts, spine
and delivery tests for Malawi agree between v0.21.0 and this development base.

## §2 Existing machinery

| Symbol | Path and line | What it checks | Existing tests | Decision |
|---|---|---|---|---|
| `build_wave` | `M/2010-11/_/farm_participation.py:50`, `M/2013-14/_/farm_participation.py:39` | X and R, including skips and the IHS3 panel copy | `test_farm_participation_panel.py` | Reuse |
| `_crop_2024_covers`, `build_wave` | `M/_/malawi.py:3562`, `M/2024-25/_/farm_participation.py:58` | Bridge cover keys, compare both copies and retain the refresh once | `test_farm_participation.py` | Reuse |
| `disagreements`, `attach_attrs` | `farm_participation.py:495,527`, `feature.py:283` | Compare served answers for the same activity and period | `TestSpineAndAttrs`, `test_delivered[Malawi]` | Reuse |

## §3 Definitions and conventions in force

See `STANDING.md` §3, `CLAUDE.md` (Canonical Schema),
`lsms_library/data_info.yml:124,1474` and `M/_/data_scheme.yml:678`.
`SkunkWorks/farm_participation.org` §§4–5 distinguish routing, blank
answers and disagreements across instruments.

## §4 Invariants and assumptions

- Follow `STANDING.md` §4 for source reads and the `sample()` join. Verify
  that each household's `ag_r00` is constant across animal lines before counting.
- Apply rulings 4, 5, F1 and G1 in `SkunkWorks/farm_participation.org`.
  A household in both 2024-25 releases contributes one interview at visit 1.
- The name of `test_malawi_serves_the_livestock_gate_only_where_it_can_say_no`
  predates this correction. Its assertions cover wave selection and early
  routing. They place no restriction on later source values.

## §5 Reuse decision

Compare released values with `Country` and `Feature` using the existing
coverage and copy rules. Check `RaisedOrOwned` and `HeadCount` separately.
Neither supplies an ownership response or resolves a disagreement.

## §6 Open questions for the human

None for this scope. The 2026-12-27 decision retains Module X alone for
livestock from 2016-17 and the single released 2024-25 panel fishing field.
The files do not establish whether interviewers asked the later R question again.

### Phase 3 — verification

- **OK (§§2–4)**. The later X and R counts in `M/_/CONTENTS.org` and
  `SkunkWorks/farm_participation.org` §1.2 use 44,403 interviews. Checking
  the held files found 357 repeated R answers in the 2024-25 refresh.
  The single R No after X Yes repeats on all 16 animal lines in IHS4.
- **OK (§§3–4)**. The 2024-25 household form (p. 91) and agriculture and
  fisheries enumerator manual (p. 31) name X18. The released panel file has
  one fishing field. All 815 shared responses match across files.
- **OK (§4)**. `Wave._input_hash` (`country.py:2569`) reads every Python
  module in the wave directory. Editing the 2010-11 docstring alone would
  change all 30 Malawi country keys and 30 wave keys. The country notes
  supersede that statement. At `1ccc8353c`, all 601 country, 2,578 wave,
  56 transform and 38 import fingerprints match the base.
- **OK (§§2–5)**. Cold and warm Malawi participation reads at the base
  and `1ccc8353c` retain 484,793 rows. The pooled Malawi rows agree after
  index alignment. All 71,954 household-wave records match `sample()`.
  Released values match the early X and R answers by interview and all
  2,763 panel fishing answers. The focused participation and livestock
  tests passed (79 tests).
