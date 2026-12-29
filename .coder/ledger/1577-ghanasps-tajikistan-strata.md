# #1577 GhanaSPS and Tajikistan sample strata

Search used Git and ripgrep. Inherit sections 3 and 4 of [STANDING.md](STANDING.md).

## §1 Task

Record what `sample().strata` serves in all three GhanaSPS and four
Tajikistan waves. Preserve the data, weights, sample design and panel
metadata.

## §2 Existing machinery

- `lsms_library/sampling.py` defines `STRATA_HOLDS` and checks the
  source, locator and confidence in `_check_served_strata`. Its
  `SamplingRecord` carries column evidence without a design assertion.
  `tests/test_sampling.py` checks native source declarations and
  consistency with the derivations registry.
- The seven wave `_/data_info.yml` sample blocks are the binding paths.
  GhanaSPS uses the household key, consent and household information
  files. The 2009–10 formatter passes the already decoded `loc7`
  label to `local_tools.format_id`. No country or wave hook builds a
  stratum from multiple variables in either country.
- Tajikistan uses the household file in 1999, interview and expenditure
  files in 2003, and weights and poverty files in 2007 and 2009.
  Only the poverty subframes contribute `strata`. The 2009 source
  filename contains spaces and an ampersand.
- `Country.sampling`, `sampling.attach` and the Feature attribute
  carriers expose the records. Both `_/CONTENTS.org` files record the
  source checks and distinguish the column from the design statements.

## §3 Definitions

A geographic proxy may be a recorded locality and ecological zone
grouping. A native label comes from a producer stratum's own label
binding. An absent value means a checked sample with no supplied
stratum value. See the Feature guide, “Strata Is Not One Vocabulary”.

## §4 Invariants

No new strata vocabulary, construction, aliases, cluster identifiers or
independent sampling assertions. Keep all 27,975 sample rows, including
10,934 with missing strata. Preserve the recorded household region even
when a GhanaSPS cluster has more than one.

## §5 Reuse

Use two `_/sampling.yml` files and the existing column tags. Keep the
GhanaSPS formatter's behavior and correct its description. Measure the
fingerprint cost of touching a wave module separately from the evidence
in the sampling files.

## §6 Ruling

On 2026-12-28 the maintainer approved these seven records, extending
`geographic-proxy` to the seven GhanaSPS locality and ecological zone
labels and correcting the wave formatter comment. No open decision for
these waves.

## Verification

- Source declarations and `served_strata` records agree (§§2–4).
  Both later Tajikistan files have nine attached labels. GhanaSPS
  serves seven labels in 2009–10 and ten regions in 2017–18. The ten
  source files agree on membership with Country and Feature.
- The three absences (§3) cover 4,774, 2,000 and 4,160 rows. A search
  of 134 Stata dictionaries backed the checks of the served values.
- `test_column_metadata_leaves_design_and_panel_distinct` and
  `test_the_tag_agrees_with_the_served_strata` cover all seven waves.
  `test_strata_match_household_source_labels` checks the four populated
  ones by household, including the 215 GhanaSPS clusters with multiple
  recorded regions in 2017–18 (§4).
- No computation was added (§5). The only wave changes correct a
  formatter docstring and its matching comment in the GhanaSPS 2009–10
  declaration. Both files are inputs to that wave's cache hash.
