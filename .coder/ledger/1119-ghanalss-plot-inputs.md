# GhanaLSS plot_inputs crop marker (GH #1119)

Search tier is Git and ripgrep per AGENTS.md §Code intelligence. Anchors
below refer to 60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee.

## §1 Scope

Implement the 2026-10-23 structural crop ruling for Section 9 Part D
Q43–44 in GLSS1 (1987-88) and GLSS2 (1988-89). The scripts already know
which rows these are. Change the value they put on `j` for these rows only.

## §2 Existing machinery

- GhanaLSS/_/CONTENTS.org, “Section 9” and “Part D Q43-44 is now wired”,
  and commit ca35289b5 supersede “STILL UNWIRED” in the earlier labor note.
  The scripts add an eighth file to the seven crop blocks. Section 9 has
  no plot roster. Even the crop-specific marketing costs use the farm plot.
- Both GhanaLSS/*/_/plot_inputs.py scripts, lines 87–131 and 156–182,
  separate crop decoding from the six fixed expense cells in Y09D3B.
  The `input` labels of the two branches are disjoint. Lines 184–220
  reduce within `(t, i, plot_id, input, j)`, with `input` before `j`.
- GhanaLSS/_/data_scheme.yml:429–461, country.py:_finalize_result,
  _join_v_from_sample and _relabel_j, feature.py:_harmonize_country_frame.
  tests/test_feature_canonical_index.py covers promotion of `u` and
  structural plot identity. tests/test_label_selection.py checks unmapped
  keys using a historical example. Neither runs the Ghana expense loop.
- transformations.py:seed_kg and nitrogen_kg consume input categories.
  crop_expenditures.py:supports requires a country rule file, absent here.
  See also the #1119 Ethiopia and Nigeria ledgers for branch provenance.

## §3 Definitions

Inherit STANDING.md §3 and CLAUDE.md §Canonical Schema. See
lsms_library/data_info.yml:373–388 and 494–498 for the separate structural
`j` and `plot_id` markers, unrecorded crop, recorded unmapped code and
Feature-only missing-level defaults.

## §4 Invariants

STANDING.md §4 applies. Preserve the Q44 positive-cell test, crop skip
and passthrough rules, code tables, grouping, duplicate costs and
mixed-unit handling. Preserve every plot label, order, multiplicity,
non-crop axis, measure, dtype, missing mask and attribute. Compare each
stage at its own grain, including panel ids, sample clusters, provenance
and Feature unit promotion. The 12-month recall has no expense month key.

## §5 Reuse

Reuse the two constructors, mappings, reducer, writer, sample join and
Feature assembly. Set the marker in the Q44 constructor. A blanket replace
on the plot label would also touch every crop. No new classifier, alias,
absent-code rule, registry edit or cache mechanism is needed.

## §6 Open questions

The marker migration preserves the current row set. A separate review of
the fourteen crop files found four omitted crop-specific records in each
wave with a dot in the crop field. Their costs total 10,750 and 3,500
old cedis respectively, including one explicit zero. Three also have
positive quantities and recognized units. These eight distinct keys need
separate accounting under the `unknown_crop` rule. The marker fixture
does not prescribe their exclusion.

## Phase 3 verification

- Both Q44 constructors are OK under §§2–5. Removing the module docstrings
  and restoring that single dictionary value in each syntax tree gives
  the exact original executable trees. The plot assignments, all crop
  blocks, reductions and writers are unchanged.
- The new two-wave tests are OK under §4. All four cases reject the
  original scripts and pass on the change, including a synthetic crop
  spelled like the old marker. The focused Feature, label, date, consumer
  and fingerprint selections gave 37 distinct passes and no skips.
- Under §4, an isolated synthetic rehearsal checked both native versions,
  the sample join, Country and singleton Feature, both wave subsets and
  fresh-process warm reads. This establishes no survey counts. Independent
  held-source verification remains with the authorized reader.
- Cache cost under §5 is one GhanaLSS re-warm. At this base, every one
  of 22 method fingerprints changed for the two early waves and at
  country level. The other five waves were unchanged. Wave._input_hash
  hashes all Python files in the wave build directory (country.py:2588–2618).
  These are fingerprint comparisons, including derived method names,
  and do not count existing parquets.
