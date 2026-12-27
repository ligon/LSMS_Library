# Nigeria planting roster answers (GH #2252)

Git and ripgrep on development 5d46293a5. GitNexus unavailable.

## §1 Task

Carry the reported seed-use answer on retained seed lines in Nigeria's
`plot_inputs` through Country and Feature for 2010Q3, 2012Q3 and 2015Q3.

## §2 Existing machinery

Under `lsms_library/countries/Nigeria/_/`, the only production caller of
`nigeria.py:1982 seed_rows_for_wave` and `:2519 assemble_plot_inputs` is
`plot_inputs.py` (five calls to each). The first three already pass
`s11eq3`, verified by `tests/test_gh2273_nigeria_seed_purchased.py`.
The constructor also handles purchase channels, named trees without a
crop code (#2374) and line IDs (#2351), covered by the corresponding
Nigeria tests. Assembly tests payload before assigning an unknown unit
(`tests/test_gh1118_nigeria_retained_units.py`). The seed and nitrogen
transforms in `lsms_library/transformations.py:9203,9291,9508` already read
`Applied` on unused lines (`tests/test_partial_input_plots.py`).

## §3 Definitions

`STANDING.md` §3, `CLAUDE.md` “Canonical Schema” and
`lsms_library/data_info.yml:244–265` distinguish a group question from
an ordinary line with a use answer. See Nigeria `CONTENTS.org` #2351
for `input_obs` and #2273 for the distinct purchase question and
“seed used, amount unknown”. Q3 means 1 Yes, 2 No on that line. The
question refers to the plot but its answers can differ even for one
harmonized crop on that plot. No plot-level use question in W4–5.

## §4 Invariants

Inherit `STANDING.md` §4. Preserve the existing eligibility test, including
39 affirmative exceptions and 900 retained No answers. Exclude the
1,721 otherwise empty No lines. Preserve blanks even beside quantities.
All pre-existing columns, keys, purchase answers, provenance, seed and
nitrogen totals remain unchanged. The shared country module and scheme
invalidate Nigeria's caches.

## §5 Reuse

Extend the private seed marker to preserve missing answers, expose it
as nullable `Applied` only after eligibility, and declare the optional
column. Reuse #2351 identity, #1118 payload and G11 omission logic. The
answer is reported and needs no derivation. Leave other inputs and the
last two rounds blank.

## §6 Decision

Maintainer approval, 2026-12-27, covers this line-level rule. The later
tree-planting questions remain outside the seed quantity table.
