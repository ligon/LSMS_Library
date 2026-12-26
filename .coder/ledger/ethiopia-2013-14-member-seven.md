# Ethiopian family labour in 2013–14

Search used ripgrep and Git history, including the #2142 replay tests and
the prior correction in `886864d7e`.

## §1 Task, restated
Include post-planting days from the seventh roster slot in `plot_labor`.

## §2 Existing machinery
The five wave builders and `plot_labor_inputs` use `plot_labor_colmap` in
`lsms_library/countries/Ethiopia/_/ethiopia.py`. Its `labor_family_triples`
supplies the column names. `tests/test_plot_labor_keys_rest.py` independently
replays the calculation.

## §3 Definitions & conventions in force
See STANDING.md §3, Ethiopia `_/CONTENTS.org` under #2142, and
`::plot_labor::weeks-times-days` in `lsms_library/derivations.yml`.

## §4 Invariants & assumptions
See STANDING.md §4. The 2013–14 post-planting file uses `pp_s3q27_ca`.
The post-harvest roster still uses `ph_s10q02_ka`. The other four post-planting
rosters stop before slot seven. Preserve the member ID and time rules.

## §5 Reuse decision
Correct the existing map once for both calculation and replay. Only
the 2013–14 post-planting roster needs a different suffix.

## §6 Open questions for the human
None.
