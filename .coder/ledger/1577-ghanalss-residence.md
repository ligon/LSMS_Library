# GhanaLSS residence regions in GLSS3 and GLSS4 (GH #1577)

## §1 Task

Identify what `sample().strata` returns in 1991–92 and 1998–99. Correct
the residence names in 1998–99 on both households and clusters while
preserving each person's reported birthplace.

## §2 Existing machinery

Searched with Git and ripgrep on 6ee5f549a and checked the call sites
again on 85d32ec87. Line numbers refer to the initial search. See the
earlier ledgers `1577-albania-glss-strata.md` and `1577-proxy-and-remap.md`.

| Machinery | Use and checks |
|---|---|
| `GhanaLSS/1998-99/_/data_info.yml` lines 9, 83 and 132 | `SEC0A.region` feeds both `Region` and `strata`. Only `SEC1.s1q10` feeds `Birthplace`. |
| `GhanaLSS/1998-99/_/mapping.py` lines 20, 47, 67 and 80 | All three originally used one dictionary. `local_tools.code_label_map` (line 3601) reads a wave table before the country table. See `test_ghanalss_mapping_uses_override_labels`. |
| `GhanaLSS/1991-92/_/mapping.py` lines 38, 66, 82 and 97 | One list applies to both fields here. Preserve this wave. |
| `sampling.py` lines 328 and 1041 | Validate `geographic-proxy` with evidence and the source field. See `test_the_tag_agrees_with_the_served_strata`. |
| `country.py` line 5228 and `transformations.py` line 3768 | Verify the Region market lookup and both valuation paths on held food records. |

## §3 Definitions

See STANDING.md §3, CLAUDE.md, `lsms_library/data_info.yml`, the sample
skill and GhanaLSS CONTENTS, Sampling Design. Administrative region alone
is a geographic proxy. The column tag leaves the statements about the
sampling design separate.

## §4 Invariants

STANDING.md §4 applies. Preserve `v`, household membership, settlement
type, both weights, panel metadata, all roster answers and recorded food
amounts. Check both Country and Feature. Keep the GLSS3 difference between
the 4,523 households in POV_GH and the 4,552 on the cover explicit.

## §5 Reuse

The GLSS4 report's counts on PDF pp. 106 and 124 support a different code
order for Volta and Eastern than the birthplace question on p. 7 of the
household questionnaire. The guide's p. 26 list follows the SEC0B header.
SEC0A and POV_GH agree on all 5,998 household codes. The two residence
formatters now share one lookup keyed by `residence_region`. The original
`region` table serves birthplaces. See `tests/test_gh1577_ghanalss_residence.py`
for checks against the report and individual roster answers, and the
override test in §2 for independent sentinel values at both lookup levels.

In `1991-92/_/data_info.yml` the second `sample` declaration at line 71
is the effective one. The household and cluster bindings continue to
agree on this round. The existing panel declarations are untouched.

## §6 Decision

On 2026-12-28 UTC the maintainer approved both geographic tags and
the GLSS4 residence inference of 4 Volta and 5 Eastern. Retain 9 Upper
West and 10 Upper East. Do not alter the 1991–92 lookup.
