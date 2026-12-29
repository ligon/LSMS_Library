# Prior-art ledger for #2070, GLSS7 farm area

Base `60ea6d443`. Search used git and ripgrep. No GitNexus index or MCP.
The shared prior-art skill was unavailable. This follows the repository's
`README.md`, `TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Trace GhanaLSS 2016-17 Section 8B Q4 through `plot_features` on Wave,
Country and Feature. Seek evidence of a producer rule for 9,999 acres,
including independent measurements and published totals. Preserve the
answer, its unit and the existing conversion pending adjudication.

## §2 Existing machinery

Paths below are relative to `lsms_library/` unless marked otherwise.
G denotes `countries/GhanaLSS`.

| Source at base | Responsibility | Checks and reuse |
| --- | --- | --- |
| G/2016-17/_/data_info.yml:134–158, G/_/data_scheme.yml:39–70 | Farm number within household, Q4 amount and unit, Q8 tenure | Exercise the actual YAML, including delivery through Feature |
| G/_/ghanalss.py:36–51, 598–636, countries/GhanaSPS/_/ghanasps.py:367 | Household key and conversion by native unit (#879) | Reuse hook. Check against a separate arithmetic expectation |
| source_access.py:321–399, local_tools.py:2419,2923 | Tracked inventory, native and decoded reads | Reuse, see tests/test_source_access.py in the repository |
| missing_codes.py:322,415,900,1251, G/_/missing_codes.yml:22–31 | Exact file, variable and code scope | tests/test_gh2161_census_code_values.py:133–136 covers GLSS4's 999. Check GLSS7 separately |
| country.py:3165,3294–3353,5017–5062,6758, feature.py:1695–1719 | Wave hook, all-wave sample lookup, Country screen, Feature forwarding | Check keys, joined clusters, values and coverage independently |
| quantity_audit.py:511–542,642–688,1340–1398,2615 | Positive reference distribution, both tails, read-time reports | Reuse, see ledger 1518-plot-area-screen.md and tests/test_gh1493_near_zero_screen.py |

## §3 Definitions

See STANDING §§3–4, CLAUDE.md §§Data Access, Site Q, Missing-value codes,
and `data_info.yml` lines 118, 475–476, 1044–1051. The unit is provenance.
The Feature season sentinel supplies an index level. It conveys no visit
or season measurement. See G/_/CONTENTS.org §§GLSS7 Section 8B,
GLSS7 fielded jointly with an Agriculture Module, and visit schedule.

## §4 Invariants

* #1983's tier-B queue was constructed on **served** columns
  (ledger `1983-missing-codes.md` §10.8). Its sole GhanaLSS area entry is
  1998-99, rank 22. #2161 adjudicated that queue. No producer treatment of
  the GLSS7 native size follows from it.
* Check a farm within its household. A household total can include more
  than one farm. A crop may share land with another crop. Track unmatched,
  mixed-unit, missing and ambiguous cases before comparing totals.
* Separate Q7 money, shorter codes and identifiers. Repeated consumption
  recalls do not by themselves repeat Q4. Use only held sources through
  sanctioned readers. Release aggregate diagnostics only.

## §5 Reuse decision

Use the normal library paths, including the missing-code reader and
quantity reports. Add a focused synthetic regression because the earlier
ruling, the generic screen and the historical #2070 note do not test this
source-to-Feature path together. Keep hypothetical masks and comparisons
with external totals in private verification only.

## §6 Open questions

Is there a GLSS7 Q4-specific edit, validation instruction, bounded category
or independent same-grain observation? A warning or exact household sum
alone cannot decide this. Any change needs separate evidence and a ruling.

### Phase 3 — verification

Pending the scoped tests and review.
