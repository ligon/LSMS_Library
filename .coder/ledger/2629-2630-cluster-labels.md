# Prior-art ledger — cluster cover labels (GH #2629, #2630)

Search used git and ripgrep at `60ea6d443`. Paths below the package root
are relative to `lsms_library/`. The shared ledger skill was unavailable.
This follows `README.md`, `TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Identify the warnings on a cold `Feature("cluster_features")` call for
Malawi and Mali. Check the staff responses, the geographic inputs and the
observed use of the two cercle labels. Keep the source values, warnings,
geographic choices and reader unchanged.

## §2 Existing machinery

| Code or record at base | Contract and existing checks | Decision |
|---|---|---|
| `local_tools.py:2419–2451,2646–2671`, installed `ligonlibrary.dataframes.from_dta` | The normal Stata read opens the dictionaries before projection. An absent referenced set warns and leaves the column numeric. See `tests/test_gh2030_stata_columns.py` and `countries/Uganda/_/CONTENTS.org`, GH #2238. | Reuse the projected and numeric reads. |
| `local_tools.py:1981,2657–2659`, pandas `StataReader._decode` | `tests/test_gh805_cp1252_reader.py::test_format_118_is_out_of_scope` excludes format 118. GH #794 guards existing Burkina Faso keys. Neither supplies a Mali spelling. | Check the released dictionaries and their use independently of warning counts. |
| `local_tools.py:2345`, `missing_codes.py:252–280` | `local_source_only` binds already held bytes. The metadata check in `read_value_labels` pairs fields with their assignments for legacy releases. Its return value omits dangling references. | Use the assignment check on metadata only. Inspect format-118 dictionary offsets in the test to locate undecodable entries without changing the reader. |
| `countries/Malawi/{2016-17,2019-20}/_/data_info.yml` at 130 and 134, `countries/Malawi/_/malawi.py:7963–8050` | Separate panel and cross-section inputs, status from recorded distance, stayers first. See the #1260 and #2291 Malawi ledgers and `tests/test_gh1260_malawi_panel_geo.py`. | Keep the existing cluster selection. |
| `countries/Mali/2017-18/_/data_info.yml:70–104`, `323-mali-cartesian.md` | First-pass cover joined by grappe. `tests/test_gh323_mali_cartesian.py` checks 8,390 rows before collapse and 953 clusters. | Check the specific inputs to Region and Rural. |
| `country.py:3813,16071,16140`, `feature.py:1110` | Cluster projection and country assembly. GH #871 supersedes historical references to per-column `first()`. | Keep the observed row, including ordered ties. |

## §3 Definitions in force

- `STANDING.md` §3, `CLAUDE.md` “Grain Collapse” and “Canonical Schema”,
  `data_info.yml:115,958–985` and the two `_/data_scheme.yml` entries
  (Malawi 77, Mali 32) define the public grain and columns.
- Malawi `_/CONTENTS.org` GH #1136, #1260, #1277 and the #2291 correction
  at base lines 5458–5467 distinguish the two arms and explain the 2019
  distance band. The 18 warnings at base line 7118 concern `sample`.
- Mali `_/CONTENTS.org` “The other three waves are not cartesian” and
  GH #1576 distinguish cover inputs from public spellings. Existing
  `_/categorical_mapping.org` tables apply as before.

## §4 Invariants and evidence limits

Follow `STANDING.md` §4 and `CLAUDE.md` “Data Access”. Read responses with
`get_dataframe`. Check masks and answers row by row. A count of distinct
labels alone cannot detect two names exchanged. Count malformed dictionary
entries separately from pandas warning events and from observations.

- #2629. The supplied held check found four missing staff sets per panel,
  no references on the earlier cross-section and two missing sets on the
  later one. The numeric responses and masks agreed. Every combination of
  three served panel labels matched one eligible household. This check
  establishes neither unanimity nor the exact tie order.
- #2630. The supplied held check found 8, 53 and 3 observed codes matching
  their own released labels. Neither cercle fallback code occurred.
  Passage two lacks the same assignment. None of the seven period PDFs
  checked supplied an exact normalized match for either spelling.

## §5 Reuse decision

Document the two sources beside their cluster notes. Extend coverage with
small format-118 fixtures, the live YAML and held-source tests in
`tests/test_gh2629_gh2630_cluster_labels.py`. Prior checks cover row
counts, panel selection and pre-118 recoding. They cannot distinguish
unreferenced staff fields from dangling references or prove that both
fallback entries are unused. No alias, override or filter is warranted.

## §6 Open questions

No change in geographic interpretation is needed here. Before matching
districts on either spelling, obtain a period-specific authoritative
code-to-name list covering both entries. A warning with file and wave
context remains a separate reader question (see also
`sweep-agw-small-20261222.md` §6 Q4).

### Phase 3 — verification

- **OK (§§2–4)**. Both `CONTENTS.org` additions scope the observations to
  these covers and the reported pandas 3.0.6 run. They leave the distance
  convention, settlement categories and other existing notes intact.
- **OK (§§2, 4–5)**. The new tests check both sets of YAML inputs,
  distinguish missing from unassigned dictionaries, exercise the real
  projected read and locate malformed entries by code in either byte
  order. No assertion depends on a pandas warning count.
- **Offline result**. Six new cases passed, included in 82 passing
  targeted checks. Seven new source-dependent cases skipped here.
  They cover four Malawi covers, the Mali first pass and the two public
  Feature results. Held measurements in §4 came from the supplied review.
