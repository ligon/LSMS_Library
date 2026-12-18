# Tanzania NPS agriculture at source grain (GH #2097)

Search tier was ripgrep and Git history. This task inherits [STANDING](STANDING.md).
Paths under `T` are relative to `lsms_library/countries/Tanzania`.

## §1 Task

Make the original agriculture members and the corresponding cover and roster
available for direct inspection alongside the Uniform Panel Dataset (UPD).
Reproduce sample, season and key coverage. Give analysts a tested route to
the plot, labor and crop observations. Preserve survey rows and missingness.

## §2 Existing machinery

| Where | Use | Evidence |
|---|---|---|
| `T/_/CONTENTS.org`, Survey design, #114, #449, #637, #1457, #1831 | Distinguish interviews, panel descendants, plot and sale keys | Country notes include open caveats |
| `T/2008-15/Documentation/SOURCE.org`, #1514 | Keep WB3814 at the root, round-specific inputs below `Data/NPS-Rn/` | Eight earlier geovariable sidecars and three ZIP checksums |
| `lsms_library/data_access.py`, `_extract_all_from_zip`, `_acquisition_data_dir`, `push_to_cache_batch` | Separate release staging and publication of selected files | `tests/test_staged_reacquisition.py` and #449 |
| `lsms_library/source_access.py`, `WaveSources.files`, `read` | Exact relative path and pinned native Stata codes | `tests/test_source_access.py` |
| `T/_/tanzania_geovariables.py`, `_cover_keys`, `bridge_native` | Same-round household membership before any panel operation | `tests/test_gh449_tanzania_geovariables.py` |
| `T/_/data_scheme.yml`, `T/_/tanzania.py`, `T/_/plot_labor.py` | Existing plot tables serve later questionnaires | `tests/test_gh1831_tanzania_plot_mixed_upd_publication.py` |
| `bench/research/tanzania_1497/`, [head tracking](1497-tanzania-head-tracking.md) | Boundary between a source audit and a change in panel identity | #1497 |

## §3 Definitions in force

Follow [the original bridge](449-tanzania-geovars-reconstruction.md) §3–4,
`.claude/skills/tanzania-panel-design.md`, `.claude/skills/multi-round-waves.md`
and the units, grain and identifier definitions in `lsms_library/data_info.yml`.
A native identifier only identifies its own survey record. Section 3 is a
plot questionnaire. Section 4 records plot-crop lines and section 5 records
household-crop lines. The two perennial groups in 6–7 have a different recall.

## §4 Invariants

- Preserve the primary UPD catalog, logical waves, 42 top-level source files,
  existing geovariables, public providers and ID maps. An original release
  can contribute a subset of members without being held in its entirety.
- A shared wave directory does not identify a release. Round 4 Refresh
  (2862) and Extended (3455) have overlapping filenames and disjoint samples.
  [The 2021 history](https://github.com/ligon/LSMS_Library/tree/e3541d7b4ad52e00fb14fbc4e0eedbc9edd9229e/Tanzania)
  contains earlier checksums. The March replacement matches Extended.
  A later source URL alone cannot establish the sample.
- A household can appear on several UPHI lines. Compare membership using
  one exact `(round, r_hhid)` per interview. Never fan out native rows
  over those tracking lines. Keep blanks, repeated slots and disagreements.

## §5 Reuse decision

Use the existing native reader. The example selects a survey, section and
season explicitly because a file search spans the shared directory. The
question positions, worker slots, area gates and planted shares vary by
round. Keep those examples out of the common Country and Feature methods.
Never allocate a household sale to every plot that grew the crop.

## §6 Open evidence

Keep the two R1 hired-worker day columns by their suffixes where dictionaries
conflict (#2106). Retain R4 short-rain year codes (#2107) and R2 organic
fertilizer purchase reports (#2111). The acquisition makes no decision
about a new panel linkage, price estimate or aggregate survey weight.
