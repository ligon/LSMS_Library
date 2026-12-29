# Malawi sampling areas and stratum labels, #1577 and #1275

Search used ripgrep and Git on development at `5d46293a5`. GitNexus was unavailable.

## §1 Task

Identify the source of the labels actually served in `sample().strata`.
Check the 2024 panel's 51 retained sampling areas against the baseline
release. Give an optional comparison with the labels on the current cover.
Keep every public table, weight, existing tag and cluster assignment unchanged.

## §2 Existing machinery

| Source | Role | Decision |
|---|---|---|
| `1577-malawi-strata-source-audit.md` and `Malawi/{wave}/_/data_info.yml` under `sample` | The nine covers and country district aliases | Check raw and served labels, including the 2024 IHS6 field previously left open |
| `lsms_library/sampling.py` under `STRATA_HOLDS` and `tests/test_sampling.py` under `SERVED_STRATA_PENDING` | Five values and a per-wave record | Preserve the accepted gaps and explain each |
| `tests/test_gh1577_malawi_ihps_carried_strata.py` and `tests/test_gh1577_malawi_2024_panel_strata.py` | Panel design stratum and refresh interviews | Reuse these checks, add an independent link to the IHS3 cover |
| `tests/test_gh1275_malawi_cluster_geography.py` | Coordinate-free IHS6 clusters, excluding retained IHPS areas | Keep this coverage under R23(a) |
| `1704-malawi-weight-estimands.md` and `2024-25/_/mapping.py::sample` | IHS6 owns the 815 interviews the two covers share | Use `SampleComponent` to select only retained interviews |
| `sweep-notes-20261218.md`, #1962 | Earlier search of the held panel documents | Compare the public catalogue and 2019 panel BID with that evidence |

## §3 Definitions and conventions in force

See `STANDING.md` §3 and Malawi `CONTENTS.org` under “v follows i”, “Fix v
and stratum”, A(a), B(c) and R23(a). The IHS3 baseline and the retained
IHPS share the same sampling area identifier. A household can move while
that identifier stays fixed. The 2024 IHPS Basic Information Document
§§3.1 and 8.2 explains retention and the link through `case_id`.

## §4 Invariants and assumptions

See `STANDING.md` §4 and Malawi `CONTENTS.org` under #2085. Keep
`market=` and `cluster_features` unchanged. Distinguish the two cover
fields named `strata`, the separate `district` and the sampling-area
label that an analyst can recover through 2010. A count of differing
labels alone does not count movers.

## §5 Reuse decision

Use the existing Country sample and the published link. Check it against
the held releases through `get_dataframe`. Do not infer geography from a
modal current label, a distance threshold or a coordinate. The 3819 v07
metadata can be compared with filenames, but cannot establish anything
about the bytes in an unheld v06 file.

## §6 Remaining questions

The current vocabulary cannot express a component-level provenance record
or distinguish a district proxy from a remapped labelled stratum. Adopting
new metadata or adding baseline labels to the ordinary 2024 cluster table
would each require a decision.

### Phase 3 — verification

OK at `b6acdf782` against `5d46293a5`. The new regression in
`tests/test_gh1577_malawi_strata_sources.py` compares the issued and
served labels, checks the camp exception in IHS6 and verifies the
retained panel join against the IHS3 household link. The optional example
in `docs/guide/feature.md` reproduced 1,948 interviews and 532 differences.
The country notes and `sampling.yml` comments describe the two sources.

The new and existing Malawi checks for sample, design, carried and native
strata, cluster geography and panel identity passed, including the selected
cases in `tests/test_sample.py` and `tests/test_sampling.py` (213 passed,
no skips). Compared the full 71,954-row sample cold, warm and via Feature,
the 806 current clusters, all 14,836 current Region market labels, parsed
sampling metadata and the example results between revisions. All matched.
The build fingerprint comparison also matched for 601 tables and 2,578
wave entries. The full repository test suite was outside this check.
