# What a geographic label means in a survey wave (GH #2619)

Search used ripgrep and Git on `11b02eb7ae`. I started with the
sampling, geography and caveat entries in the four country notes,
including Albania's #323 account and Côte d’Ivoire's #1577 note.

## §1 Task

Describe the reported area in each table and wave. Carry the evidence
through Country and Feature, retaining the existing tables, keys, names
and missing observations. Start with the four countries below. The
inventory for all 113 released country-waves is broader than this pilot.

## §2 Existing machinery

| Source at the search revision | Role and reuse |
|---|---|
| `lsms_library/sampling.py:553–630,695–805,1292–1326` | Extend the frozen `SamplingRecord` field list and its independent provenance checks. Use the existing duplicate-key loader and immutable nested values. See `test_sampling.py` and `test_gh1743_sampling_duplicate_keys.py`. |
| `sampling.py:1365–1483`, `country.py:4724–4739,6647–6649` | Use the existing country lookup, exact wave selection, fallback and post-read attachment. Keep `sampling_resolution` separate from a field's coverage. |
| `feature.py:213–220,405` | Reuse the sampling merge and reattachment on a filtered frame. The same mapping travels in pandas attrs and in parquet. |
| `country.py:5267–5301` | A sample column can supply a household market before the cluster lookup. Describe each field under its supplying table. |
| `sampling.py:1042–1240` | The stratum and coordinate validators provide the pattern for evidence on individual fields. Neither describes an administrative area. |

## §3 Definitions and conventions

See [STANDING](STANDING.md) §3 and `lsms_library/data_info.yml:958–998`.
Country notes under `lsms_library/countries/{country}/_/CONTENTS.org`
and the survey-specific loaders give the definitions.

- Albania, “Region is NOT comparable across Albania's waves” and the
  2002–05 `_/cluster_features.py` scripts. A 2003 stratum code can
  equal a 2002 district code. The 2004 cover supplies the original
  PSU and the name evidence for the 2002 district code.
- CotedIvoire, “CILSS geography in sample” and “documented EHCVM
  region/milieu strata”. The early weight files have two different
  region fields. The later cover separates the area and settlement type.
- Timor-Leste, “Sampling universe, exclusions and sub-samples” and
  `_/sampling.yml`. The two regional code sets and the stratum labels
  have separate evidence. The 2007–08 selections include repeat areas.
- Azerbaijan, “Geographic coverage” and `1995/_/data_info.yml`.
  The economic zone and rayon both come from the population point.
  The frame exclusion cannot be checked from sampled points alone.

## §4 Invariants

See [STANDING](STANDING.md) §4 and `sampling.py` on cache inputs.
Keep missing values, names, warning rules, panel declarations, point
availability and sample weights intact. A repeated label or cluster key
does not prove a common boundary. A reported parent may still fail to
distinguish places. Preserve unknown definitions, missing observations,
unavailable fields and missing reviews as separate cases.

## §5 Reuse decision

Use an optional `geography` block in `sampling.yml`. Validate the table,
column, source evidence and coverage together. No second loader, separate
attrs key, new data column, crosswalk or estimate is needed. Compare the
existing Country and Feature outputs on cold and warm reads.

## §6 Decisions

The requested sampling subsection covers each served Region and
District, other specifically named levels and sample-supplied market
labels. Record known changes and unresolved comparisons without
inventing names for codes. A documented concept may lack observations.

### Phase 3 verification

- `SamplingRecord._FIELDS`, `_SELF_VOUCHING` and `from_config` — OK
  (§2, §5). Geography has its own evidence. All 122 prior records in
  36 files compare equal after removing the new section.
- `_GEOGRAPHY_COLUMNS`, `_GEOGRAPHY_COVERAGE` and
  `_GEOGRAPHY_COMPARABILITY` — OK (§3, §6). Country sources distinguish
  Rayon, Woreda, County and Ecological_zone in addition to Region and
  District. The independent inventory has 113 available country-waves
  from 34 providers. All use public Country wave names.
- `_GEOGRAPHY_EVIDENCE`, `_GEOGRAPHY_DEFINITION`, `_GEOGRAPHY_FIELDS`,
  `_check_geography` and `_check_geography_field` — OK (§2, §4).
  Existing provenance checks apply to each field. The checks reject
  cycles, unresolved references and missing evidence. All 99 malformed
  inputs in the separate type check raised the expected error.
- The four `sampling.yml` files — OK (§3, §4). Checked 14 populated
  fields against released sources and 13 absent District declarations
  against the respective wave configurations and outputs. Numeric
  equivalence matters for Azerbaijan's integer rayon codes. The table
  serves them as floating point. The 2004 Albanian cover and original
  sampling district differ on 21 of 1,714 household rows with a PSU.
- `Country.sampling` and existing frame attachment — OK (§2, §5).
  Only the property documentation changed in Country. Tested the
  existing merge, wave selection, missing review and serialization.

Compared `350417f15a` with `11b02eb7ae`. All 226 focused tests passed.
Cold and warm cluster reads agreed. The paired checks retained the
same data, keys, dtypes and observed warning counts across the four
countries, including 5,160 pooled cluster rows, 61,995 sample rows
and 32,345 Côte d’Ivoire household rows with regional markets. The strict API audit
passed. Zero hashes changed across 635 country tables, 2,740 wave
tables, 60 build transforms and 38 framework import checks.
The new guide example retained all 4,560 cluster rows. The generated
reference check, seven documentation tests and strict 52-page site
build passed. This pilot checks four countries. Other providers need
separate source review before claiming full coverage.
