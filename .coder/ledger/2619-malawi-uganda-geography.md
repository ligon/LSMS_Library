# Prior-art ledger for Malawi and Uganda sampling geography (#2619)

Searched with ripgrep and Git at `60ea6d443`. GitNexus and the shared
prior-art skill were unavailable. Used this directory's README, template
and standing baseline. Country paths below start in `lsms_library/countries`.
Line references are to the base.

## §1 Task

Describe the served Region and District on both cluster_features and sample
in each public wave. Apply the supplied #2648 geography contract within the
existing sampling records. Investigate Uganda's reported parent conflicts
(#2609) and Malawi's combined city districts (#2615).

## §2 Existing machinery

| Source | What to preserve | Coverage |
|---|---|---|
| `lsms_library/sampling.py:553,1292,1407,1443`, `country.py:4724,6647`, `feature.py:218` | SamplingRecord, country lookup, attachment and merge. Geography validation belongs to #2648. | `tests/test_sampling.py` |
| `country.py:3813,16140,5267` | Household projection, most complete observed row and household-first market choice | #323, #1441 and #1909 tests |
| `Uganda/_/uganda.py:430,808,1233`, `build_transforms.py:585` | Primary cover takes precedence. Alternate cover supplies geography only in 2015-16. Agreement is assessed per column. | `test_gh1120_uganda_locating.py`, `test_gh1441_uganda_market_labels.py` |
| Uganda wave `_/data_info.yml` locating_cover, `2011-12/_/mapping.py:35`, `2019-20/_/mapping.py:81,130` | Household labels, case fold, parish-specific aliases | #1441 tests, `test_uganda_323_grain.py` |
| `Malawi/_/categorical_mapping.org:459,485`, `2010-11/_/data_info.yml:21,127` | District and region spelling tables, IHS3 region from district | `test_gh1577_malawi_ihps_district.py`, `test_gh1577_malawi_strata_sources.py` |
| `Malawi/_/malawi.py:7968,7986,8199,8396`, `2024-25/_/data_info.yml:156,221` | Panel stayer priority, draw EA, shared interviews, IHS6-only cluster rows | #1260, #1577, #1275 and #2291 tests |

## §3 Definitions and conventions

See `STANDING.md` §3, `CLAUDE.md` “sample() and Cluster Identity”,
`lsms_library/data_info.yml:909,958-983` and the #2619 pilot contract.
Read Uganda's `_/CONTENTS.org` “HH-level District”, “cluster_features is a
PROJECTION” and “What unlocated- means” alongside ledgers
`1120-uganda-covers-singletons.md`, `1133-uganda-comm-rendering.md` and
`1577-uganda-served-subregions.md`. For Malawi see “Sampling Design”,
“Cluster (PSU)”, “What the labels are, by wave”, “Lilongwe City on the
IHPS 2016 cover”, and ledgers `1260-malawi-panel-geo.md`,
`1577-malawi-ihps-district-210.md`, `1577-malawi-sampling-areas.md`
and `2291-malawi-residence.md`.
The within-wave Malawi parent check is in
`sweep-malawi-ethiopia-20261220.md:359-366`. The later #1577 change keeps
both Lilongwe labels in Central (`Malawi/_/CONTENTS.org:10046`).

## §4 Invariants and assumptions

Follow `STANDING.md` §4. Keep every existing sampling block, including
component strata and point provenance. A stable cluster key cannot establish
area boundaries. A partial field describes the served rows before pooling.
Keep unknown comparability distinct from missing values. Preserve all
codes, labels, membership, missingness, key and market decisions. No raw
data reads on this worker.

## §5 Reuse decision

Extend each country's existing sampling metadata and notes. Reuse the
wave definitions and published survey checks. Add one offline regression
file because existing tests cover selection and label decisions without
the new geographic meanings. Leave all validation and transport to #2648.

## §6 Open questions

No decision blocks the metadata. District boundary crosswalks, the cause
of the Ugandan reporting conflicts and any imputation require separate
evidence. The 2019 IHPS report and catalogue disagree on Likoma
(`Malawi/_/CONTENTS.org:6400`).

### Phase 3 — verification

- **Geography blocks OK (§§2–4).** Checked both tables against each
  wave's declared cover sources and the independent #2619 preview.
  All 56 field coverages agree. Removing the additions recovers both
  original sampling files byte for byte. The 28 wave and four country
  build fingerprints for these tables are unchanged.
- **Country notes OK (§§3–4).** The grouped comparisons retain blank
  keys on synthetic inputs. The #2609 household parent conflicts do
  not by themselves establish how the cluster projection nests.
  The #2615 city split differs from a change in frame coverage.
- **Focused assertions OK for scope (§§2, 5).** The 47 existing
  source-free checks passed. The 11 new cases collected. Running their
  Country lookups requires the #2648 carrier, absent from this base.
  Independent safe-load checks cover the field claims locally. Source
  replay and assembled API tests remain with the coordinator.
