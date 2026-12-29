# Geographic labels in eight surveys (GH #2619 and #2627)

Search used ripgrep and Git on `11b02eb7ae`, followed by the #2619
sampling pilot and the country changes for #2598–2601, #2602 and #2612.
I read each country's `_/CONTENTS.org` first, including its task entries.

## §1 Task

Describe the areas reported in `cluster_features` in 13 waves and the
separate household `sample.Region` in Kazakhstan. Use the existing
per-wave `_/sampling.yml` carrier. Keep answers, omissions and market
selection intact. Document the 2012 Iraq settlement exception separately.

## §2 Existing machinery

The #2619 geography pilot supplies the schema. Its ledger is
`.coder/ledger/2619-sampling-geography.md`.

| Path under `lsms_library/` | Existing behavior and checks |
|---|---|
| `sampling.py:579,1192–1261,1393,1466–1544` | `SamplingRecord` validates each field separately and carries matching waves in attrs. Reuse the #2619 validation and transport tests. |
| `country.py:4724,6303` and `feature.py:213–220,405` | Reuse `Country.sampling`, post-read attachment and the Feature attrs merge. No new accessors. |
| `country.py:4920–5014,5267–5301` | A household market can use a sample field before a cluster lookup. Cluster markets retain `v` (#1909). Check both at their own grain. |
| `country.py:16140–16237` and `_normalize_dataframe_index` | The #323 audit reports disagreement. The #871 selector keeps the earliest most complete row. Check the conflicting Iraq cluster and a reversed input. |
| `local_tools.py:4798` and `countries/Serbia/2007/_/mapping.py` | Use existing identifier normalization and the local municipality and enumeration district pair. Check the two source fields together. |

## §3 Definitions and conventions

See [STANDING](STANDING.md) §3, `CLAUDE.md` under “sample() and Cluster
Identity”, `lsms_library/data_info.yml:958–985` and each country’s
`_/data_scheme.yml`. Paths below are relative to `lsms_library/countries`.

| Country | Evidence for the served field |
|---|---|
| Kazakhstan | `1996/_/data_info.yml` uses `oblast` by `rn` for households and by `loc_nr` for the selected cluster row. See #2612 in the country notes. |
| Kosovo | `2000/_/data_info.yml` reads `ID.dta`. The #2602 municipality table in `_/categorical_mapping.org` distinguishes the two homonyms by code. |
| Serbia | `2007/_/data_info.yml:3,51` and the #1577 note distinguish `region2` from the settlement field and the household classification `reg`. |
| Serbia and Montenegro | Both waves' `_/data_info.yml:4,30` read the demography and income files separately. See the #805 and #1577 notes and the #2600 conjunction correction. |
| Tajikistan | `1999/_/data_info.yml:44` supplies its own labels. Compare `2003/_/data_info.yml:55` and `2007` and `2009` at line 43. See #2647 on the earlier source disagreement and #1441 and #2048 on the 2007 gap. |
| Iraq | `2006-07/_/data_info.yml:128` and `2012/_/data_info.yml:4,158` distinguish governorate, settlement and stratum. The #2598 spelling table leaves one name pair unresolved. |
| Pakistan | `1991/_/cluster_features.py` joins cover clusters to province and settlement. `1991/Data/REGIONS.TXT` lines 5–8 supply the province labels. See the #323 note on the uncovered cluster. |
| India | `1997-98/_/data_info.yml:4,18` and the #2601 District table distinguish village state and district from household stratum. |

## §4 Invariants

[STANDING](STANDING.md) §4 applies. Measure complete or absent columns
on country-wave output before Feature padding. A complete field can
coexist with households lacking a cluster match. Preserve the
`served_strata` records, geographic spelling tables, weighting,
selection and missingness. No label establishes a boundary match.
The Iraq 2012 declaration feeds the wave input hash even when only its
comment changes. Measure that separately from the sampling metadata.

## §5 Reuse decisions

Extend the existing geography records and country notes. Keep the
original tables and use the existing Country and Feature methods for
verification. A second decoder or a new geography service would bypass
the existing country-specific mappings and provenance checks.

## §6 Open questions

None blocks describing the existing answers. #2647 and #1441 require
separate source decisions. #2627 supplies no authority for an official
cluster settlement category.

## Phase 3 verification

- OK (§§2–4). The 13 wave definitions match the observed cluster
  columns. India alone serves a district. Kazakhstan alone reports
  a separate household region. All three statements concern these
  eight surveys. Pakistan and Tajikistan have missing household
  markets even where every served cluster has a region.
- OK (§§3–5). The country notes distinguish numeric agreement from
  text agreement in Serbia and Montenegro, and the Tajikistan
  household source from the population point file and the 2007
  re-collection. No mapping, observation or survey key changes.
- OK (§§2, 4). The 2012 Iraq comment and regression preserve the
  historical warning, first-row tie break and household answers.
