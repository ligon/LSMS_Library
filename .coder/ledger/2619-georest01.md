# Prior-art ledger — #2619, seven single-wave cluster geographies

**Search tier used** — ripgrep + git floor per AGENTS.md. Baseline 60ea6d4430.
The shared skill was unavailable. This ledger follows README.md and STANDING.md.

## §1 Task, restated

Describe `cluster_features.Region`, `District` and any other served geography
in the existing sampling records for Cambodia, China, Guatemala, Guyana,
Liberia, Peru and South Africa. Check `sample` independently. Use the supplied
#2648 contract, which is absent from this base. Preserve the released fields,
country decisions, keys and the existing #1577 records.

## §2 Existing machinery

Paths here are relative to `lsms_library/` unless otherwise specified.

| Symbol | Anchor | Existing responsibility and tests | Decision |
|---|---|---|---|
| `SamplingRecord.from_config`, `sampling_records` | sampling.py:695,1292 and country.py:4724 | Strict, immutable wave records. See tests/test_sampling.py and ledger 1743-sampling-duplicate-keys.md. | Extend country YAML on #2648 |
| `attach`, `merge_attrs` | sampling.py:1407,1443 and feature.py:218,405,2014 | Carrier and feature slicing. See TestRecordsRideOnAttrs and TestFeatureCarriesTheRecord. | Reuse |
| `Wave.cluster_features`, `_collapse_to_cluster_grain` | country.py:3813,16071 | Read configured fields and reconcile household grain. See ledger cluster-agreement-20261223.md and the country hooks below. | Reuse |
| `_add_market_index` | country.py:5267 | Household geography can come from sample first. Verify both declarations. | Reuse |
| `_input_hash`, `_table_cache_hash` | country.py:2475,6939 | Sampling metadata and CONTENTS.org stay outside build inputs. See test_sampling.py. | Reuse |

The #1577 ledgers for Asia, six survey waves and absent served strata
establish the adjacent household fields. See `323-china.md`, `323-guatemala.md`,
`323-guyana.md` and `684-peru.md` for the keys and reducers. The later
Guyana #2572 correction governs the residence labels.

## §3 Definitions & conventions in force

Inherit STANDING.md §3, CLAUDE.md and data_info.yml:115,909–983. Coverage
is measured before Feature padding. Each country below has only one served
cluster wave. The #2648 comparison is against the previous *served* wave.
Country-relative sources for the level, grouping and scope follow.

| Country and wave | Evidence in countries/{country}/ | Interpretation |
|---|---|---|
| Cambodia 2019-20 | 2019-20/_/data_info.yml:58 and _/CONTENTS.org, BID Table 1 | Province/Capital label by sampled cluster. Kep unobserved, reason unknown. |
| China 1995-97 | 1995-97/_/mapping.py:33–49, _/china.py:111 and _/CONTENTS.org, BID §§3–4 | Province from the 1995 household key. No reliable link to the village revisit. |
| Guatemala 2000 | 2000/_/data_info.yml:28, _/guatemala.py:46–125 and _/CONTENTS.org, DDI item 7 | Regional component of the domains on the composite sector key. |
| Guyana 1992 | 1992/_/mapping.py:103 and _/CONTENTS.org, gy92info.pdf ¶¶28–32 | Modal administrative region on ED and SN, distinct from sector and stratum. |
| Liberia 2018-19 | 2018-19/_/data_info.yml:27 and _/CONTENTS.org, BID §§2.3, 2.6, Table 5 | NHFS household region and county. The weighting groups do not establish the meaning of region. |
| Peru 1994 | 1994/_/mapping.py:152,202 and _/categorical_mapping.org, Region | Modal decoded department including Callao. Box A also records finer geography. |
| South Africa 1993 | 1993/_/data_info.yml:4–34 and _/CONTENTS.org, Province codes | New Province code, distinct from the geography used for weighting. |

## §4 Invariants & assumptions

- Inherit STANDING.md §4 and CLAUDE.md cache and IO rules. No edits to
  producers, identifiers, mapping tables or data. The pinned Liberia bindings
  use the reused local EA number. Target the released full EA identifier in
  the supplied #2637 fix for #2623, present on development through #2643.
- Preserve `served_strata` verbatim. None of these sample declarations supplies
  Region or District. No inference of parents from field names, residence,
  weighting groups, coincident strings or the presence of a cluster key.
- Liberia's HIES waves and Peru's earlier surveys have no served cluster
  table here. No continuity, change or exclusion follows from that gap.
  A complete field describes the observed rows only.

## §5 Reuse decision

Reuse the #2648 record shape and existing source transformations. Extend
the seven sampling files and their adjacent country notes. Add one focused
test of the actual records against the country declarations. The generic
record validator, attr transport and multi-wave examples belong to #2648.

## §6 Open questions for the human

None blocking authoring. Keep the NHFS region level and hierarchy unresolved
unless a released crosswalk establishes them. Check the full-EA projection
and all observed coverage with the authorized reader before acceptance.

### Phase 3 — verification

- Seven `sampling.yml` additions — OK (§§2–4). Checked 15 fields against
  wave declarations and country sources, including the supplied #2637
  binding. The original seven files remain byte-for-byte prefixes. The
  14 country and 14 wave fingerprints for the two tables are unchanged.
- Seven `CONTENTS.org` insertions — OK (§§3–4). Each records the relevant
  geographic limitation at the existing source discussion. No design
  stratum, crosswalk, boundary change or new table is claimed.
- `tests/test_gh2619_single_wave_geography.py` — OK (§§1, 4–5) for scope
  and collection. Eight cases require the #2648 loader, and the Liberia
  key assertions require #2637. The pinned loader rejects `geography` as
  expected. No compatibility shim or skip was added.
- The first pass used declarations, aggregate evidence and synthetic
  inputs. On the integrated revision, 13 tests of the seven surveys and
  the Liberia keys passed. An independent projection from household
  answers reproduced the country fields and the assembled Feature
  fields on 2,484 clusters across the seven surveys. Grouping by country,
  wave, Region and District with missing categories retained gave 83
  groups. Eight household departments in Peru and three region answers
  in Guyana differ from their segment's mode. The recorded answers remain.
- The first external check incorrectly assumed one local code per
  Liberian enumeration area. The country notes identify nine areas
  with several codes. A separate tabulation confirmed that count and
  found 241 areas with one code, eight with two and one with three.
  Every area has a single region and county.
