# Prior-art ledger for GH #2619, Ethiopia ESS and Nigeria GHS-Panel

Base `60ea6d443`. Search used git and ripgrep. GitNexus and the shared
prior-art skill were unavailable. This ledger follows `README.md`,
`TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Describe the geographic fields that the two countries serve at cluster grain
in five ESS waves and ten GHS visits. Extend their existing wave records under
the geography contract of PR #2648. The carrier is separate work.

## §2 Existing machinery

Paths below are relative to `lsms_library/` or its `countries/` directory.

| Existing implementation | What to reuse | Evidence in tests |
|---|---|---|
| `sampling.py:553,695,1292,1407`, `country.py:4724,6647`, `feature.py:218,405` | SamplingRecord, Country access and wave-scoped attrs. The base rejects the new field. | `test_sampling.py`, `test_gh2236_isa_location.py` |
| `Ethiopia/*/_/data_info.yml` cluster_features and `Ethiopia/_/ethiopia.py:5963-6248` | Household cover, planting-only additions for missing EAs, code lookup, zone key and prefix check | `test_1120_ethiopia_locating_covers.py`, `test_gh2156_ethiopia_district_zone.py` |
| `Nigeria/_/nigeria.py:248-329,339-364,422-590,599-619` | Own-visit covers, supplement and roster order, qualified reuse of planting identity at harvest | `test_gh1120_nigeria_round_covers.py`, `test_gh1120_nigeria_same_location.py`, `test_gh2022_nigeria_ph_zone_aggregate.py` |
| `country.py:3813,16071,5795,4920,5267` | Select one household per cluster, apply existing spellings and look up markets | `test_gh1440_market_mapper_parity.py`, `test_gh1909_market_cluster_grain.py` |

Prior ledgers include `1120-ethiopia-locating-cover-v1.md`,
`1288-ethiopia-cluster-cover-dependencies.md`, `1741-ethiopia-strata-registry.md`,
`1120-nigeria-public-round-covers.md`, `1577-nigeria-served-strata.md`,
`sweep-ethiopia-followup-20261221.md` (#2156) and
`sweep-nigeria-niger-20261220.md` (#2022, second review).

## §3 Definitions in force

- See `STANDING.md` §3, `CLAUDE.md` on sample and cluster identity, and
  `lsms_library/data_info.yml` lines 115 and 909–986. Check the actual columns
  against `Ethiopia/_/data_scheme.yml:16-40` and `Nigeria/_/data_scheme.yml:38-109`.
- Ethiopia `_/CONTENTS.org`, GH #832, #1120 and #2156, and the Region table
  in `_/categorical_mapping.org` establish the cover region label and the
  self-contained region and zone key. The native zone alone repeats.
- Nigeria `_/CONTENTS.org`, Sampling Design and GH #2022, and the Region and
  District tables in `_/categorical_mapping.org` establish geopolitical zones,
  states and the Federal Capital Territory. The capital has a preferred label.
- For both, use the wave-specific population evidence in `_/population.yml`
  alongside the cover rules. A common field definition gives no boundary,
  household residence or common population guarantee.

## §4 Invariants

Inherit `STANDING.md` §4. Preserve every existing sampling block, warning,
source, alias, key, selection rule and cache input. ESS has one time key per
survey. The earlier cover consulted in ESS3 supplies an EA relation only.
GHS visits share a household point file but can differ in membership and
reported geography. A reused planting key never supplies a harvest answer.
Neither sample producer returns a separate Region or District column.

## §5 Reuse decision

Extend only the two sampling files and nearby country notes. Test the new
metadata against the existing coverage and routing decisions, using the
actual SamplingRecord API on the assembled tree. Leave producer and carrier
tests intact. Check the YAML, source declarations and existing decisions
separately on this base.

## §6 Open questions

No decision required for this scope. Boundary equivalences, moves and
changes to existing market assignments would require independent evidence.

### Phase 3 verification

- ESS `geography.cluster_features` and country note — OK (§§2–4).
  The five entries follow the cover hooks. The region prefix already
  disambiguates recurring zone numbers. ESS3 borrows only an EA relation.
- GHS `geography.cluster_features` and country note — OK (§§2–4).
  The ten entries use the correct seasonal sources. The later harvest
  conflicts survive the planting identity rule. Point sharing, the original
  weighting EA and the served location labels remain separate claims.
- `test_gh2619_ethiopia_nigeria_geography.py` — OK (§5). The 15 API cases
  collect. Independent YAML and registry checks cover the 30 definitions.
  Execution through SamplingRecord awaits integration with PR #2648.
- Existing sampling blocks and producer fingerprints — OK (§4). Removing
  only the added geography text restores the two files byte for byte.
  All 34 sample and cluster build fingerprints matched. The dispatch
  evidence includes a separate authorized-reader check for the released data.
