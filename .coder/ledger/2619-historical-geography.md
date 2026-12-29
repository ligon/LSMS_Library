# Prior-art ledger for historical sampling geography (GH #2619)

Search used Git and ripgrep at `60ea6d443`. This checkout has no GitNexus
service or shared prior-art skill. Follow the repository's README, TEMPLATE
and [standing ledger](STANDING.md). Paths below are relative to
`lsms_library/` or the named country under `countries/`.

## §1 Task

Describe each served cluster geography in the sampling records of
EthiopiaRHS, GhanaAHIES and GhanaLSS. Include the local columns and
explicitly identify missing District fields. Preserve every sample,
design statement, cluster, spelling, market choice and weight.

## §2 Existing machinery

| Source at the base | Role and previous checks |
|---|---|
| `sampling.py:553–625,1292–1323,1365–1407`, `country.py:4724,6647`, `feature.py:219,405` | Read and carry the wave record. See `tests/test_sampling.py` and the geography contract in PR #2648, supplied separately. |
| `country.py:4920,5268–5309` | Household markets prefer a sample column of that name, then the cluster field. A field used for strata alone supplies no such column. |
| EthiopiaRHS `_/categorical_mapping.org:77–146`, `_/ethiopiarhs.py:427–503`, `1997/_/data_info.yml:8–19,87–107`, `1999/_/data_info.yml:1–31,58–78` | Association lookups, sample filtering and Round 4 source. See [the #1577 ledger](1577-ahies-erhs-strata.md) and `tests/test_gh1577_ethiopiarhs_strata.py`. |
| GhanaAHIES `_/ghanaahies.py:25–27,122–139,177–190,329–389`, annual `_/cluster_features.py:18–26` | One person file per year, one row per EA and quarter. The registered household construction has its own test in `tests/test_gh1577_ghanaahies_strata.py`. |
| GhanaLSS `_/appendix_i_clusters.org:6–66,339–385`, `_/ghanalss.py:394–474`, first two wave hooks | Appendix I supplies region and ecological zone. See [the GLSS1–2 ledger](1577-albania-glss-strata.md) and commit `89a04312c`. |
| GhanaLSS `1991-92/_/mapping.py:38,76–97`, `1998-99/_/mapping.py:20–22,45–49,64–76`, later wave `_/data_info.yml` cluster and sample blocks | See [the residence decision](1577-ghanalss-residence.md), [later proxies](1577-proxy-and-remap.md), `tests/test_gh1577_ghanalss_residence.py` and `tests/test_gh1577_geographic_proxies.py`. |
| `.coder/coverage/latest.csv` and `slurm_logs/release_landing_2026-10-14/cache-promotion/promotion-manifest.json` | Historical wave rows, emitted columns and null counts for the selected tables. A new source replay requires survey access. |

## §3 Definitions and conventions in force

Use STANDING §3, CLAUDE.md “`sample()` and Cluster Identity”,
`data_info.yml:909–983` and the #2619 geography contract. Coverage refers
to a wave's own producer. The previous served wave of the same field
is the comparison point. Agreement in definition establishes neither
common boundaries nor a panel link. See the sample and cross-country
skills and `bench/feature_audit/README.md` on lossless assembly.

## §4 Invariants and assumptions

STANDING §4 applies. See EthiopiaRHS CONTENTS under #1577 and #2565,
GhanaAHIES under “Sampling design and the =sample= table”, and GhanaLSS
under “Strata”, “Cluster (PSU) variable” and “Trap 3”.

* The 1989 site supplies sample only. The pooled early roster, the
  repeated 1997 fields served under 1999 and the later aggregates do
  not establish separate annual observations of administrative names.
* AHIES quarters share an annual file. Keep quarterly labels and the
  constructed stratum. A district name describes the sampled EA.
* Preserve GLSS1–2 renumbering, the separate GLSS4 residence dictionary,
  and the GLSS5 and GLSS7 differences between sample and cluster sources.
  Compare the GLSS6 ecological field with the last Appendix I observation.

## §5 Reuse decision

Extend only the per-wave records using #2648. Reuse the mappings, hooks,
source dictionaries and existing checks above. Add country notes and
one focused regression module for the new definitions, coverage, source
changes and comparability. No new geography column or crosswalk.

## §6 Open questions for the maintainer

No new choice is needed to describe the output. A verified Round 5
roster remains open under #2565. The existing AHIES weight question
and GLSS settlement thresholds are independent of these descriptions.

## Phase 3 verification

* **OK (§§2–4)** for EthiopiaRHS geography and notes. Seven cluster
  waves use both association tables. The 1989 sample has no cluster
  output. The 1999 record retains the Round 4 warning.
* **OK (§§2–4)** for GhanaAHIES geography and notes. Twelve quarters
  name their three annual person files. Expanding the existing YAML
  aliases preserves every stratum value.
* **OK (§§2–4)** for GhanaLSS geography and notes. Residence keeps
  its own GLSS4 lookup. The ecological comparison crosses the gap
  from GLSS2 to GLSS6 and identifies the separate GAMA domain.
* **OK (§§2–5)** for `tests/test_gh2619_historical_geography.py`.
  The three source and synthetic checks pass. The four public record
  checks require #2648, absent from this base. Independent YAML and
  source checks cover all 26 cluster waves, all 27 unchanged stratum
  records, six panel records and 59 unchanged cache fingerprints.
  The assembled API and released files still need a joint replay.
