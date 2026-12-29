# Prior-Art Ledger — Region and District by wave

**Search tier used** — ripgrep and git. References below use the source at
`2b12346ce6`, before editing the country notes.

## §1 Task, restated

Explain which geography `Feature("cluster_features")` returns and how a
household gets a regional market. Compare survey waves within Côte d’Ivoire
(#2618, #2628), Albania (#2610) and Timor-Leste (#2613). Reconcile the
Azerbaijan coverage notes with the sampled population points (#2607).

## §2 Existing machinery

| Symbol | Source | Role | Existing checks |
|---|---|---|---|
| `Feature.__call__` | `lsms_library/feature.py` at 1455 | Stack the country results | `bench/feature_audit/README.md` |
| `Country._add_market_index` | `lsms_library/country.py` at 5267 | Prefer the household value when available | `tests/test_gh1440_cold_market_loader.py` |
| `_normalize_dataframe_index`, `most_complete_row`, `grain_reports` | `lsms_library/country.py` at 16295, 16002 and 14788 | Select an observed row in Côte d’Ivoire 2018–19 and record conflicts. The separate `_collapse_to_cluster_grain` route also calls the selector at 15987. | `tests/test_gh323_grain_contract.py` |
| `cluster_reduce` | `lsms_library/countries/Albania/_/albania.py` at 312 | Reduce to one row per sampling unit | `tests/test_albania_cluster_features.py` |

## §3 Definitions and conventions in force

See [STANDING §3](STANDING.md), `CLAUDE.md` and
`lsms_library/data_info.yml` at 115, 738–747 and 909–985 for the
cluster index, interview residence, household settlement type and cluster
fields. These sources under `lsms_library/countries/` determine the examples.

- `CotedIvoire/_/CONTENTS.org` at 66–74, 310–329, 395–401, 509–520 and
  1882–1889. The CILSS weight files use `REGION`. The two EHCVM household
  covers supply `s00q01` and `s00q04` separately. The 2018–19 cover has
  two settlement answers in one cluster.
- `Albania/2002/_/cluster_features.py` at 34 and the corresponding scripts
  for 2003 at 46, 2004 at 70–129 and 2005 at 34. The 2004 source links
  back to the original sampling unit.
- `Timor-Leste/2001/_/data_info.yml` at 64–77 and
  `Timor-Leste/2007-08/_/data_info.yml` at 94–107. See also
  `Timor-Leste/_/CONTENTS.org` at 245–250 and 275–288 for the ten later
  domains and the distinction between `region` and `strata`.
- `Azerbaijan/1995/_/data_info.yml` at 35–65 and
  `Azerbaijan/_/CONTENTS.org` at 13–20 and 111–123. The latter supersede
  the assertion at 319–322 about unavailable geography.
- `India/1997-98/_/data_info.yml` at 18–25 provides a comparison with
  both `Region` and `District` and no cluster settlement field.

## §4 Invariants and assumptions

[STANDING §4](STANDING.md) applies. Keep the CILSS prefixes, the current
2021–22 case correction, each household's cover answer and both EHCVM
strata in the mixed cluster (#1575, #1697). Retain the observed-row rule
and warning (#871), the 2004 Albania exclusions and the released
Timor-Leste codes. Keep Azerbaijan's `Rayon` separate. Sampled points
alone cannot establish the sampling frame.

## §5 Reuse decision

Use `Feature`, `Country` and the current market lookup unchanged. Verify
the public examples with small aggregate checks in
`tests/test_cluster_geography_by_wave.py`. The existing tests for #1575
and #1577 check strata and source declarations. They do not exercise
these cross-wave label collisions or compare a household market with
the cluster classification.

## §6 Open questions for the human

A survey key would be needed to expand C, E and W in 2001. The held
dictionary has no value labels for `region` and a text search in the
DDI, questionnaire and poverty assessment found no explicit key. A
cross-country inventory and any metadata design remain separate (#2619).

### Phase 3 — verification

- Guide groupings and country notes — OK (§§2–4). Group on country and
  wave and keep district parents. The public examples preserve the
  distinction between household and cluster settlement labels.
- Source and aggregate tests — OK (§§3–5). They cover label counts, code
  collisions, missing settlement fields, household weights and strata,
  the conflicting group and the reported loss. No producer or reader
  changes are required.
