# GH #2052 — PIHS 1991 household raising factors

Search used Git and ripgrep at `60ea6d443`. The shared ledger skill was
unavailable. Use [STANDING.md](STANDING.md), the repository ledger template
and the add-feature, sample and cross-country Feature skills.

## §1 Task

Deliver the one producer weight in both declared columns of Pakistan's
1991 `sample`. Keep every household and all geography from the existing
outer join. The maintainer approved eligibility via F01A alone.

## §2 Existing machinery

Paths below are relative to `lsms_library/` unless prefixed with `tests/`.

| Existing code or evidence | Contract and relevant tests |
| --- | --- |
| `countries/Pakistan/1991/_/data_info.yml:16–41,128–134`, `_/mapping.py` in that wave | The cover supplies `v`. REGIONS supplies `Rural` and `strata`. The roster uses `hid`, `pid` and `clust`. See `tests/test_gh1577_asia_strata.py:155`, `tests/test_pakistan_cluster_features.py:138,227`, [#1577](1577-asia-served-strata.md) and [#323](323-pakistan.md). |
| `country.py:3413,3517,3549–3552` | The YAML loader runs a wave table hook after merging and indexing. Malawi 2016–17 uses a sample hook. No existing Pakistan transform or general function in `transformations.py` links these sources. |
| `local_tools.py:1211,2419,4798`, `source_access.py:109`, `country.py:2565,6939` | Reuse `get_dataframe` and `format_id`. Nested `file:` declarations outside `dfs` are hook dependencies for `sources.uses()` and both cache hashes, as in GhanaLSS 2005–06 `interview_date`. |
| `country.py:6594,14148`, `feature.py:1697–1801` | [Weight normalisation](weight-normalisation.md) and `tests/test_sample.py:479–629` cover the read-time scaling. The old exemption at lines 43–50, 276–284 bypasses the column check. |

## §3 Definitions

Follow STANDING §§3–4, CLAUDE.md “sample() and Cluster Identity”,
`data_info.yml:909`, `countries/Pakistan/_/sampling.yml` and the sample
skill's “Two weight types”. PIHS is one cross-section. The second weight
column carries the same values and makes no longitudinal claim.
See Pakistan's `_/CONTENTS.org` under “Province codes in sample” and
“PIHS raising factors and native records”.

## §4 Invariants

- All 4,967 cover or region households survive. Keep the 204 missing
  province and residence codes and the ten missing clusters.
- Each person belongs to one household with one roster cluster. Each
  covered cluster has one positive integer factor. Keep 88. Only the
  verified terminal DOS marker can be discarded.
- In the sample, 4,791 households have a factor, including the ten without
  a cover cluster. Leave 175 outside the roster and one roster household
  with an uncovered cluster blank. Both roster-only households stay out.
- The Wave and both parquet tiers carry producer values. Country and
  Feature use the within-wave nonmissing mean. The private replay must
  check values by household and compare the missing masks.

## §5 Reuse decision

Keep the YAML outer join. Extend the wave formatter with a validated
household-to-cluster lookup and an indexed projection of WEIGHTS.DAT.
A third outer merge would add households, a merge on the cover cluster
would miss valid links, and a person-grain merge would multiply rows.
Reuse the sanctioned readers, cache gates, canonical formatting and
normalisation. The expenditure archive corroborates the link and stays
outside the build. No change to the general DAT reader (#2053).

## §6 Open questions

The eligibility decision is settled. Private source replay belongs to
the coordinator. No exclusion follows from the narrower expenditure
analysis or from the report and roster counting different numbers of people.

### Phase 3 — verification

- **OK (§§2, 4)** — `weight_sources` lists the two additional existing
  files. `test_sample_inputs_include_both_hook_dependencies` sees all four
  sources. Changing either extra source fingerprint moves both sample
  hashes. The wave module and YAML also invalidate the other four Pakistan
  tables at both tiers, as expected under CLAUDE.md “Cache Behavior”.
- **OK (§§2, 4, 5)** — `_integer_pairs`, `_cluster_weights` and `sample`
  validate the source keys and factors and project onto the existing index.
  The cold and warm tests in `tests/test_pakistan_sample_weights.py` start
  separately from Wave, Country and Feature. Each reads every source once
  and checks both stored scales. Corrupt, missing and ambiguous inputs
  have separate regression tests.
- **OK (§§1, 3, 4)** — Both weight columns are required in the scheme and
  nullable in the rows. The country note records the approved population.
  Only Pakistan left `NO_WEIGHT_COUNTRIES`. The scoped suite passed 51
  checks with 97 source-dependent skips. A separate full-size synthetic
  rehearsal passed 14 applicable `TestSample` checks and 17 diagnostics.
- **Held data pending (§4)** — The coordinator's private replay checks the
  source projections, both copies of the factors, the expenditure comparison,
  every missing cell and both public routes. The uncredentialed rehearsal
  establishes the checks' behavior only.
