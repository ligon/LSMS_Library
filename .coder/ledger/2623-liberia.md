# Liberia NHFS enumeration areas and household markets (#2623)

Search tier was ripgrep and Git. The GitNexus index was unavailable.
Paths below are relative to `lsms_library/` at `2b12346ce6` unless noted.

## §1 Task

Use the full 2018–19 National Household Forest Survey enumeration area
consistently in Liberia's `sample.v` and `cluster_features` index. Check
direct joins, inherited keys and Region, County and Rural markets through
Country and Feature. Preserve the survey universe and household answers.

## §2 Existing machinery

| Symbol | Source | Decision and tests |
|---|---|---|
| `Wave.column_mapping`, `df_data_grabber`, `format_id` | `country.py:2657`, `local_tools.py:2922,4797` | Reuse on the cluster index. Bind the same scalar formatter on the sample column, as in `countries/Niger/2018-19/_/mapping.py:880`. Check both paths in `test_gh2623_liberia_ea.py`. |
| `Wave.cluster_features`, `_collapse_to_cluster_grain`, `most_complete_row` | `country.py:3813,15933,16002` | Retain all cover rows until the existing #323 audit and #871 selection. See the grain contract and most-complete-row tests. |
| `_join_v_from_sample`, `_add_market_index` | `country.py:5017,5267` | Keep household keys and market precedence. See the #819 and #1909 tests. |
| `legacy_locality` | `transformations.py:5819` | Exercise its exact string join as well as the normalized market route. |
| `_normalise_sample_weights` | `country.py:14064` | Compare every served weight to the within-wave normalization of the released weight. |

The earlier `fix/323-liberia` work at `83e536d890` identified the full key
and the formatting problem. The July 27 branch audit in
`slurm_logs/BRANCH_AUDIT_2026-07-27.org` records why the proposed
aggregation design was rejected. The source correction can stand alone.

## §3 Definitions and conventions

Use `STANDING.md` §3, `CLAUDE.md` lines 517 and 1051, `data_info.yml`
“Join v from sample”, and `countries/Liberia/_/CONTENTS.org` “Sub-samples,
strata and oversamples” and “Two analysis units in one wave”. Liberia's
`_/sampling.yml` records the abandoned strata and `_/population.yml`
records the forest-proximity restriction.

## §4 Invariants and source checks

In addition to `STANDING.md` §4, check the household and community cover
questionnaires (PDF pages 1 and 2) and the section 1 files. The community
dictionary describes `ea_unique` as the full EA code. The household file
has 250 nonempty EAs with 10–13 households each. The 32 local `ea_code`
values mix different EAs in 18 groups. Nine full EAs each contain multiple
local codes. A county, district, clan and local-code tuple gives 258 groups.

The 245 community EAs agree with the corresponding household codes for
region, county, district, clan and weighting domain on all 2,928 matched
households. Keep the 58 households without a community interview too.
The three weighting domains, five cover regions and 15 counties have
different meanings.

## §5 Reuse decision

Change the two declarations together. A bare rename on `sample` would
stringify a float with a decimal suffix. #819 normalizes downstream joins
but the sample column itself and the direct `legacy_locality` join also
need the index spelling. A wave-local `v` delegates to `format_id`.
No new reduction, enrollment rule or cache policy is needed.

## §6 Decisions

The maintainer approved the full rekey after the comparison. Rebuild
old household joins on `(i,t)` as documented in the country notes. An
old cluster-only result requires a rebuild from its household inputs.

### Phase 3 verification

- `sample.v` and `cluster_features.v` are OK under §2 and §4. The private
  comparison kept all 2,986 households, increased direct matches from
  1,681 to 2,986 and removed the mixed-group warnings. All five new tests
  failed on unchanged source and passed with the corrected key.
- `mapping.v` is OK under §2 and §5. Both public APIs matched the household
  cover on all nine household tables for all three market choices.
  Sample Region and County discrepancies fell from 1,991 and 2,481 to zero.
  No household Rural label or normalized weight changed.
- The config and notes are OK under §3 and §4. Household row counts and
  all fields except the corrected geography matched the prior outputs.
  Only the served NHFS wave acquired a new wave fingerprint.
