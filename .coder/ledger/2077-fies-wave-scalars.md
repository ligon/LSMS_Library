# Prior-Art Ledger — #2077 · GhanaLSS and Malawi FIES cache types

2026-12-16 · ripgrep + git floor at dbc727c02. Inherits [STANDING.md](STANDING.md).

## §1 Task, restated

Preserve the eight mapped `food_security` responses and `FIES_score` as
nullable booleans and integers through a direct Wave build and parquet read.
The affected instruments are GLSS7 2016–17, IHS4 2016–17 and IHS5 2019–20.
Keep the existing respondent keys, answer meanings, scores, source access
and Country and Feature results. Malawi IHPS 2013–14 is a control.

## §2 Existing machinery

| Symbol | Location at base | Purpose and coverage | Decision |
| --- | --- | --- | --- |
| `_fies_item`, `FIES_score` | `GhanaLSS/2016-17/_/mapping.py:26–60` | Map yes, no and nonresponse and count affirmatives. The GH #323 test covers the source key. | Reuse without changes. |
| `_fies_yesno`, `fies_yesno`, `fies_score` | `Malawi/{2016-17,2019-20}/_/mapping.py:53–80` | Map the eight items and score. The GH #1278 tests cover the 2019–20 namespace. | Reuse without changes. |
| `Wave.column_mapping`, `Wave.grab_data` | `lsms_library/country.py:2453,2955–3014` | A table hook follows extraction and scalar mappings. | Use the existing hook point for the three affected waves. |
| `food_security` | `Niger/2021-22/_/mapping.py:105–119` | Uses pandas nullable item and score types before caching. | Reuse the dtype convention. |
| `to_parquet`, `_enforce_declared_dtypes` | `lsms_library/local_tools.py:4355,4421–4444`, `lsms_library/country.py:12612` | Untyped object columns can become strings. Country applies declared types later. | Leave shared code untouched. |
| `_input_hash`, `_table_cache_hash` | `lsms_library/country.py:2190,6137` | A wave mapping edit invalidates old stamped builds. | Check the old-to-new transition. |

Country paths here are under `lsms_library/countries`.

## §3 Definitions & conventions in force

- The public single-wave access pattern follows `docs/guide/country.md`
  and `STANDING.md` §3. The declared columns are in the `food_security`
  entries of `GhanaLSS/_/data_scheme.yml:241–259` and
  `Malawi/_/data_scheme.yml:100–117`.
- See `GhanaLSS/2016-17/_/data_info.yml:78–132` for GLSS7 section 9C,
  `Malawi/2016-17/_/data_info.yml:189–248` and
  `Malawi/2019-20/_/data_info.yml:197–240` for module T, and
  `Malawi/2013-14/_/mapping.py:21–58` for the earlier item order.

## §4 Invariants & assumptions

- Follow `STANDING.md` §4. GhanaLSS uses the complete `hid`, including
  110 trailing forms with missing `clust` and `nh`. Earlier section 9C
  files have another purpose (`GhanaLSS/_/CONTENTS.org:4627–4638`).
- Preserve the cross-sectional `cs-17-` and `cs-19-` prefixes. The shipped
  2016–17 panel extract stops before the battery
  (`Malawi/_/CONTENTS.org:2930–2948,5609–5648`).
- Per §2, a completely unanswered form has a null score. A negative
  with no affirmative answers gives zero, even if other items are missing.
  Keep keyed empty forms at Wave and preserve the separate all-empty
  filter at Country (`country.py:5849`).

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Item meanings and scores | Reuse | The current scalar functions already produce the desired values. |
| Pre-cache types | Extend | A table hook can cast just the nine named columns after scalar mapping. Explicit dtypes also cover entirely missing columns. |
| Cache-path test | New | Existing key and namespace tests do not compare all item and score dtypes on direct Wave calls. |

## §6 Open questions for the human

None. Changes to score definitions or the general cache policy are outside this issue.

### Phase 3 — verification

- Three `food_security` table hooks — OK (§§2–5). Each casts the nine
  existing scalar results. All 37,890 Wave keys and scores match the
  source, with 189,985 yes, 111,907 no and 1,228 missing items. Country
  and Feature preserve the 37,770 retained rows plus the 4,000 rows of
  the unchanged 2013–14 control.
- `test_scalar_fies_wave_cache` — OK (§§3–5). The six cases covering mixed
  and entirely unanswered forms failed on the original Wave types.
  All six and the GH #323 and #1278 key tests passed after the changes.
- Existing cache inputs — OK (§§2, 4). The three affected stamped Wave
  caches and two Country caches rebuilt on ordinary access. The 2013–14
  Wave cache remained fresh and byte-identical. Mapping edits moved 54
  of 179 Wave fingerprints and all 48 Country fingerprints in the two
  registries. Both feature audits had two passes and three identical
  warnings for earlier GhanaLSS sample strata and pooled populations.
- Malawi’s later numeric fallback — CONTRADICTION (§§2, 4) tracked
  separately in #2078. The extract labels 1 as no and 2 as yes.
  The helper interprets unlabelled digit strings in the opposite order.
  All 382,096 observed helper calls in the two public source builds used
  labels or missing values. The fallback is unchanged here.
