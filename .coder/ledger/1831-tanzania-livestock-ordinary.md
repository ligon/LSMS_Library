# #1831 | Tanzania ordinary livestock publication

**Search tier:** local Git and ripgrep. Inherits [the standing ledger](STANDING.md).

## §1 Task, restated

On pending #1929 source `78abe02ecca43c182a597038717248457f0e399b`
(tree `e22882c7f0433bf53ff4a3bf9e4cca5607c95ce8`), test whether an ordinary
2019-20-only positive `Country.livestock()` result can replace the exact
same-key 2019-20 + 2020-21 Country artifact. Repair only a confirmed overwrite
from the two reviewed modern stock Make leaves. This is not a livestock
estimator, panel update, strict Make repair, or closure of #1831.

## §2 Existing machinery

| Anchor | Role and prior tests |
|---|---|
| `country.py:_table_cache_hash`, `_read_l2_country_cache`, `_aggregate_wave_data` | #891 key and completed-wave coverage/union. See `test_gh891_wave_subset_cache.py` and `test_gh1831_ordinary_country_generation.py`, including both manual/no-Repo and local no-stage Repo routes. |
| `country.py:_wave_leaf_make_digest`, `_owned_wave_contract`, `_OwnedWaveScope` and `Tanzania/_/data_scheme.yml:Independent Wave Leaves` | Recognize exact Make text and per-folder scripts, and retain a decoded invocation-owned Wave artifact. `test_gh1831_tanzania_crop_publication.py` exercises this in stock generated Stata, with a Country writer checkpoint. Do not reuse crop's old-alias/answer-only exceptions. |
| `country.py:finish_ordinary_waves`, `_country_publication.py:publish`, `local_tools.py:to_parquet` | Check the opening key and, when admitted, preserve an incumbent whose coverage the candidate would discard. See the [coverage](1831-ordinary-country-coverage.md) and [generation](1831-ordinary-country-publication.md) ledgers and tests. |
| Tanzania `_/Makefile`, modern `_/livestock.py` scripts, `_/tanzania.py:livestock_for_wave`, `_/categorical_mapping.org:harmonize_species` | Real physical leaves, reported stock and transaction counts, code 7 maps to Goats in both releases. Reuse the existing producer, reader, writer and categorization. |
| `country.py:_tanzania_private_livestock_make`, `Tanzania/_/livestock.py` | Separate strict Country Make prepared-prerequisite policy. See [#1288](1288-tanzania-livestock-prepared-make.md), `test_gh1288_tanzania_livestock_prepared_make.py` and `test_gh1287_tanzania_concatenator_refusal.py`. Not ordinary publisher authority. |
| `test_gh1196_parquet_index_policy.py:_exact` | Compare isolated cold and replay frames, including axis storage, order, values and attrs. |

## §3 Definitions & conventions in force

- Per [STANDING §3](STANDING.md), `CLAUDE.md` and `data_info.yml`:
  keep declared grain, normal finalization, and wave-independent generation.
  The livestock schema names `(t,i,animal)`; Country orders this as
  `(i,t,animal)` and does not attach Sample or `v`.
- Tanzania `CONTENTS.org` (survey design, panel design, #114 WAITING/LOGBOOK):
  2019-20 SDD owns uppercase `LF_SEC_02.dta` with `sdd_hhid` and the
  Extended Panel. 2020-21 NPS Y5 owns lowercase `lf_sec_02.dta` with
  `y5_hhid` and the Refresh Panel plus urban booster. In the four older
  logical waves in one physical `2008-15` folder, UPD back-casts ancestors
  under Round-4 descendant UPHIs, many-to-many with round-local `r_hhid`.
  The #114 residual is silent exact-copy removal in old food at the Wave
  boundary. It does not authorize an old livestock enrollment or ID change.
- A manifest names completed requested waves, not observed row count. The
  hypothesized failure is a same-generation write losing existing coverage,
  not incorrect values in either completed caller.

## §4 Invariants & assumptions

- Inherit [STANDING §4](STANDING.md). Only generated data with separate
  config, managed data, cache and temp roots. No data providers or real data.
- Reproduce with unmodified released leaf commands and inputs at the final
  Country write boundary, no sleep. Each invocation starts without a Country
  incumbent. Check the exact publisher artifact before and after the second
  release, and check cold and fresh warm typed results independently.
- Do not change ID walks, species, leaf inputs, explicit Make, override,
  no-cache, configured-stage, unsupported-platform or old-owner behavior.

## §5 Reuse decision

Reuse the existing key, manifest, Wave ownership gate and cooperative Country
publisher. If stock reproduces, extend just the declarative independent-leaf
registry with the two exact producer pins and existing operational Make
digest, if sufficient. Add only narrowly scoped generated regressions.

## §6 Open questions

None blocking reproduction. Acceptance on the post-#1929 authority and any
other #1831 producer or mode remain with the coordinator.

### Phase 3 — verification

- **OK (§2, §4, §5):** At the real serialization boundary, stock manual
  and local no-stage Repo builds both lost the same-key wider file. Exact
  cold comparisons still passed for both callers and the pre-release warm
  read. Only after the late write did the wide read reach the Wave trap.
- **OK (§2, §5):** The pinned registry entry alone makes both planned
  modern outputs eligible under the existing receipt and publisher code.
  The late caller still gets its typed answer. The earlier wider manifest,
  inode and bytes survive, and fresh wide reads use them without descent
  or writes. The complete Tanzania registry remains a cache-key input, so
  this edit can also invalidate other Tanzania table caches.
- **OK (§3, §4):** The tested public grain, distinct invented crosswalks,
  reported values, absence of `v` and no Sample access are unchanged.
  Serial union, unknown leaf, custom Make, no-cache and explicit prepared
  Make are separate controls. No claim for a plan including UPD, configured
  stages, mixed publishers, or other platforms.

## Mixed old/modern continuation on 16835ad8

The exact #1932 composition loses a valid same-key six-visit Country cache
when the ordinary `[2008-09, 2019-20]` caller reaches publication second.
The sealed local no-Repo and no-stage Repo tests show correct caller rows,
a six-to-two coverage reduction and replaced bytes/inode. A modern-only
late caller preserves the same wide incumbent on the same pin. This is an
ordinary publication defect, not proof of a livestock producer or rows in
UPD. The earlier positive-only `CONTENTS.org` claim remains accurate for
that checkpoint; this continuation does not change a scientific contract.

Reuse the existing ordinary crop alias guard and its distinct ownership
provenance for only the crop and livestock stock table declarations. Require
an exact explicit absent physical cohort, regular extant UPD config directory,
no YAML or livestock script (even absent/symlink future variants), no logical
mask/remap, stock paired Make graph and no live/uncertain configured stage
on the old folder/group or requested build scope. Existing modern retained
invocation ownership must provide a nonempty result before an absent label
can be neutral in cooperative publication. Recheck opening key and current
alias authority at preparation and the in-lock publication check.

Do not opt an all-UPD livestock request into crop's private answer-only Make.
Preserve both typed outputs, public index/science, existing Stage handling,
explicit Country Make, no-cache and other tables. No proposal to enroll plot
features, inputs or labor. Use the real two-mode generated default-vs-mixed
checkpoint and covered raw-free warm. Check invalid old YAML, script or alias,
configured live Stage and alternate Make, and preserve crop's existing
regressions. Shared builder edits may rekey outside Tanzania; do not bypass
or exclude them. A key census is not an actual rebuild or native validation.
