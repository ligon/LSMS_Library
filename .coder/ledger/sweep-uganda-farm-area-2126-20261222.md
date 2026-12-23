# Uganda 2018-19 unchanged-household area carry, brought up to development (issue #2126)

Continues `.coder/ledger/sweep-uganda-u15-20261220.md` (design, prior art,
invariants, consumer census), which stays as written. This file records the
merge with development, what was measured again, and the PR body.

- Branch `sweep/uganda-farm-area-2126-20261222`, started at `b6036fb80`.
- Development merged: `48660b937`, as `0253925ec`. Code head measured: `0bea19d62`.
- Search tier: `rg` and git (no GitNexus).
- Why it was held: only "the PR opens after #2206 merges". #2206 is in
  development (`3180b91e9`). No other reason was found in the old ledger,
  DECISIONS.org or the handoff note.
- Ruling: DECISIONS.org G11 (2026-12-20), issue #2126's second comment.
- Idiosyncrasy that bears (Uganda CONTENTS.org): 2018-19 preloads an unchanged
  parcel's size from 2015-16 and does not release it; `GSEC1.t0_hhid` is the
  only link between the two waves' households.

## The merge

| file | conflict | resolution |
|---|---|---|
| `transformations.nb_plots` | this branch drops Farm-level rows; development counts distinct plots, a missing key once per row (#2097) | Farm-level rows leave first, then development's count on the rest; `attrs['farm_level_excluded']` kept |
| Uganda `CONTENTS.org` | both sides appended | this branch's entry, then development's two of 2026-12-21 |

Checked beyond the text: `quantity_audit._screen_cells` merged cleanly and
development's additions there are for `crop_production`; none of the entries
development added to Uganda `missing_codes.yml` names a source of the carry;
the 2018-19 leaf pin equals the script's sha256; `Feature('plot_features')`
now fills `season` with `unknown_season`, on the 892 rows as on every other
Uganda row.

One addition (`0bea19d62`): the build report and its warning now count parcels
as well as households, because the ruling asks for the unlinked parcels to be
counted. 2,014 of 3,662. No served value moves.

## Measured (n0175, private data roots, base `48660b937`, head `0bea19d62`)

Scripts: `scripts-ug2126/` and `scripts-ugr/{measure,hashprobe,u15_probe,u15_cf}.py`;
outputs: `out/ug2126/`, all under `/global/scratch/users/ligon/tmp/sue-compute/`.

**Uganda, cold, 29 tables.** 28 frame-equal. `plot_features` 42,593 -> 43,485
rows: 892 Farm-level rows, the other rows frame-equal, `Derivation` NA on them.
Each arm was built in two private roots (the tables split between two steps).

| 2018-19 | base | head | 2026-12-20 ledger |
|---|---|---|---|
| Farm-level rows | 0 | 892 | 892 |
| area carried (ha), parcels of 2015-16 | | 1,280.96, 1,648 | same |
| `farm_size` households | 763 | 1,566 | same |
| `farm_size` total (ha) | 727.30 | 2,008.26 | same |
| households gaining a `farm_size` | | 803 | same |
| households whose `farm_size` rises | | 89 | same |
| `nb_plots` households / plots | 2,664 / 5,799 | 2,664 / 5,799 | same |

- `farm_size` and `nb_plots` are identical in the other seven waves.
- `yield_kg` (27,755 rows) and `fertilizer_rate` (506) are frame-equal.
- Site Q: the same 11 parcels named (7 / 1 / 3), none Farm-level; the same 11
  with the skip disabled, so on today's data the skip is a guard.
- `derivation_inputs`: 1,648 rows, 892 households, largest difference from the
  served area 0.0. A warm read in a fresh process equals the cold frame.

**The other 22 countries with `plot_features`.** Built cold at base; head read
the same roots warm, which is valid because none of their hashes moves. The
base also read them warm, so the warning sets compare like with like (against
the cold base pass, six countries lack the build-time warnings a warm read does
not raise, and the script could not compare Cote d'Ivoire). No
country serves a Farm-level row. In all 22 the frame, `farm_size`, `nb_plots`,
the Site Q reports and the warnings are equal. The one difference is the new
attribute on `nb_plots`' result, `{'rows': 0, 'households_lost': 0}`.

**Hashes.**

| | base -> head | control: a no-op in `food_kg_factors` at head |
|---|---|---|
| `_table_cache_hash` | 30 of 572, all Uganda | 78 (Ethiopia 26, GhanaLSS 22, Uganda 30) |
| `Wave._input_hash` | 240 of 2,398, all Uganda | 524 (130 / 154 / 240) |
| `build_transforms_fingerprint` | 0 of 47 | 0 |
| `framework_imports_fingerprint` | 0 of 38 | 3 |

Ethiopia and GhanaLSS do NOT re-warm: the closure their scripts import holds
the kilogram ladder, not `nb_plots`, and `farm_size` changed in its docstring
only. Uganda is 30 / 240 where the old ledger has 28 / 224 because development
added two tables (`labor`, `members_present_last7days`), eight waves each.

**Where the counts land.** In the 2018-19 wave parquet's metadata (the
`attributes` entry of the pandas block; `get_dataframe` restores it) and in the
make child's `UnchangedCarryWarning` on a cold build. Not in the country parquet
and not on `Country('Uganda').plot_features()`, cold, warm or for one wave. See
round 2, which adds the count to `attrs['derivations']`.

## Tests

- `tests/test_gh2126_uganda_unchanged_carry.py`: 21 tests, 2 of them on held
  data (both pass). New here: one frame with Farm-level rows, a plot repeated
  over seasons and missing keys; the parcel counts.
- `test_uganda_invariance` after a build of every table: 65 passed, 0 skipped;
  `check_uganda_invariance.py --complete`: 65/65, 325/325, PASSED.
- Suite (347 files, `-n 4 --dist=loadfile`, private root): 11,607 passed, 190 skipped, 8 xfailed, 0 failed over 347 test files.
  Most skips are for tables not cached in that root; the Uganda ones were run
  against the full Uganda build: 90 passed, 0 skipped.
- Mutants (this file and `test_gh2097_tanzania_nps_plot_features.py`):

| mutant | tests failing |
|---|---|
| M1 `nb_plots` keeps Farm-level rows | 2 |
| M2 Site Q skip off | 2 |
| M3 `count_differs` gate off | 3 |
| M4 no `Derivation` stamp | 1 |
| M5 `unchanged_parcel_has_area` gate off | 3 |
| M6 `parent_shared` gate off | 4 |
| M7 `nb_plots` counts rows, not plots | 3 |
| M8 `nb_plots` drops rows with no plot key | 2 |
| M9 every unchanged parcel counted as left without an area | 1 |

## Round 2 (2026-12-22): the parcels the carry does not reach are keyed

Asked by the coordinator, to complete ruling G11 ("counted in a warning and
attrs"). The key name is the coordinator's choice, not a ruling:
`Uganda::plot_features::unchanged-parcel-area-not-carried`. Development merged
again first: `27ce8818b`, as `82f0d079c`, no conflict. Code: `11a075944`,
corrected by `4ef4a2512`.

**Does the registry allow a key on a missing value?** Yes. The loader refuses
none, and `Nigeria::plot_features::gps-floor-withheld` already marks a plot kept
with `Area` NA on this same table (the canonical `Derivation` note names that
case); also `Uganda::household_roster::age-99-unknown` and
`Ethiopia::crop_disposition::kgs-zero-withheld`. One difference: those withhold
a value the release holds, and here the release holds none. The rule text says
so, and says no value is constructed.

**2,012 rows, not 2,014.** The first version keyed all 2,014 and served two rows
more than before. Two parcels of one household have no answer in any served
column; `_finalize_result` drops such rows (12 in this wave) with
`dropna(how='all')`, and a key makes the row non-empty. `nb_plots` rose by 2
plots and 1 household. They are now left unkeyed; `derivation_inputs` returns
them, and the build report counts them (`unchanged_parcels_left_na_no_answer`).
This is a trap for any key on an NA row.

An unchanged parcel that 2018-19 serves an area of its own is never keyed, and
no longer counts as left without one (none today; the synthetic frame has one).

| reason | parcels | households |
|---|---|---|
| count_differs | 1,575 | 739 |
| parent_has_no_parcels | 187 | 134 |
| some_parcel_changed | 185 | 115 |
| no_tracking_key | 60 | 37 |
| parent_shared | 5 | 3 |
| parent_parcel_without_area | 2 | 1 |

**Consumers of `Derivation`.** Census by `rg` over `lsms_library/*.py`, then
measured on the real frames with and without the key:

| consumer | reads the key on `plot_features`? | result |
|---|---|---|
| `farm_size`, `nb_plots`, `yield_kg`, `fertilizer_rate` | no | frame-equal, attrs equal |
| Site Q, both tails | no | the same 11 parcels / 0 |
| purchase-gap donor and suspect-lot classes, `median_price_valuation`, `food_audit`, food coverage | `food_acquired` keys only | not reached |
| `transformations` survey-kg wave count | needs `Quantity_kg` | not reached |
| core and `Feature` grain collapse | unions keys on the additive branch; never votes otherwise | index unique, no collapse |
| `diagnostics` constant-column check | `Derivation` exempt | unchanged |
| registry drift tests | both directions | pass |

**Measured** (cold at `4ef4a2512`; base frames built at `48660b937`, valid for
`27ce8818b` because all of Uganda's hashes are equal at the two).

- 28 of 29 tables frame-equal to base. `plot_features`: 43,485 rows as in round
  1; every column but `Derivation` equal to round 1's frame; `Derivation` moved
  on 2,012 rows, all NA before, none with an `Area`.
- `attrs['derivations']`: 2,012 and 892 on a cold read, a warm read in the same
  and in a fresh process, a one-wave read, and through `Feature()`.
- Hashes against `27ce8818b`: 30 of 575 table and 240 of 2,411 wave, all Uganda;
  0 of 48 `build_transforms_fingerprint`; 0 of 38 `framework_imports_fingerprint`.
- Invariance: 65/65, 325/325, PASSED.
- Tests at `4ef4a2512`, 253 files (this branch's, derivations, invariance, every
  Uganda file, every file that touches `plot_features`): 7,637 passed and 25
  skipped in one run, 189 passed in another; 0 failed. The full 347-file suite
  was not repeated after `0bea19d62`.
- The held tests with the stamp reverted: 3 of 4 fail (the fourth tests the carry
  alone). Mutants, all caught: M1-M8 above repeated here, and

| mutant | tests failing |
|---|---|
| N1 no stamp | 2 |
| N2 keys a parcel that has an area (replaces M9) | 5 |
| N3 keys the carried households' parcels too | 3 |
| N4 every reason the same | 1 |
| N5 wrong key name | 3 |
| N6 keys the unanswered parcels | 1 |

## Merge-tree (at `11c37c6f8`, all clean)

GitHub development `27ce8818b` (merged here; still its tip), agw-ehcvm-malawi
`beb00a861`, crop-disposition-value `d7d874a7d`, agw-uganda-income-pointer
`28032d0c7`, framework-small-fu `1c0216013`, missing-code-followup `dd37858dc`,
crop-kg-step2 `1e1f7f3c0`, agw-small `27b9aad41`, person-keys-2295 `7a89b22d6`,
tanzania-residence-2290 `19246c37d`.

## Residual for #2126 (draft)

Suggested: narrow #2126 to this when the PR merges.

> **Title:** Uganda 2018-19: 909 new or resized parcels, and 2,014 unchanged ones, still have no area
>
> The carry (PR pending) serves the 2015-16 total for 892 households whose
> parcels all "remained the same". Two groups are still without an area in
> 2018-19 `plot_features`, so `farm_size` is still too low or missing for their
> households:
>
> 1. **New and resized parcels.** 909 of 2,149: new 675 of 1,740, increased 131
>    of 274, decreased 103 of 135. They sit in 644 households. The questionnaire asks these
>    parcels for a size, so the carry's reason does not apply to them. Not
>    yet checked: whether the release holds the size under another variable or
>    file, or whether the interview left it blank.
> 2. **Unchanged parcels the carry does not reach.** 2,014 of 3,662, in 1,029
>    households. By the first condition each household fails: parcel count differs
>    from 2015-16 739, no 2015-16 parcels 134, a parcel changed size 115, no
>    tracking key 37, shared 2015-16 household 3, a 2015-16 parcel without an
>    area 1. The ruling leaves these NA.
>
> A household can be in both groups. Counted on the built 2018-19 wave table, 2026-12-22.
>
> To do: look for the 909 sizes in the release and the questionnaire; if they
> are not there, record that and close.

## Draft PR body

Title: Uganda 2018-19: carry an unchanged household's 2015-16 farm area (#2126)

Addresses #2126 (the 909 new or resized parcels without an area, and the unchanged parcels the carry does not reach, remain; residual drafted)

In 2018-19, UNPS asked whether each parcel's size had changed and, where it had not, carried the 2015-16 size forward on the form without releasing it. Those 3,662 parcels are served with `Area` NA, so `farm_size` misses them. As ruled on 2026-12-20, a household whose parcels all stayed the same now gets its 2015-16 total area on one `plot_features` row, `plot_id='Farm-level'`. The unchanged parcels of every other household stay NA, and are now marked and counted.

**What a user sees**

| Uganda 2018-19 | before | after |
|---|---|---|
| `plot_features` rows | 5,799 | 6,691 (892 `Farm-level`) |
| households with a `farm_size` | 763 | 1,566 |
| total `farm_size` | 727.3 ha | 2,008.3 ha |
| plots counted by `nb_plots` | 5,799 | 5,799 |

- 803 households gain a farm size, and 89 that had one from new parcels get a larger one.
- The unchanged parcels keep their own rows with `Area` NA, so nothing is counted twice.
- `Derivation` has two new keys, both counted in `attrs['derivations']` on every read and through `Feature()`:

| key (`Uganda::plot_features::...`) | rows | `Area` | `derivation_inputs(key)` returns |
|---|---|---|---|
| `unchanged-household-carry` | 892 | the carried total | the 1,648 parcels of 2015-16 behind it |
| `unchanged-parcel-area-not-carried` | 2,012 | NA | the 2,014 parcels, each with the reason its household was refused |

- The second key marks a missing value, not a constructed one: the form carried the size forward, the release omits it, and the household could not be linked safely. `Nigeria::plot_features::gps-floor-withheld` is used the same way.
- **The name `unchanged-parcel-area-not-carried` was not ruled and can be changed in review.** The ruling asks only that these parcels be counted in a warning and `attrs`.
- The key is on 2,012 rows rather than 2,014. Two parcels of one household have no answer in any column. The library already drops such empty rows on read; a key would bring them back and add two plots to `nb_plots`.
- `nb_plots` and Site Q skip `Farm-level` rows of `plot_features` in every country. Only Uganda has any. `nb_plots` reports the number skipped in `attrs['farm_level_excluded']`.

**Which households.** 1,921 have an unchanged parcel, and 892 carry an area. All of these must hold:
- `GSEC1.t0_hhid` names a 2015-16 household with parcels, and no other 2018-19 household names the same one.
- Every parcel held in 2015-16 is unchanged, and their number equals the 2015-16 count.
- Every 2015-16 parcel has an area.
- No unchanged parcel has an area of its own in 2018-19. This last condition is not in the ruling; it prevents double counting and refuses no household today.

The other 1,029 households, by the first condition each fails:

| reason | parcels | households |
|---|---|---|
| parcel count differs from 2015-16 | 1,575 | 739 |
| no 2015-16 parcels | 187 | 134 |
| a parcel changed size | 185 | 115 |
| no tracking key | 60 | 37 |
| shared 2015-16 household | 5 | 3 |
| a 2015-16 parcel without an area | 2 | 1 |

Against the household's 2019-20 farm size, the carried total is within 2x for 67% of 762 households; for two observations one year apart that figure is 76% (measured 2026-12-20, not repeated here).

**Merge with development.** `nb_plots` had changed on both sides. It now drops `Farm-level` rows and then counts distinct plots, as #2097 has it. The resolution is alone in `0253925ec`; the later merge of `27ce8818b` had no conflict.

**Checked** in private data roots. The Uganda base frames were built at development `48660b937`; every Uganda hash is the same at `27ce8818b`, the development merged here.
- Uganda, cold: 28 of 29 tables are frame-equal. In `plot_features` every existing row is unchanged except for `Derivation`.
- The second key changes no consumer: `farm_size`, `nb_plots`, `yield_kg`, `fertilizer_rate` and Site Q give the same results with and without it. The purchase-gap donor and suspect-lot rules read `food_acquired` keys only.
- The other 22 countries with `plot_features`: the frame, `farm_size`, `nb_plots`, Site Q reports and warnings are equal (measured at `0bea19d62`; the shared code has not changed since).
- `test_uganda_invariance`: 65 of 65 entries compared, all match.
- Tests: 7,826 passed, 25 skipped, 0 failed over 253 files at `4ef4a2512` (this branch's, the derivations and invariance tests, every Uganda file, and all that touch `plot_features`); the later commit changes documentation only. The full 347-file suite last ran at `0bea19d62`: 11,607 passed, 0 failed.
- Fourteen mutants, each caught.

**Cache.** Every Uganda table rebuilds once (30 of 575 table hashes, 240 of 2,411 wave hashes). No other country's does. Ethiopia and GhanaLSS were checked in particular, because their scripts import `transformations.py`: they do not move.

Record: `.coder/ledger/sweep-uganda-farm-area-2126-20261222.md`; design in `.coder/ledger/sweep-uganda-u15-20261220.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
