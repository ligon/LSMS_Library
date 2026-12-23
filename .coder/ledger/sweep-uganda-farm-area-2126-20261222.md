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
the open question.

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

## Open question for the maintainer: where the unlinked parcels are counted

The ruling says an unlinked parcel "stays NA and is counted in a warning and
attrs". The build does that, but someone calling
`Country('Uganda').plot_features()` sees neither.

- (a) Leave it. The count is in CONTENTS.org, the wave parquet and the build log.
- (b) Stamp a second registry key on the 2,014 parcels' own rows, whose `Area`
  is NA. The count then shows in `attrs['derivations']` on every read and through
  `Feature()`, and the rows can be selected. `household_roster`'s
  `age-99-unknown` already keys rows served NA. Uganda only: free if it goes in
  with this PR's re-warm, one more Uganda re-warm if later. It gives an attrs
  count, not a warning on read, and adds a key name.
- (c) Store the report in the country parquet and warn on every read, as the
  missing-code reports do. That edits the shared write and read code;
  the hash cost was not measured and may be every country's.

Recommendation: (b), before this PR merges if the name can be ruled quickly.

## Merge-tree (repeated at `912fe7312`, with the CONTENTS.org note committed)

| branch | head | merge | files in common |
|---|---|---|---|
| `GitHub development` | `27ce8818b` | clean | none |
| `agw-ehcvm-malawi-20261221` | `beb00a861` | clean | none |
| `crop-disposition-value-20261222` | `a775d0b1a` | clean | quantity_audit.py |
| `agw-uganda-income-pointer-20261222` | `28032d0c7` | clean | Uganda/_/CONTENTS.org Uganda/_/derivations.yml |
| `framework-small-fu-20261222` | `1c0216013` | clean | none |
| `missing-code-followup-20261222` | `dd37858dc` | clean | Uganda/_/CONTENTS.org |
| `crop-kg-step2-20261222` | `1e1f7f3c0` | clean | Uganda/_/CONTENTS.org transformations.py |
| `burkina-pid-2285-20261222` | `5cdd438f5` | clean | none |
| `agw-small-20261222` | `9bbc1dbac` | clean | Uganda/_/CONTENTS.org transformations.py |
| `person-keys-2295-20261222` | `7a89b22d6` | clean | none |
| `tanzania-residence-2290-20261222` | `19246c37d` | clean | none |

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

In 2018-19, UNPS asked whether each parcel's size had changed and, where it had not, carried the 2015-16 size forward on the form without releasing it. Those 3,662 parcels are served with `Area` NA, so `farm_size` misses them. As ruled on 2026-12-20, a household whose parcels all stayed the same now gets its 2015-16 total area on one `plot_features` row, `plot_id='Farm-level'`.

**What a user sees**

| Uganda 2018-19 | before | after |
|---|---|---|
| `plot_features` rows | 5,799 | 6,691 (892 `Farm-level`) |
| households with a `farm_size` | 763 | 1,566 |
| total `farm_size` | 727.3 ha | 2,008.3 ha |
| plots counted by `nb_plots` | 5,799 | 5,799 |

- 803 households gain a farm size, and 89 that had one from new parcels get a larger one.
- The unchanged parcels keep their own rows with `Area` NA, so nothing is counted twice.
- The row is a registered derivation, `Uganda::plot_features::unchanged-household-carry`. `Country('Uganda').derivation_inputs(key)` returns the 1,648 parcels of 2015-16 behind it.
- `nb_plots` and Site Q skip `Farm-level` rows of `plot_features` in every country. Only Uganda has any. `nb_plots` reports the number skipped in `attrs['farm_level_excluded']`.

**Which households.** 1,921 have an unchanged parcel, and 892 carry an area. All of these must hold:
- `GSEC1.t0_hhid` names a 2015-16 household with parcels, and no other 2018-19 household names the same one.
- Every parcel held in 2015-16 is unchanged, and their number equals the 2015-16 count.
- Every 2015-16 parcel has an area.
- No unchanged parcel has an area of its own in 2018-19. This last condition is not in the ruling; it prevents double counting and refuses no household today.

The other 1,029 households stay NA: their parcel count differs (739), no 2015-16 parcels (134), a parcel changed size (115), no tracking key (37), shared 2015-16 household (3), a 2015-16 parcel without an area (1). Against the household's 2019-20 farm size, the carried total is within 2x for 67% of 762 households; for two observations one year apart that figure is 76% (measured 2026-12-20, not repeated here).

**Open question: where the unlinked parcels are counted.** The ruling asks for a warning and `attrs`. The count (2,014 parcels) is in the cold build's warning and the 2018-19 wave parquet, but `Country('Uganda').plot_features()` shows neither. Options:
- (a) leave it;
- (b) key those parcels' rows in `Derivation`, so the count appears in `attrs['derivations']` on every read; this needs a key name, and is free if it goes in with this re-warm;
- (c) store the report and warn on every read, which edits the shared read and write code.

I recommend (b).

**Merge with development.** `nb_plots` had changed on both sides. It now drops `Farm-level` rows and then counts distinct plots, as #2097 has it. The resolution is alone in `0253925ec`.

**Checked** (cold, private data roots, base `48660b937`)
- Uganda: 28 of 29 tables are frame-equal. In `plot_features` every existing row is unchanged. `yield_kg` and `fertilizer_rate` are equal.
- The other 22 countries with `plot_features`: the frame, `farm_size`, `nb_plots`, Site Q reports and warnings are equal.
- `test_uganda_invariance`: 65 of 65 entries compared, all match.
- Suite: 11,607 passed, 190 skipped, 8 xfailed, 0 failed over 347 test files at `0bea19d62`; the later commit changes documentation only
- Nine mutants, each caught.

**Cache.** Every Uganda table rebuilds once (30 of 572 table hashes, 240 of 2,398 wave hashes). No other country's does. Ethiopia and GhanaLSS were checked in particular, because their scripts import `transformations.py`: they do not move.

Record: `.coder/ledger/sweep-uganda-farm-area-2126-20261222.md`; design in `.coder/ledger/sweep-uganda-u15-20261220.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
