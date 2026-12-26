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

## Round 3 (2026-12-23): review of PR #2308 at `6b4a4db51`

Development `d33a665fb` merged first (`ef0bd468a`, no conflict). Code: `26a68d10c`.
Where round 1 and round 2 give 892 / 1,029 households, 2,014 / 2,012 parcels or the
reason `no_tracking_key`, this section replaces them.

**Blank size answers (F1), reproduced from the raw files** (step `u26f1`). Blank
size-change answers by what else the parcel records, over location, tenure, soil and
topography:

| | AGSEC2A | AGSEC2B | total |
|---|---|---|---|
| an area, and some of the four | 677 | 388 | 1,065 |
| no area, some of the four | 259 | 42 | 301 |
| no area, none of the four | 165 | 209 | 374 |

- The 374 sit in 298 households, 373 of them parcels of panel households; 369 have
  other answers. Soil quality (17) is blank on all of them too. 55 are in 46 carrying
  households (15 / 40), which had 83 unchanged parcels and 45.94 ha.
- Reading: probably held before, size answer missing. Inferred, because question 3.2
  is not released. For: acquisition year 999 on all 165 in AGSEC2A, as on every parcel
  with a size answer (32% of the other blanks); counted as held, 100 `count_differs`
  households would match. Against: a 2015-16 parcel with the same roster and ID exists
  for 200 of 350 (other blanks 44%, unchanged parcels 66%), for 16 of the carriers' 55,
  and all 46 would exceed their 2015-16 count.
- Gate `size_change_unanswered`, after `some_parcel_changed` and before
  `count_differs`. A changed parcel refuses whatever the blank meant. The count gate
  compares parcels held before, a number not known while one parcel's status is not.
  The order moves nobody into or out of `carried`. 191 households: 145 from
  `count_differs`, 46 from `carried`.
- The 374 parcels are not keyed: their own status is inferred, and the second key says
  "remained the same".

**`no_tracking_key` (F2)** is now `no_gsec1_link`. All 37 households are absent from
GSEC1; `t0_hhid` is blank on 0 of 3,176 rows. The parcel files' own `t0_hhid` names a
2015-16 household with parcels for 30 of them, and with it 16 would carry, 11 differ in
count, 7 have no 2015-16 parcels, 3 have a changed parcel. Not used: the design names
GSEC1. `derivation_inputs` now returns both (`t0_hhid` as stored, `GSEC1_t0_hhid`).

**The 2x ties (N5).** `u15_hh.py` tests `abs(log ratio) < log 2`, so an exact 2 counts
as outside; one of the 37 ties fell inside by rounding.

| | n | ties | ties outside | ties inside |
|---|---|---|---|---|
| carried total vs 2019-20 | 762 | 37 | 67.1% | 71.9% |
| observed 2018-19 vs 2019-20 | 347 | 21 | 76.4% | 82.4% |
| observed households, 2015-16 total vs 2019-20 | 255 | 16 | 58.8% | 65.1% |

The 762 are the carriers whose blank-answer parcels all have an area, so none of the 46
was among them and the figures do not move. The random pairing does (it is drawn from
the carriers): 37% to 39%.

**Smaller points.** N1: 615 of 846 carriers have the same roster-and-ID set in both
waves; the owned / use-rights split differs in 149 (180.8 ha). N2: 25 of 38 carriers'
AGSEC2A parcels with an acquisition year were acquired before 2015 (10.96 ha). N3: 3
carriers have a new parcel with no area. N6: design kept; said in the PR body. N7:
offered in the PR body.

**Measured cold at `26a68d10c`.** Base frames valid: Uganda's hashes are the same at
`48660b937`, `27ce8818b` and `d33a665fb`.

| 2018-19 | base | round 2 | round 3 |
|---|---|---|---|
| `plot_features` rows | 5,799 | 6,691 | 6,645 |
| `Farm-level` rows | 0 | 892 | 846 |
| carried ha, 2015-16 parcels | | 1,280.96, 1,648 | 1,235.02, 1,565 |
| `farm_size` households | 763 | 1,566 | 1,525 |
| `farm_size` ha | 727.30 | 2,008.26 | 1,962.32 |
| gain / raised / lowered | | 803 / 89 / 0 | 762 / 84 / 0 |
| `nb_plots` households / plots | 2,664 / 5,799 | same | same |
| second key, rows | | 2,012 | 2,095 |

- Against round 2, 46 `Farm-level` rows go and 83 rows gain the second key, in the same
  46 households. Nothing else in the frame moves.
- 28 of 29 tables frame-equal to base; `yield_kg` (27,755), `fertilizer_rate` (506) and
  the 11 / 0 Site Q parcels too.
- 846 and 2,095 on cold, warm, fresh-process, one-wave and `Feature()` reads.
- Hashes against `d33a665fb`: 30 of 575 table, 240 of 2,411 wave, all Uganda; 0 of 48;
  0 of 38. Invariance 65/65, 325/325.
- Tests, the 253 files: 7,660 passed and 27 skipped in one run, 189 passed in the
  other; 0 failed. Two more skips than round 2: Niger's cached `plot_features` is older
  than development's current Niger build. No Uganda table was skipped as not cached.
- Mutants: M1-M8 and N1-N6 again, and ten new ones. All 24 caught with the held tests
  left out.

| mutant | tests failing |
|---|---|
| P1 shared parent sought only among households with an unchanged parcel | 4 |
| P2 / P3 count gate `<` / `>` | 4 / 4 |
| P4 2015-16 estimate before GPS | 2 |
| P5 no unanswered gate | 17 |
| P6 an area does not show a parcel is new | 9 |
| P7 every blank answer refuses | 17 |
| P8 soil answer ignored | 1 |
| P9 gate placed after the count | 1 |
| P10 GSEC1's key shown from the parcel file | 1 |

The review's own eight (its `mut.py`), held tests left out (step `u26mutrev`): seven
caught, among them its three gaps (`m8` 4 failing, `m2` 4, `m5` 1). `m1` changes
`duplicated(keep=False)` to `keep='first'` and survives because it is equivalent: the
set of repeated values is the same.

## Merge-tree (at `11c37c6f8`, round 2; repeated in round 3, see the end of that list)

GitHub development `27ce8818b` (merged here; still its tip), agw-ehcvm-malawi
`beb00a861`, crop-disposition-value `d7d874a7d`, agw-uganda-income-pointer
`28032d0c7`, framework-small-fu `1c0216013`, missing-code-followup `dd37858dc`,
crop-kg-step2 `1e1f7f3c0`, agw-small `27b9aad41`, person-keys-2295 `7a89b22d6`,
tanzania-residence-2290 `19246c37d`.

Round 3, 2026-12-23, against the head of every open PR on GitHub, all clean:
development `d33a665fb` (merged here), #2309 `505b67e9e`, #2307
`85b40d72d`, #2306 `87f6e5a1d`, #2304 `27b9aad41`, #2287 `d7d874a7d`, #2247
`97feb904e`, #2165 `bdb6268e6`. Later that day development moved to `189ab430a`
(#2304, #2287): clean, and 157 tests in seven files pass on the merged tree (step
`u26dev6`). Uganda's hashes and tables were not measured on it.

## Residual for #2126 (draft)

Suggested: narrow #2126 to this when the PR merges.

> **Title:** Uganda 2018-19: 909 new, resized or unexplained parcels, and 2,097 unchanged ones, still have no area
>
> PR #2308 serves the 2015-16 total for 846 households whose parcels are all
> accounted for by ones that "remained the same". Three groups still have no area
> in 2018-19 `plot_features`, so `farm_size` is still too low or missing for their
> households:
>
> 1. **New and resized parcels.** 535 of 1,775, in 367 households: new 301 of
>    1,366, increased 131 of 274, decreased 103 of 135. The questionnaire asks these
>    parcels for a size, so the carry's reason does not apply to them. Not yet
>    checked: whether the release holds the size under another variable or file, or
>    whether the interview left it blank.
> 2. **Parcels with an unexplained blank size answer.** 374, in 298 households. The
>    size-change answer is blank, and there is no area and none of the answers asked
>    only of new parcels (location, tenure, soil, topography). They are probably
>    parcels held before whose answer is missing, so no size would have been
>    recorded. That is an inference: question 3.2 ("still own this parcel? / new
>    parcel") is not in the release.
> 3. **Unchanged parcels the carry does not reach.** 2,097 of 3,662, in 1,075
>    households. By the first condition each household fails: parcel count differs
>    from 2015-16 594, a parcel of group 2 191, no 2015-16 parcels 134, a parcel
>    changed size 115, not in `GSEC1` 37, shared 2015-16 household 3, a 2015-16
>    parcel without an area 1. The ruling leaves these NA.
>
> A household can be in more than one group; 1,390 are in at least one. Counted
> 2026-12-23 at `26a68d10c`.
>
> To do: look for the 535 sizes in the release and the questionnaire. Ask the World
> Bank or UBOS for question 3.2 and the preloaded sizes, which would settle groups 2
> and 3. If neither exists, record that and close.

## Draft PR body

Title: Uganda 2018-19: carry an unchanged household's 2015-16 farm area (#2126)

Addresses #2126 (909 parcels with no area for other reasons, and the unchanged parcels the carry does not reach, remain; residual drafted)

In 2018-19, UNPS asked whether each parcel's size had changed and, where it had not, carried the 2015-16 size forward on the form without releasing it. Those 3,662 parcels are served with `Area` NA, so `farm_size` misses them. As ruled on 2026-12-20, a household whose 2015-16 parcels are all accounted for by unchanged ones now gets its 2015-16 total area on one `plot_features` row, `plot_id='Farm-level'`. The unchanged parcels of every other household stay NA, and are now marked and counted.

**What a user sees**

| Uganda 2018-19 | before | after |
|---|---|---|
| `plot_features` rows | 5,799 | 6,645 (846 `Farm-level`) |
| households with a `farm_size` | 763 | 1,525 |
| total `farm_size` | 727.3 ha | 1,962.3 ha |
| plots counted by `nb_plots` | 5,799 | 5,799 |

- 762 households gain a farm size, and 84 that had one from new parcels get a larger one.
- The unchanged parcels keep their own rows with `Area` NA, so the carried total is not counted twice.
- A `Farm-level` row is a household total. A mean of `Area` over all 2018-19 rows now mixes totals with parcels (0.94 ha against 0.59 without them).
- `Derivation` has two new keys, both counted in `attrs['derivations']` on every read and through `Feature()`:

| key (`Uganda::plot_features::...`) | rows | `Area` | `derivation_inputs(key)` returns |
|---|---|---|---|
| `unchanged-household-carry` | 846 | the carried total | the 1,565 parcels of 2015-16 behind it |
| `unchanged-parcel-area-not-carried` | 2,095 | NA | the 2,097 parcels, each with the reason its household was refused |

- The second key marks a missing value, not a constructed one, as `Nigeria::plot_features::gps-floor-withheld` does. It is on 2,095 rows rather than 2,097 because two parcels of one household have no answer in any column. The library already drops such empty rows; a key would bring them back and add two plots to `nb_plots`.
- `nb_plots` and Site Q skip `Farm-level` rows of `plot_features` in every country. Only Uganda has any. `nb_plots` reports the number skipped in `attrs['farm_level_excluded']`.

**Which households.** 1,921 have an unchanged parcel, and 846 carry an area. All of these must hold:
- `GSEC1.t0_hhid` names a 2015-16 household with parcels, and no other 2018-19 household names the same one.
- No parcel grew or shrank, and none has an unexplained blank size answer (next section).
- The number of unchanged parcels equals the 2015-16 count, and every 2015-16 parcel has an area.
- No unchanged parcel has an area of its own in 2018-19. This condition is not in the ruling; it prevents double counting and refuses no household today.

The other 1,075 households, by the first condition each fails:

| reason | parcels | households |
|---|---|---|
| `count_differs`: parcel count differs from 2015-16 | 1,283 | 594 |
| `size_change_unanswered`: an unexplained blank size answer | 375 | 191 |
| `parent_has_no_parcels`: no 2015-16 parcels | 187 | 134 |
| `some_parcel_changed`: a parcel changed size | 185 | 115 |
| `no_gsec1_link`: the household is not in `GSEC1` | 60 | 37 |
| `parent_shared`: shared 2015-16 household | 5 | 3 |
| `parent_parcel_without_area`: a 2015-16 parcel without an area | 2 | 1 |

**Blank size answers (changed after review).** The first version read every blank size answer as a new parcel. Of the 1,740 blanks, 1,366 have an area or an answer the form asks only of new parcels (location, tenure, soil, topography). The other 374 have none of these.
- They look like parcels held before whose size answer is missing. **That is inferred, not recorded**: the form's own question ("still own this parcel? / new parcel") is not in the release.
- For it: the 165 of them in `AGSEC2A` all have acquisition year 999, as does every parcel with a size answer, against 32% of the other blanks. Against it: only 200 of the 350 whose household has 2015-16 parcels share a roster and ID with one of them.
- The ruling carries an area only where the parcel set is fully accounted for, so a household with such a parcel is refused. This removes 46 households and 45.9 ha from the first version (892 to 846). The other 145 households with this reason were already refused, under `count_differs`.
- The 374 parcels themselves are served as before: `Area` NA, no key, and no count in `attrs`.
- The check comes before the count, because the number of parcels held before is not known while one parcel's status is not. The order changes only the reason given, never who carries.

**How good the carried total is**
- Against the household's 2019-20 farm size, it is within 2x for 67% of 762 households, against 76% of 347 for two observations one year apart. Many ratios are exactly 2 and count as outside; counted as inside, the figures are 72% and 82%. The new check does not move them: the 46 households had an incomplete total and were never among the 762.
- Equal counts do not prove the same parcels. In 149 of the 846 households (180.8 ha) the split between owned and use-rights parcels differs between the two waves.
- Some "new" parcels are old: 25 in these households (11.0 ha) give an acquisition year before 2015. If one was on the 2015-16 roster, its area is counted twice. The release cannot settle it.

**For the maintainer, if you want something different**
- **Warning.** The parcel counts are in `attrs['derivations']` on every read. The full warning, with the household counts by reason, appears only when the 2018-19 table is built; a normal `Country` or `Feature()` call does not show it. If the ruling meant a warning on every read, say so and it can be added.
- **Key name.** `unchanged-parcel-area-not-carried` was not ruled and can be changed in review. `unchanged-parcel-area-not-released` would name the cause instead.
- **The 374 blank-answer parcels.** They could be keyed and counted too. I did not, because the second key says "remained the same" and that is not recorded for them. At least five have no answer in any served column and would have to stay unkeyed, as the two above.
- **The 37 households not in `GSEC1`.** The parcel files carry a `t0_hhid` of their own for all 37, and 16 of the households would then pass every check. The design reads the link from `GSEC1`, so they are refused.

**Merge with development.** `nb_plots` had changed on both sides. It now drops `Farm-level` rows and then counts distinct plots, as #2097 has it. That resolution is alone in `0253925ec`; the later merges, up to `d33a665fb`, had no conflict. Development has since moved to `189ab430a` (#2304, #2287). It merges cleanly, and 157 tests around the change pass on the merged tree; that merge is not in this branch.

**Checked** in private data roots, at `26a68d10c`. The Uganda base frames were built at development `48660b937`; every Uganda hash is the same at `d33a665fb`, the development merged here.
- Uganda, cold: 28 of 29 tables are frame-equal. In `plot_features` every existing row is unchanged except for `Derivation`.
- `yield_kg`, `fertilizer_rate` and Site Q give the same results as before, and the second key changes no consumer.
- A cold read, a warm read, a one-wave read and `Feature()` all report 846 and 2,095.
- The other 22 countries with `plot_features`: frame, `farm_size`, `nb_plots`, Site Q reports and warnings are equal. This was measured at `0bea19d62`. This branch has not changed the shared code since, and development has changed only a docstring in `transformations.py` and nothing in `quantity_audit.py`.
- `test_uganda_invariance`: 65 of 65 entries compared, all match.
- Tests: 7,849 passed, 27 skipped, 0 failed over 253 files (this branch's, the derivations and invariance tests, every Uganda file, and all that touch `plot_features`). The full 347-file suite last ran at `0bea19d62`: 11,607 passed, 0 failed.
- 24 mutants, each caught by a test that needs no survey data. So are seven of the review's eight; the eighth (`keep='first'` in the shared-household check) gives the same result as the code.

**Cache.** Every Uganda table rebuilds once (30 of 575 table hashes, 240 of 2,411 wave hashes). No other country's does.

Record: `.coder/ledger/sweep-uganda-farm-area-2126-20261222.md`; design in `.coder/ledger/sweep-uganda-u15-20261220.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
