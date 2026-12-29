# Prior-Art Ledger -- Uganda rulings of 2026-12-19 (sweep 2026-12-20)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md` and the canonical
> `lsms_library/data_info.yml`; cites them rather than copying.

**Search tier used:** ripgrep + git floor. The GitNexus MCP server did not
connect this session (`CONNECTION_CLOSED`); every blast-radius sweep below is
`rg` over `lsms_library/` and `tests/`, as the CLAUDE.md substitute table says.

**Base:** GitHub `development` `04325397a`. Branch
`sweep/uganda-rulings-20261220`. The rulings record is
`.coder/ledger/uganda-rulings-20261219.md`, which is NOT in this base (it was
added by the coordinator after `04325397a`); it was read from the shared
mirror's working copy (2026-12-20 06:05), whose follow-up rulings for U4 and
U15 match the brief.

## §1 Task, restated

Implement the maintainer's Uganda rulings U4 (d), U5, U6, U7 (i)-(ii), U8,
U9-U15 of 2026-12-19 on the script-path tables `crop_production`,
`plot_inputs`, `plot_features` and the YAML-path `household_roster`, one
commit per item. U8 and U15 are count-first, each with a stop condition
recorded below BEFORE any build. Out of scope (another lane): Uganda
`plot_labor`, the `plot_labor` block of `data_info.yml`, and the framework
`lsms_library/derivations.yml`.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `crop_visit_reference`, `CROP_VISIT_REFERENCE` / `_UNVERIFIED` | `Uganda/_/uganda.py` | (year, season) per crop visit, refuses the unverified | extend (U6) |
| `crop_production_for_wave`, `CROP_COLMAPS` | `Uganda/_/uganda.py` | the seven native crop waves; per-condition dict keys `qty`, `unit`, `kg_factor`, ... | extend (U8, U10, U12) |
| `plot_inputs_for_wave`, `INPUT_COLMAPS` | `Uganda/_/uganda.py` | AGSEC3A/3B inputs and AGSEC4A/4B seed; legacy de-dup reducer | extend (U4, U7, U11) |
| `plot_features_for_wave` | `Uganda/_/uganda.py` | AGSEC2A/2B parcels; `Area` GPS-first, 2,500-acre clamp | extend (U9, U15) |
| `_tracking_links`, `_follow_key` | `Uganda/_/uganda.py` | 2018-19 `GSEC1.t0_hhid` -> 2015-16 `HHID` | reuse (U15) |
| `_screen_reported_factors`, `KG_FACTOR_MAX` | `transformations.py` | Kg at 1, 250 kg ceiling, year signature | reuse, read only (U8) |
| `reported_kg_factor_price_factors` | `quantity_audit.py` | #1755 price-implied kg per unit | reuse, read only (U8) |
| `harvest_kg`, `yield_kg`, `_PLOT_FARM_LEVEL` | `transformations.py` | `Farm-level` rows kept in harvest, no land key | reuse (U13) |
| `derivations.py` loader, `call_inputs` | `lsms_library/derivations.py` | registry, `rows: 0` deletions, `inputs(wave)` | reuse (U4, U14, U15) |
| `_age_helpers.run_household_roster` | `Uganda/_/_age_helpers.py` | 2011-12 roster age | extend (U14) |
| `currency._DEFAULT_MONETARY` / `monetary: true` | `currency.py`, `data_info.yml` | monetary column registry | reuse (U11) |

## §3 Definitions in force

- `season` A/B is the VISIT, not a calendar season (`Uganda/_/CONTENTS.org`,
  "Crop visits and reference cropping seasons (GH #2151)").
- `KgFactor` is the survey's own kg per one native unit, REPORTED, never
  constructed (`data_info.yml` Columns `crop_production.KgFactor`; #849 ledger).
- `plot_id = 'Farm-level'` marks a household-grain row with no land key
  (`data_info.yml`, GH #843 / #1457).
- A served construction carries its registry key in `Derivation`
  (`CLAUDE.md` "Derived Values"); a deletion is an entry with `rows: 0`.

## §4 Invariants

- Any byte of `uganda.py` moves every Uganda table hash (one Uganda re-warm).
- `data_scheme.yml`'s `Independent Wave Leaves` pins each `plot_features.py`
  and the Makefile digest; editing either needs a repin.
- `_finalize_result` runs `dropna(how='all')`: a new non-null column can
  resurrect a row it used to drop. Every new-column item asserts the served
  index is unchanged.

## §5 Reuse decisions

Recorded per item below.

## §6 Open questions for the human

Recorded per item below.

---

## Items

(Filled in per commit.)

### U6 / #2151 -- 2009-10 crop visits (commit 1)

Idiosyncrasy named: the 2009-10 AGSEC5A and 5B labels BOTH say "first season
of 2009" (5B's are a copy of 5A's), the DDI says "first / second season of
2010", and the release records no harvest month or year, so the labels alone
cannot settle it. The household questionnaire's fieldwork dates do.

Re-derived (step `ugr-u6dates`, base `04325397a`): GSEC1 `h1bq2a-c` by `visit`:
1 = Sep 2009 - Feb 2010 (1,499 hh), 2 = Mar - Aug 2010 (1,432), 3 ("Interviewed
in Oct-Dec 2010 in 1 Visit") = Oct - Dec 2010 (44). AGSEC5B 2,348 households:
2,320 by Aug 2010, 25 in Oct - Dec 2010, 3 undated. AGSEC5A 2,346: 2,320 and 26.
`AGSEC1.a2aq1` "last completed cropping season (Jan - June. 2009)".
Correction to the earlier note: "2,323 of 2,348" is 2,320 dated by Aug 2010
plus 3 undated. 2010-11's GSEC1 has no `h1bq2*`; the earlier "2010-11
interviews 2010-10..2011-09" is not cited.

Limit: no AGSEC file carries a visit date.

Movement: none. `rg` finds no build that reads `crop_visit_reference`; the
mapping is read by tests only. `uganda.py` bytes move every Uganda hash (one
re-warm, shared with the later items).

#2190: not mooted. `_UnprovedUgandaCropWave` is raised in
`country._replay_wave_stamp` when a crop wave parquet's stamped input key is
not the parent's current `Wave._input_hash('crop_production')`. The warm read
(`Wave._fresh_script_parquet`, `country.py` ~2837) catches it and rebuilds; the
cold read after make (`Wave.grab_data`, ~3393) and `run_make_target`'s read
(~8938, no footer, so no check) differ. Nothing there reads the visit mapping.

Tests: `tests/test_gh2151_uganda_crop_visits.py` pins the new dict, the empty
`CROP_VISIT_UNVERIFIED`, the refusal path (monkeypatched), and re-derives the
fieldwork counts on the held GSEC1 / AGSEC5B (cache-gated). Mutant: 2009-10
mapped to the DDI's (2010, 1) / (2010, 2) -> 2 failed.

### U8 / #2129 -- 2009-10 Q6d as `KgFactor`: STOPPED on the ruling's condition

Counted BEFORE any build (step `ugr-u8count2`, base `04325397a`, script
`scripts-ugr/u8_count.py`: the 2009-10 builder run in-process with and without
`kg_factor: a5aq6d / a5bq6d`, `u` mapped as served, then
`transformations._screen_reported_factors` and `harvest_kg_factors`).

"Q5 ceiling" is not defined in any source found (rulings record, #2129 thread,
CONTENTS, #849 ledger, `transformations.py`). Read here as the reported-factor
screen's ceiling, `KG_FACTOR_MAX = 250` kg ("the 250 kg ceiling" in CONTENTS).
No reading of it as an UPPER bound changes the result below, because 29 of
the failures are factors that are too LOW.

| | count |
|---|---|
| raw `a5aq6d` / `a5bq6d` non-null | 10,137 / 9,756 (positive 10,105 / 9,731) |
| builder rows | 22,909 |
| positive harvests | 20,457 |
| ... with a physical weight (metric label, no volume-as-mass) | 8,848 |
| ... without one | 11,609, of which 11,291 carry a positive Q6d |
| both a physical weight and a positive Q6d | 8,533 |
| Q6d total vs physical total differ > 10x | **138** (109 high, 29 low) |
| ... rejected by the screen | **92** (all high: 89 `Kg` unit not 1, 4 over 250, 1 year-like; overlapping) |
| ... PASSING the screen | **46**: 17 high, 29 low |
| year-like reports (1990-2030, integral, non-kg unit) | 1, rejected |

The 46 that pass, by unit: high -- `Gram` 10 (Q6d 0.03-0.05 kg per gram),
`Basket (2 kg)` 3 (80-100), `Nomi Tin (500g)` 2 (120), `Basket (10 kg)` 1
(130), `Kimbo/Cowboy/Blueband Tin (0.5kg)` 1 (10); low -- `Sack (100 kgs)` 21,
`Sack (50 kgs)` 3, `Kimbo/Cowboy/Blueband Tin (1kg)` 3, `Sack (80 kgs)` 1,
`Sack (120 kgs)` 1. Of the 29 low, 16 report Q6d = 1.0 (e.g. 540 sacks of maize
at 1 kg a sack). The price-implied check (#1755 reference) judges 7,169 of the
reports and flags 46 more than 10x off (11 high, 35 low), of which the screen
rejects 5 high and 0 low.

Because `reported` outranks `metric` on the `harvest_kg_factors` ladder, wiring
as ruled would serve those 46 rows at the reported factor. Totals: 2009-10
harvest kg 4.09M without the report, 7.78M with it (19,693 rows would read
`reported`).

**The condition fails (46 of 138 pass the screen), so U8 is not built.**

Question for the maintainer: how should a reported factor that contradicts a
unit's own stated mass be treated?
- (a) Do not wire. 2009-10 stays as served today. Cost: nothing moves;
  11,291 harvests with a Q6d keep no kg.
- (b) Wire, and add a screen rule: on a unit whose label states a mass, a
  reported factor more than 10x from that mass is rejected (the row falls to
  `metric`). In `_screen_reported_factors`, so it applies to every wave and
  country that ships `KgFactor`; #1755 already counted 45 low passing rows in
  Uganda's wired waves. Cost: `transformations.py` edit (fingerprint of
  Ethiopia, GhanaLSS and Uganda via `framework_imports_fingerprint`), and
  served kg moves wherever such rows exist; needs its own measurement.
- (c) Wire with a 2009-10-only mask in the Uganda builder, registered as a
  derivation. Cost: `uganda.py` only, but the same defect stays served in
  2010-11 on.
- (d) Expose Q6d as a raw column that the ladder does not read (what #2129
  literally asks: "expose ... with provenance and reliability flags"). Cost:
  a new optional column; no served kg moves.
Recommendation: (b), measured corpus-wide before it lands, because a stated
mass is stronger evidence than a free-entry factor and the same rows pass in
the wired waves; (d) if a step is wanted now.

### U7 (i), (ii) / #637 -- merged seed groups (commit 2)

Idiosyncrasy named: Uganda's AGSEC4A / 4B can roster one (plot, crop) twice in
one visit, and the served grain has no roster-row identifier, so the
pre-existing reducer in `plot_inputs_for_wave` merges them (GH #637; 135
groups on the visit-A roster as of 2026-07-21, plus visit-B groups since
#1988). The grain fix (an index level) is not ruled; only two reducer choices.

Change: `Purchased` -> NA where the group's non-null answers disagree, else
their one value (`max`); `u` -> first quantity-bearing row's unit, else first
row's. `Improved` keeps `max` (residual, not ruled). Unit-conflict groups keep
the unit of their first quantity-bearing row (their quantity is NA already).

Tests: `tests/test_gh637_uganda_seed_reducer.py` (synthetic: 6 Purchased
cases, unit from quantity row, no-quantity fallback, conflict; held: the 3
groups and the 2 coffee rows). `tests/test_gh1988_uganda_seed_visit_b.py`: two
assertions that pinned "Purchased True" on disagreeing groups now pin NA.
Mutants: dropping the NA assignment -> 2 failed; restoring `first()` for `u`
-> 2 failed.

### U4 (d) / #1988 -- visit-B seed repeats leave plot_inputs (commit 4)

Idiosyncrasy named: AGSEC4B re-lists crops already in the ground and listed in
AGSEC4A (mostly cassava and sugarcane), so a seed total over visits counts one
planting twice. The planting year is CODED in 2011-12 (1 = 2010, 2 = 2011) and
2013-14 / 2015-16 (1 = "2000 or earlier", 2 = 2001, ...), written out in
2018-19 / 2019-20 with an unlabelled 9998 for "not known"; month 99 is "Don't
know" in 2013-14 / 2015-16. A code rule must not compare years across waves.

Count first (step `ugr-u4count`, base `04325397a`): of 7,028 A/B pairs on the
served rows, 1,883 identical in quantity and unit; the label-based pairing
counts 469 with a matching non-blank date, of which 2 match only on 9998 (my
label regex missed the unlabelled code) and 1 on month "Don't know". The code
rule (month 1-12, year recorded and not 9998) gives exactly **467** (27 / 111 /
83 / 61 / 185), 184 converting to **68,357 kg**, and agrees with the corrected
label rule on every pair.

*Correction (after commit b0abb9dda):* that commit's test, registry text and
CONTENTS gave 2018-19 as 63, which is the label count WITH the two 9998 matoke
pairs; the per-wave figures then summed to 469. The code rule's 2018-19 count
is 61. Caught by the cold build (below), fixed in the next commit; the
published commit message states only the 467 total, which is right.

Measured (step `ugr-u4`, `b0abb9dda`, cold, against the U7 build `ugr-u7`):
`plot_inputs` 149,745 -> 149,278 rows; only_base 467 (27 / 111 / 83 / 61 /
185), only_head 0, no column changed on any common row. `seed_kg` 2,668,285.6
-> 2,599,928.6 kg, -68,357.0 (3,137.0 / 8,047.0 / 12,261.0 / 2,736.5 /
42,175.5), its row count unchanged at 29,593 (every dropped row's plot keeps
its visit-A seed). Sum of `Quantity` falls only in 2011-12 ... 2019-20. None of the 467 carries "2000 or earlier" or a stray
2018-19 year.

Design: `_seed_planting_roster` (one row per roster row with a known plot,
mapped crop and a `(plot_id, j)` the visit lists once) ->
`derive_seed_visit_b_repeat(roster_a, roster_b)` -> the builder drops exactly
those B rows after the reducer and before the relabel (a repeat is never a
merged row; the builder raises if the count of served rows hit differs).
`inputs_seed_visit_b_repeat(wave)` returns the AGSEC4B rows by original names
with the visit-A row's date, quantity and unit as `a4_*`, at `(t, i)` raw ids.
Registered in `Uganda/_/derivations.yml` (`rows: 0`). A planting column named
in `SEED_PLANTING` but absent raises `CropColmapError`.

Tests: `tests/test_gh1988_uganda_seed_repeats.py` (synthetic: drop, five
single-difference keeps, four not-full dates, a twice-rostered crop, zero
quantity, an absent column; the registry; held: per-wave counts, dates equal,
the 3 "Don't know" pairs kept). Synthetic helpers in
`test_gh1988_uganda_seed_visit_b.py` and `test_gh637_uganda_seed_reducer.py`
gained the planting columns (NaN). Mutants: accepting any non-blank month ->
1 failed; not dropping -> 1 failed.

Missed at the U4 commit, fixed afterwards (found while running the U11 tests):
`tests/test_gh637_uganda_plot_inputs_season.py` pins the served per-wave row
counts and the visit-B seed rows (held, Country API). Its three count tests
failed at `b0abb9dda` by exactly the 467 repeats (27 / 111 / 83 / 61 / 185);
the pins now subtract them (`SEED_B_REPEATS_DROPPED`), total 149,745 ->
149,278. The U4 node test run had not included this file.

### U15 / #2126 -- carry-forward of an unchanged 2018-19 parcel's area: STOPPED on the ruling's condition

Counted BEFORE any build (steps `ugr-u15meta`, `ugr-u15link`, `ugr-u15chk2`,
`ugr-u15chk3`, base `04325397a`; scripts `scripts-ugr/u15_*.py`).

**Which wave, and why.** 2015-16 (UNPS wave 5). AGSEC2A `s2aq3_1a` / AGSEC2B
`s2aq03_1` ask "Has size of [PARCEL] increased, remained the same or decreased
since last wave?", and `GSEC1.t0_hhid` ("Full wave5 UNPS household ID or
wave6 split-off Parent Household ID") names the 2015-16 household
(`uganda._tracking_links('2018-19')`, the key `sample.ea` already uses). The
2018-19 questionnaire (`2018-19/Documentation/agriculture_qx.pdf`, p. 3)
says: "PRELOAD INFORMATION FOR COL 4 TO 9 IF YES col 16, 19"; "2=Remained the
same (>> 10)"; location, tenure, acquisition and year are "ONLY FOR NEW
PARCELS". So an unchanged parcel's size, location, tenure, soil and
topography were preloaded from wave 5 and are NOT in the release: on the 2,923
2A and 739 2B unchanged rows, `s2aq4`-`s2aq7`, `s2aq16`, `s2aq19` (and their
2B twins) are non-null on 0 rows.

**(a) Link rate** (parcel key = `(t0_hhid, parcelID)` against the 2015-16
AGSEC2A U 2B rosters; 2015-16 keys duplicated across its two rosters, 4 rows,
excluded):

| | parcels | households |
|---|---|---|
| 2018-19 parcels marked "remained the same" | 3,662 (2A 2,923, 2B 739) | 1,921 |
| ... with a `t0_hhid` | 3,602 | |
| ... whose 2015-16 household has a parcel roster | 3,415 | |
| ... linked on parcelID | 2,864 (78% of 3,662) | all parcels linked 1,292; some 367; none 262 |
| ... linked to a parcel with a positive area | 2,862 (GPS 922, farmer estimate 1,940) | |
| not linked | 798 | |

**(b) Agreement on stable features**, linked unchanged parcels (n = 2,864):

| feature | compared | disagree |
|---|---|---|
| tenure, location, self-reported area, soil, topography | 0 | not released for these parcels (preloaded) |
| owned (2A) vs use rights (2B) | 2,864 | **457 (16.0%)** |
| main water source | 2,861 | 113 (4.0%; 95% of parcels are rain-fed, so weak) |
| cultivated or not, 2nd season 2017 / 1st season 2018 (seasonal, not stable) | 2,859 | 534 (18.7%) / 804 (28.1%) |

The 457 split by direction, and the two directions read differently:
- a 2015-16 OWNED parcel linked to a 2018-19 use-rights parcel: 173 of 2,316
  (7.5%). Owned land does not usually become merely used, but this alone is
  under the threshold;
- a 2015-16 USE-RIGHTS parcel linked to a 2018-19 owned parcel: 284 of 548
  (52%). Some of that could be land acquired between the waves, though it
  would mean half of all used land was bought or inherited in three years.
So the ~10% threshold is crossed only if the owned / use-rights roster counts
as a stable feature, and the case rests on the 52%.

Corroborating, the parcel ID does not behave like a parcel identifier:
- A parcel 2018-19 lists as NEW (the change question not asked) still finds a
  2015-16 parcel with its ID 69% of the time (1,028 of 1,497), against 84% for
  "unchanged" (2,864 of 3,415): the ID match is mostly mechanical (IDs are
  1, 2, 3 ... within a household).
- Parcels marked "increased" are larger than their linked 2015-16 parcel in
  59 of 121 cases, "decreased" smaller in 14 of 27: chance.
- Offsetting the ID by -1 or +1 makes every check worse, so it is not a shift.
- 310 of 1,905 households have more previously-owned 2018-19 parcels than
  their 2015-16 rosters hold.
- Forward to 2019-20 (`gsec1.hhidold` -> 2018-19 household, same parcelID),
  for the unchanged linked parcels: farmer estimates within 2x in 46.0% (1,093
  of 2,376), tenure agrees in 69.3% (1,651 of 2,384); pairing each with a
  DIFFERENT parcel of the same household gives 43.9% and 70.1%. This check
  assumes 2019-20 keeps 2018-19's parcelID, which is itself unverified (its
  change question reads oddly: in 2A 2,698 "increased", 13 "same", 1,225
  "decreased"). So it is corroboration, not proof: a parcelID match carries no
  more information than a different parcel of the same household, OR 2019-20
  renumbered.

**The features the ruling's check could use (location, tenure, size, soil,
topography) cannot be compared at all; the one stable feature that can,
owned vs use rights, disagrees on 16% of linked parcels (52% of linked
use-rights parcels); a reported change of size agrees with the linked
parcel's area at chance. So U15 is not built.**

Question for the maintainer: with no released preload and a parcel ID that
does not identify a parcel across waves, should 2018-19 unchanged parcels
get an area at all?
- (a) No carry-forward; they stay `Area` NA (as served). Cost: nothing moves;
  2,923 + 739 parcels without area in 2018-19 (`farm_size` for those
  households stays partial, as today).
- (b) Carry forward only where the link is corroborated (same roster, and a
  2019-20 area within 2x of the 2015-16 one). Cost: a narrower, still
  unverified rule; the 2019-20 criterion is itself at the different-parcel
  baseline, so it corroborates little.
- (c) Ask UBOS / the World Bank for the wave-6 preload (the parcel attributes
  CAPI showed the enumerator). That would be the parcel's own area, and a
  link that is the survey's rather than ours.
- (d) Carry forward at the household level instead (2015-16 total area of the
  parcels the household still reports), which needs no parcel link but is a
  different construction from a parcel `Area`.
Recommendation: (a) now. (c) is listed although the ruling said no
clarification from the World Bank is required, because that the preload
exists and was not released is new since the ruling; it is the only route I
see to a parcel link that is the survey's own.

What did pass: the ruling's follow-up asked for the link rate first, and it
is 78% (2,864 of 3,662), with 2,862 linked to a positive area. The stop is
on the agreement checks, not the link rate: the one stable feature that can
be compared disagrees on 16%, and the forward check says a parcelID match is
no better than pairing with another parcel of the same household.

### U5 (i), (ii) / #2122 -- documentation only (commit 6)

Idiosyncrasy named: 2019-20 is the only UNPS wave whose fertilizer USE
questions ask a unit (1 Kg / 2 Lts; visit-B inorganic unit is `s3bq13a`, no
`s3bq14a`), while the PURCHASE questions Q7 / Q17 are printed in kg and ask
none; `plot_inputs` has one `u` for both quantities.

Re-counted on the base build (step `ugr-u5chk2`, served `plot_inputs`, 2019-20,
organic / mixed / nitrate / phosphate / potash): 85 `Litre` rows, 74 with a
purchase quantity, 72 equal to use, 2 below, 0 above (the brief's 72 of 74
confirmed). `Kg` rows: 292 with a purchase quantity, 287 equal, 5 below.
(A first count that also took pesticide-class rows gave 330 litre rows; those
have their own unit question and are not the ruling's subject.)

Edits: CONTENTS entry; `nitrogen_kg` and `fertilizer_rate` docstrings
(`volume_as_mass`). No served value moves.

Hash probe (patch applied in a throwaway clone of `64efbf216`, never
committed; steps `ugr-hp-u4c` / `ugr-hp-u5doc` / `ugr-hp-ctlN` / `ugr-hp-ctlF`):

| probe | table | wave | btf | fwimp |
|---|---|---|---|---|
| docstrings (this commit) | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| no-op statement in `nitrogen_kg` | 0 | 0 | 0 | 0 |
| no-op statement in `food_kg_factors` (positive control) | 75 (Ethiopia 25, GhanaLSS 22, Uganda 28) | 503 (125 / 154 / 224) | 0 | 3 |

So the docstring half is kept. Note the result is stronger than "docstrings are
normalised": `nitrogen_kg` is in no fingerprint at all.

### U9 / #2101 -- MeasuredArea on plot_features (commit 7)

Idiosyncrasy named: `Area` is GPS-first with the farmer estimate as fallback,
and a GPS ZERO is kept (2009-10: 58 + 261 parcels; 2015-16: 1), so the
issue's "missing reading vs agreement" cannot be read off `Area`. The wave
scripts are sha256-pinned (`Independent Wave Leaves`), and they already pass
`area_gps` in their colmaps, so the column is added in
`uganda.plot_features_for_wave` alone: no script, Makefile or pin changes.
2013-14 names its 2A map `colmap`, the other waves `colmap_2a`.

Measured (step `ugr-u9pre`, patch on `bf79a0b28`, cold, against base): rows
42,593 = 42,593; all ten existing columns frame-equal; by-wave counts in the
CONTENTS entry. Two-positive parcel / household-round counts the issue asked
for: 2009-10 3,372 / 1,805; 2010-11 2,545 / 1,594; 2011-12 1,889 / 1,274;
2013-14 2,101 / 1,396.

Tests: `tests/test_gh2101_uganda_measured_area.py` (12 synthetic cases, A and
B: two measures, agree, GPS blank, GPS zero, GPS screened, both blank; no GPS
column; column set; declarations; held: MeasuredArea equals the screened raw
GPS column in 2009-10 ... 2013-14, and `Area` equals it wherever it exists).
`test_gh1288_uganda_2015_plot_features_named_source.py` varies
`ACRES_PER_HECTARE` and pinned every column but `Area` / `SelfReportedArea` as
factor-free; MeasuredArea joins that list, with its own assertion. Mutants:
fallback to `Area` -> 2 failed; dropping the screen -> 2 failed.

### U10 / #2153 -- harvest_status on existing crop_production rows (commit 8)

Idiosyncrasy named: the status questions change by wave (none before
2011-12; Q5.2 immature from 2011-12; Q5.3 full / partial / none from 2018-19),
and `crop_production` keeps a row only where a quantity, sale or value is
recorded, so most status-only records (immature crops; 2019-20 B's 109
partial harvests with blank quantities) have no row to carry the status.

Count first (step `ugr-u10cnt`, raw): Q5.2 x Q5.3 never both "immature" and
answered; 2018-19 B is `harvest_b == 1` on all 7,041 records.

Design: `CROP_STATUS` + `_harvest_status` in `uganda.py`; a `status=` keyword
on `crop_production_for_wave` (default None -> NA) passed by the 2011-12 ...
2019-20 wave scripts, so the many synthetic tests that build from
`CROP_COLMAPS` are untouched. Optional in Uganda's `data_scheme.yml`; not
declared canonically (the ruling did not ask for it).

Measured (step `ugr-u10pre`, patch on `f487ba43c`, cold, against base): rows
134,164 = 134,164; every other column frame-equal; counts in CONTENTS.

Tests: `tests/test_gh2153_uganda_harvest_status.py` (precedence, Q5.2-only
season, no status-only row, every slot row, no wiring -> NA, absent column
refused, wiring per wave script; held: status is the only difference from an
unwired build, values in the vocabulary, > 99% populated in the asking
waves). `test_gh1204_uganda_crop_wave_coverage.py` pins the native column
list; harvest_status joins it. Mutants: Q5.2 over Q5.3 -> 3 failed; status
admitting rows -> 3 failed.

### U11 / #2123 -- Value_purchased on plot_inputs (commit 10)

Idiosyncrasy named: the payment question is the one after the purchased
quantity in every block and wave (Q8 / Q18 / Q27, Q8 / Q19 / Q31 before
2011-12; seed Q15, Q11 before 2011-12), but the seed rows carry no purchased
quantity, so a seed payment pairs with no quantity the survey records; and
the existing de-dup collapse merges repeated seed roster lines (GH #637),
which a monetary column has to follow.

Count first (step `ugr-u11meta`/`ugr-u11meta2` labels; `ugr-u11pre` instrumented
build, `u11_count.py`): no sentinel codes (one 9,999); 23 reported zeros;
values on records that yield no row are listed in CONTENTS (41 inorganic
records in 2009-10 / 2010-11 with `used` No); 15 merged groups carry a
payment, all seed; 0 non-seed merged groups. The U4 repeat drop removes 48
payments (43 equal to visit A's, 4 different, 1 visit-B only) -- recorded in
the derivation entry and CONTENTS, not acted on (the U4 rule is ruled).

Design: `value` key in `INPUT_COLMAPS` (blocks and seed maps); served as
recorded; admits no row; a named absent block column raises. Reducer sums it
with the quantities; a group whose rows put a purchased quantity and a value
on different rows is served NA (fires on 0 held groups; asked for by the
issue's "a test with repeated rows" request). Registered monetary in
`currency._DEFAULT_MONETARY['plot_inputs']`, declared canonically
(optional, `monetary: true`) and optional in Uganda's `data_scheme.yml`.
`Uganda::plot_inputs::seed-visit-b-repeat` lists the column.

Measured (step `ugr-u11b`, patch on `d08cd844d`, cold, against `ugr-u4`'s
plot_inputs pickle): 149,278 rows both sides, every other column
frame-equal; per-wave counts in CONTENTS and pinned in the held test.

Tests: `tests/test_gh2123_uganda_value_purchased.py` (blank/zero/value,
admits no row, repeated rows sum over the same rows, two unpaired-group
cases, seed and merged seed group, absent column raises, question-after-
purchased-quantity wiring per wave, monetary registration and declarations;
held: the build with the value keys removed is frame-equal apart from the
column, per-wave counts, no negative). Synthetic frames in five plot_inputs
test files gained the value columns (NaN); the seed-map pin gained `value`.
Mutants: no pairing guard -> 2 failed; zero read as NA -> 1 failed; value
admits a row -> 2 failed.

### U12 / #2146 -- KgFactor_sold on crop_production, 2015-16 (commit 11)

Idiosyncrasy named: 2015-16's Q7d is spelled `A5AQ7D` in AGSEC5A (capitals,
unlike every other 5A name) and `a5bq7d` in 5B; and where the sold and
harvest units agree it equals Q6d on 96% of records (2,434 / 2,534 and
1,758 / 1,830), so it is often the harvest factor copied. Recorded, not
repaired. 5B has 12 positive Q7d with no sale.

Count first (step `ugr-u12cnt`, raw): positive 2,662 / 1,902, zero 2 / 5,
sales with Q7d blank 1,237 / 1,100; full table in CONTENTS.

Design: colmap key `kg_factor_sold`, 2015-16 conditions only; read with
`_require`, 0 -> NaN; Float64; optional in Uganda's `data_scheme.yml`
(the canonical `KgFactor_sold` declaration already exists). The comment block
that said "THE SOLD KG FACTOR IS STILL UNWIRED" now says it is wired for
2015-16 only.

Measured (step `ugr-u12pre`, patch on `3d6244023`, cold, against
`ugr-u10pre`'s crop_production pickle): 134,164 rows both sides, every other
column frame-equal, populated 2,662 / 1,902 in 2015-16 only.
Downstream (`ugr-u12sold`): `_sold_kg_factors` on the served frame -- 4,553
supplied, 11 rejected by the screen, 2,592 factors move (1,118 newly
resolved, 1,474 changed, median ratio 0.90, 188 beyond 2x); no served table
reads it.

Tests: `tests/test_gh2146_uganda_kgfactor_sold.py` (raw, 0 and blank NaN,
never the harvest factor, admits no row, absent column raises, only 2015-16
wired, declared optional; held: the only difference from an unwired build,
counts per visit). `test_gh1204` native column list and fixture,
`test_gh849` synthetic source gained the column. Mutants: fill from
`KgFactor` -> 2 failed; 0 kept -> 2 failed.

### U13 / #2152 -- 2005-06 household-by-crop harvests on Farm-level rows (commit 12)

Idiosyncrasy named: 2005-06 is the UNHS, not the UNPS. Its harvest is asked
per household and crop line (AGSEC7A / 7B, sections 7A / 7B of the
agriculture questionnaire), with no plot; the 4A / 4B rosters allocate crops to
plots without quantities, so any join would multiply harvests. The files carry
no value labels (the manual's annexes 7, 9, 10 are the code lists), 7A stores
blanks as 0, 7B's variable labels are mis-copied from 7A ("second season"),
and the sale has no unit of its own.

Count first (steps `ugr-u13prof`, `ugr-u13cnt`, `ugr-u13codes`, raw; the
questionnaire and manual read from the DVC copies, text extracted from the PDF
streams): table in CONTENTS. Crop names and Q3d (kg per unit) confirm the
crop and unit code schemes; Kg -> factor 1 on 98.3%.

Design: `FARM_CROP_COLMAPS['2005-06']` (kept apart from `CROP_COLMAPS`, whose
entries are plot-grain modules with crop rosters and which several tests
iterate), a `farm_level` branch in `crop_production_for_wave` (plot_id
'Farm-level', no parcel / plot, no roster lookup; a farm-level map naming a
parcel or plot raises), and a new `2005-06/_/crop_production.py` picked up by
the existing `find` rule (the sha-pinned Makefile is unchanged; `make -n`
lists 8 scripts). `CROP_VISIT_REFERENCE['2005-06'] = A (2004, 2), B (2005, 1)`
from the questionnaire headings -- documentary evidence as for 2011-12, not a
new decision; `crop_visit_reference('2005-06', 'A')` returns `(2004, 2)`.
Unmapped codes are dropped and counted (the existing rule); nothing is mapped
by name; no shared code table is edited.

Measured (step `ugr-u13pre`, patch on `dcf3add44`, cold, against
`ugr-u12pre`'s pickle): 134,164 -> 156,351 rows, other waves frame-equal,
2005-06 10,714 / 11,473, totals by household x crop x visit equal the
source's. `harvest_kg`: other waves unchanged; 2005-06 11,689 Farm-level
rows, 7.13M kg. `yield_kg`: no 2005-06 row in either mode. Site Q / reported
factor screen: identical reports, none for 2005-06.

Tests: `tests/test_gh2152_uganda_2005_farm_level.py` (Farm-level rows, line ids,
equal lines kept, Unit_sold NA, zero served, unknown unit / condition, roster
never joined even if declared, farm-level map naming a plot raises, marker
spelling, wiring and visit reference, harvest_kg keeps / yield_kg skips;
held: totals by household x crop equal the source, served <= raw, every row
Farm-level, harvest_kg keeps every household-crop). `test_gh2151` pins 2005-06
and checks `CROP_COLMAPS | FARM_CROP_COLMAPS`. `test_gh1204`: the barren-wave
cases run on a copy of the config tree without the 2005-06 script (a real-tree
case checks all 8 waves are native). Mutants: Farm-level keyed through
`_plot_key` -> 3 failed; Unit_sold borrowed from `u` -> 2 failed.

Follow-ups (not done, would move other waves): Annex 10 condition codes 10,
15, 25, 30, 34 and Annex 7 unit 74 "Gologolo" are absent from the shared
`harvest_conditions` / `harvest_units` tables; 850 "Curry" is absent from
`harmonize_crop`.

U13 note (after the node run): the held harvest_kg test first asserted that
harvest_kg keeps every household-crop; it keeps every household-crop WITH
kilograms (a 0 or NaN kg row drops in every wave). Fixed in a separate commit,
45aea03b3; the claim in this section reads "with kilograms".

U13 follow-up (commit 17, after the node suite at `cdae467f6`):
`tests/test_crop_kg_factor.py::test_uganda_harvest_kg_baseline` pins Uganda's
`crop_production` and `harvest_kg` totals with `134_164` (underscore
spelling; the pre-commit sweep searched `134,164` / `134164` and missed it).
Re-measured on the `ugr-final` build (step `ugr-u13pins`): rows 156,351,
known plot 155,948, harvest_kg rows 100,669, sum 49,156,063.668433905
(+7,126,356.675454274, all 2005-06 `Farm-level`), sources reported 116,939 /
survey_median 5,412 / none 10,321 / reported_implausible 522; the 2010-11
`Others specify` cell pins (8 / 59 / 705) and `unknown_plot_excluded` do not
move. Pins updated with a dated comment, plus a check that every Farm-level
harvest_kg row is 2005-06.

### U14 / #2068 -- 2011-12 ages of 99 served NA where no birth year (commit 14)

Idiosyncrasy named: GSEC2 2011-12 `h2q8` (age) and `h2q9c` (birth year) carry
no value labels; 99 is a mass point only in this round (116 against 0-3 at
94-98; other rounds 0-4); 9999 is the year code `_age_helpers.py` already drops;
`age_handler` keeps a stated age that disagrees with the birth date.

Count (step `ugr-u14cnt`, raw, base): 21,487 people; 116 at 99: year blank 41,
9999 67, recorded 8, out of range 0. Served at base: all 116 at 99.

Tier check (PR #2155): the read of GSEC2 decodes 0 cells of h2q8 / h2q9a-c,
warns nothing and attaches no `missing_codes` attrs; tier A lists only h2q9b
(`keep`, 99 unknown); Uganda has no curated file. So no tier decodes or
suspects the age, and the derivation is the only decode; the agreement is that
nothing is added to the tiers (pinned by a test).

Design: the 2011-12 wave hook (`2011-12/_/mapping.py`): `Age()` carries the raw
year as a fifth component; `unknown_age_rows` (stated 99 & year blank or 9999,
unreadable year raises); `withhold_unknown_age` (registered `function`);
`inputs_age_99_unknown` (registered `inputs`, GSEC2 rows at (t, i, pid)). Key
`Uganda::household_roster::age-99-unknown`, basis `derived-from-data` with the
ruling as evidence. `household_roster.Derivation` was already declared
optional in the canonical `data_info.yml` (Guinea-Bissau); no canonical edit.

Measured (step `ugr-u14pre`, cold): roster 144,704 rows both; 2011-12 Age NA
3,089 -> 3,197, Age 99 116 -> 8, key on the 108, 66 households; other waves
equal. household_characteristics: 28 households of 2011-12 change (F 51+ -20,
M 51+ -15, log HSize on the 28): a person with no age is in no bracket and not
in the size. anthropometry equal.

Tests: `tests/test_gh2068_uganda_age_99.py` (hook serves NA only where the year
is blank or coded, rule on the recorded year, other waves keep 99, registry,
tier agreement, rule not in the shared helper; held: counts, key on 108,
inputs join). Mutants: no year condition -> 2 failed; rule in the shared
helper -> 1 failed (the 2010-11 negative control).

Residuals: the 8 kept ages (six birth years that cannot fit 99) are served 99
by `age_handler`'s stated-age preference; a person with NA Age leaves
household size, not only the age brackets (framework behaviour, every
country).

U14 follow-up (commit 16, after the node suite at `cdae467f6`):
`tests/test_gh1045_uganda_roster_nonfinite.py::test_declared_four_age_components_and_nominal_reference[2011-12-2011]`
failed: it pins the `Age` formatter's output as the four cleaned components
[age, day, month, year], and U14 had appended the raw year as a fifth. The
hook now reads the cleaned year it already has: `unknown_age_rows` is "stated
99 and `clean_year` gives None" (blank, 9999, non-numeric, outside
1900-2100). The ruling's set is "blank or 9999"; no age of 99 in 2011-12 has a
year of the other kinds (count `ugr-u14cnt`: other 0), and the held test pins
41 + 67 = 108, so the sets are equal. The "unreadable year raises" clause is
gone (clean_year reads it as no year, as `age_handler` does). Mutants re-run:
no year condition -> 2 failed; rule in the shared helper -> 1 failed.

### Item 13 -- reducer comment (commit 15)

`uganda.py` plot_inputs reducer: "That sentence was measured on the visit-A
roster only. Since GH #1988 reads AGSEC4B too" -> "The counts above were
measured before GH #1988, on the visit-A roster only. Since #1988 reads
AGSEC4B too". Comment only (any byte of `uganda.py` moves every Uganda hash;
it rides the same re-warm as U4-U13).

---

## Round 2: the G5 follow-up rulings (2026-12-20)

The maintainer ruled on the round-1 stops and flags on 2026-12-20. The
authoritative text is G5 of `.coder/ledger/uganda-rulings-20261219.md`, added
to this branch from `development` (`17f069e20`) in its own commit
(`9f53159a7`). Compute moved to job 43587494 (n0150), at most 8 CPUs / 40G.

### 2005-06 crop visits -- accepted (G5)

"Accept the lane's reading from the questionnaire headings, A = (2004, 2),
B = (2005, 1)." `CROP_VISIT_REFERENCE['2005-06']` is unchanged; it is now a
ruling, not only the lane's reading. Recorded in the U13 entry of
`Uganda/_/CONTENTS.org`. No code moves.

### U8 / #2129 -- 2009-10 Q6d served as `KgFactor_raw` (G5)

Ruling: serve 2009-10 Q6d as a RAW column the kg ladder does not read; no
served kilogram may move; file the stated-mass screen rule separately.

Built: `kg_factor_raw` colmap key (2009-10 A/B only, `a5aq6d` / `a5bq6d`) ->
`KgFactor_raw` (Float64, 0 -> NA as for `KgFactor` / `KgFactor_sold`; admits
no row; never copied into `KgFactor`). Declared optional in Uganda's
`data_scheme.yml` and in the canonical `data_info.yml` `crop_production`
block, beside `KgFactor_sold`.

Name: `KgFactor_` + the distinguishing fact, as `KgFactor_sold`. Avoided
`KgFactor_reported` (the ladder's `reported` rung reads `KgFactor`, which is
also reported). Alternatives considered: `KgFactor_unscreened`,
`KgFactor_unread`. Flagged in the report as my choice.

Proof that no kilogram moves (three parts):
1. Static: `KgFactor_raw` appears in none of `transformations.py`,
   `quantity_audit.py`, `country.py`, `feature.py`, and none of them
   prefix-matches `KgFactor` (test).
2. Held 2009-10 sources (local private root): the builder with and without
   the key is frame-equal on every other column; `harvest_kg` frame-equal with
   the column dropped; rungs metric 7,606 / 7,644, none 4,383 / 3,276, all
   else 0, both ways. `KgFactor_raw` non-null 10,104 of 11,989 (A), 9,730 of
   10,920 (B).
3. Cold `crop_production` and the `harvest_kg` baseline pin: in the final
   re-measure below.

Mutant: wiring it as `kg_factor` (test
`test_2009_10_q6d_is_raw_and_not_the_ladder_factor`).

### U14 side effect / household size -- STOPPED on the ruling's own condition (G5)

Ruling (OVERRIDE): fix household size in this PR, so a member with an unknown
age counts in `log HSize` and in no age bracket (`roster_to_characteristics`);
measure every roster country. The coordinator's condition: "If the right rule
for a member with no age is unclear ..., write it up and stop."

**Counted before any edit** (base `04325397a`, cold, every roster country:
steps `ugr2-hcb` (builds), `ugr2-u14cnt3` (count, script
`scripts-ugr/u14b_count.py`), `ugr2-u14chk` / `ugr2-u14ng` / `ugr2-u14ug2`
(evidence)). The counter replicates the residence filter exactly: for all 35
countries that build, "kept members with Sex and Age known" equals the sum of
`round(exp(log HSize))` in the served base table (check 3, all OK). Armenia
and Nepal do not build at base (no microdata).

| | members newly counted | households | of which NEW rows |
|---|---|---|---|
| (a) every wave, as ruled | 23,903 | 12,702 | 360 |
| ... waves with a residence datum | 6,612 (21 countries) | 4,126 | 283 |
| ... count-everyone waves | 17,291 (6 countries) | 8,576 | 77 |

By country (members / households / new rows): Nigeria 15,703 / 7,216 / 66;
Uganda 4,102 / 2,445 / 0 (base; +35 at head); Malawi 1,133 / 561 / 166;
Timor-Leste 737 / 721 / 0; South Africa 497 / 315 / 10; Liberia 471 / 298 /
104; Niger 358 / 345 / 5; CotedIvoire 258 / 230 / 0; Mali 116 / 79 / 1;
Cambodia 109 / 105 / 0; EthiopiaRHS 99 / 96 / 1; Burkina Faso 74; Senegal 74;
Ethiopia 44; Kazakhstan 41; Benin 24; GhanaSPS 23; Guinea-Bissau 16;
Pakistan 11; Peru 5; Tanzania 3; Togo 2; China, GhanaLSS, Iraq 1. Every
column blank: 0 rows anywhere.

**Why it stops: a blank age is mostly a NON-member, not a member of unknown
age.** The roster questionnaires skip the age question for people who have
left, so the age `dropna` in `roster_to_characteristics` has been working as
a membership filter.
- Nigeria (no residence column; every roster line counts): W3 post-planting
  `s1q4` "IS THIS PERSON STILL A MEMBER OF THIS HOUSEHOLD?" is `2. NO` on
  exactly the 5,268 rows with a blank age, and on no other row; W3
  post-harvest `s1q4a` "DOES [NAME] STILL LIVE IN THIS HH?" is `2. NO` on
  exactly the 6,651 blank ages of 2016Q1, and on no other row; W2
  post-planting `s1q4` is `NO` on 2,168 of the 2,664 blank ages; W2
  post-harvest `s1q14` "DOES NAME STILL LIVE IN THIS HOUSEHOLD?" is `NO` on
  1,054 of 1,073.
- Uganda 2011-12 (`GSEC2`, residence filter `h2q5` = MonthsSpent > 0): of the
  3,320 blank ages, `h2q7` "residential status" is "Left permanently" on 2,827
  and "Guest" on 314; of the 1,297 that pass the residence filter (lived 1-11
  months), 1,165 left permanently, 81 are guests, 49 left 6 months ago, 1 is
  present. The residence filter admits people who left during the year; the
  age blank keeps them out.
- **The 35 people of the ruling's premise** (age 99, no birth year, MonthsSpent
  > 0, dropped from size by U14): `h2q7` "Left permanently" 28, "Guest" 3,
  "Usual member left 6 months ago" 2, "Usual member present" 2. Of all 108
  keyed rows, 93 left permanently. So base was counting 28 departed people in
  household size, and U14's side effect removes them; only 2 of the 35 are
  present members.

Options (none built):
- (a) As ruled, everywhere: +23,903 people in 12,702 households, two thirds of
  them Nigeria's departed members; 360 households enter
  `household_characteristics` with every age bracket 0.
- (b) Only in waves with a residence datum: +6,612 in 4,126 households
  (Uganda 4,137 at head, mostly "Left permanently"; Malawi 1,133; Liberia
  471; ...), 283 new zero-bracket households.
- (c) A marker on the `ResidenceMissingCode` precedent (#1983): count an
  age-NA person only where the build marks the age "asked, answer unknown".
  Uganda's 108 keyed rows would be its first instance and it would restore
  exactly the 35, of whom 28 left permanently. Needs an optional roster column
  and the framework edit.
- (d) Leave `roster_to_characteristics` as it is. U14's side effect stands:
  35 people out of 28 households' size, 33 of them departed or guests
  (28 left permanently, 3 guests, 2 left six months ago).
  Cross-country, nothing moves.
Cache cost of any of (a)-(c) in `roster_to_characteristics`: none (step
`ugr2-hp-rtc`, a no-op statement there against `ugr2-hp-head`: 0 of 559
tables, 0 of 2,345 waves, 0 btf, 0 fwimp); it runs at read time, so its cost
is served values only.
Recommendation: (d), and file a cross-country issue: the residence filter
admits members who left during the year (Uganda `h2q7` "Left permanently"
with `h2q5` 1-11), and Nigeria's "still a member" answers (`s1q4` / `s1q14`)
are not read as residence, so the age blank is doing the membership filter's
work. Fix membership there, then revisit age-unknown members.

Not touched, reported: kept rows with Age known and Sex NA are dropped from
every count too: 24,361 corpus-wide, 23,059 of them Mali 2018-19 (half that
wave's roster), 1,264 EthiopiaRHS; 177 rows have both NA. Households whose
every kept member has a blank age (Malawi 2016-17 165, Liberia 2018-19 104,
Nigeria 2012Q3 61, ...) look like roster or merge defects; for those
countries' owners (named in the lane's report, since this lane cannot write
to GitHub), not fixed.

The branch still serves U14's side effect: 28 households of 2011-12 lose 35
people from `log HSize` and from the 51+ brackets (cold, `ugr-final`).

### U15 / #2126 -- a household-level carry-forward: designed, counted, STOPPED on the condition (G5)

Ruling (OVERRIDE): a HOUSEHOLD-level carry-forward instead of a parcel link,
designed and counted before it is built. The coordinator's condition: if the
design forces a choice the ruling does not settle (a consumer's numbers moving
beyond these parcels, or a new grain), write up the options and stop.

**Design (H1).** A 2018-19 household carries the total served `Area` of its
2015-16 household's parcels (AGSEC2A + 2B, the served rule: GPS first, else
the farmer's estimate, > 2,500 acres screened) when:
1. it has a `GSEC1.t0_hhid` (`uganda._tracking_links('2018-19')`, the key
   `sample.ea` uses) naming a 2015-16 household with a parcel roster;
2. no other 2018-19 household names the same parent (split-offs would share
   the land);
3. every previously held parcel (asked the size-change question) answered
   "remained the same";
4. the number of previously held parcels equals the 2015-16 parcel count, so
   the unchanged set is the whole 2015-16 set without any parcel-ID link;
5. every one of those 2015-16 parcels has a positive served area.
It would be served as ONE row of 2018-19 `plot_features` with `plot_id='Farm-level'`
(the structural sentinel: "household-grain by design, not allocated to an
individual plot"), `Area` = the carried total, `MeasuredArea` /
`SelfReportedArea` / every attribute NA (a total of mixed GPS and estimates is
neither). Every unchanged parcel keeps its own row with `Area` NA, so nothing
is double counted. It would be registered as `Uganda::plot_features::unchanged-household-carry`
in `Uganda/_/derivations.yml`, inputs at input grain: the 2015-16 parcel rows
keyed to the 2018-19 household. Households that fail 1-5 would stay NA and be
counted in a warning and `attrs` (the 2026-12-19 follow-up ruling). Nothing
here is built.

**Count** (step `ugr2-u15hh3`, head `db745d024`, script
`scripts-ugr/u15_hh.py`; the frames are `plot_features_for_wave` on the raw
sources, before `id_walk`). 2018-19 serves 5,811 parcels; 1,240 have a
positive `Area` (new 1,065 of 1,740; increased 143 of 274; decreased 32 of
135; unchanged 0 of 3,662).

| class (waterfall) of the 1,921 households with an unchanged parcel | households | unchanged parcels |
|---|---|---|
| no `t0_hhid` | 37 | 60 |
| parent has no 2015-16 parcel roster | 134 | 187 |
| parent shared with another 2018-19 household | 3 | 5 |
| some previously held parcel changed size | 115 | 185 |
| previously held count differs from the 2015-16 count | 739 | 1,575 |
| ... 2018-19 fewer (480) / more (259) | | |
| a 2015-16 parcel has no positive area | 1 | 2 |
| **carried** | **892** | **1,648** |

Carried totals: 1,280.96 ha over 1,648 parcels (507 of them GPS-measured in
2015-16); per household median 0.81 ha, p90 2.62, p99 8.55, max 121.41. 132
carry households also have new parcels (83 with an area on every one).

**What it moves.** `farm_size` 2018-19: 763 households and 727.3 ha today; 803
carry households have no farm size today, so 1,566 households and 2,008.3 ha
after (+1,281 ha). `nb_plots`: +1 in 892 households, because it counts every
row (`transformations.nb_plots` = `groupby.size()`), although `data_info.yml`
says "a count of plots drops every such row". Site Q (`plot_features.Area`,
approximate, not run through `quantity_audit`): the 2018-19 positive-area p90
is 0.975 ha, so the upper line is 100 ha; one carried total (121.4 ha) would be
named, and 377 totals sit above the parcel p90, so household totals would
enter the reference cell of real parcels. `yield_kg` joins no `Farm-level`
plot (2018-19 crop plots are `{hhid}-{parcel}-{plot}`).

**Check: the carried total against the household's 2019-20 farm size**
(`gsec1.hhidold` -> 2018-19 household, one-to-one, every 2019-20 parcel with
an area; total = carried + the 2018-19 new parcels' area, where each has one):

| comparison | n | median ratio | median abs log | within 25% | within 2x | Spearman |
|---|---|---|---|---|---|---|
| **carried (H1) vs 2019-20** | 762 | 1.03 | 0.46 | 24% | 67% | 0.70 |
| observed 2018-19 vs 2019-20 (no unchanged parcel, every area) | 347 | 0.97 | 0.26 | 47% | 76% | 0.83 |
| 2015-16 vs 2019-20, households fully observed in 2018-19 | 255 | 0.88 | 0.51 | 24% | 59% | 0.60 |
| 2015-16 vs 2018-19, every parcel changed, counts match | 34 | 1.07 | 0.62 | 21% | 56% | 0.56 |
| null: carried vs another carry household's 2019-20 | 803 | 1.00 | 0.92 | 15% | 37% | -0.04 |
| without gate 4: some parcel changed (class 4) | 91 | 0.90 | 0.51 | 23% | 66% | 0.65 |
| without gate 5: 2018-19 fewer parcels | 301 | 1.35 | 0.48 | 27% | 65% | 0.56 |
| without gate 5: 2018-19 more parcels | 224 | 0.67 | 0.61 | 22% | 57% | 0.68 |

Read plainly: the carried total is not noise (null 37% within 2x, Spearman
-0.04), and it tracks the 2019-20 farm size somewhat better than a 2015-16
total does for households whose land was observed in 2018-19 (67% / 0.70 vs
59% / 0.60; different populations); it is well short of an observation one
year apart (76% / 0.83). The count-match gate is what keeps it unbiased:
without it the carried total is 35% too high where 2018-19 lists fewer
parcels and 33% too low where it lists more. The median ratio of about 1.0 is
partly heaping (estimates in round acres), not evidence by itself.

**Why it stops.** Every way of serving it forces a choice the ruling does not
settle:
- The `Farm-level` row would be the first household-grain row in any
  country's `plot_features` (a new grain for that table), and it moves
  `nb_plots` in 892 households and puts household totals into Site Q's parcel
  reference, unless `transformations.nb_plots` and `quantity_audit` learn to
  drop `Farm-level` rows (cross-country code; measured below at 0 hashes).
- The cross-wave read (2015-16 `AGSEC2A`/`2B` and 2018-19 `GSEC1` inside the
  2018-19 leaf) is covered by `Wave._input_hash` only where the script names
  those files as string literals (`scan_script_data_refs`); a read through
  `uganda.py` (as `_tracking_links` reads) is covered by the module text only.
  The 2018-19 script's "Independent Wave Leaves" pin would be re-pinned; whether
  a leaf that reads another wave's sources still counts as independent was
  not established.

Options:
- (a) The `Farm-level` row as designed, consumers unchanged: +892 rows, +1,281
  ha of `farm_size`, +803 households with a farm size; `nb_plots` +1 in 892
  households; Site Q names 1 row. One Uganda re-warm (already paid by this PR).
- (a') (a), plus `nb_plots` drops `Farm-level` rows (the doctrine already in
  `data_info.yml`) and Site Q leaves `Farm-level` rows out of the
  `plot_features.Area` cells: no other country has such a row, so no other
  served number moves, but the code is cross-country. Its hash cost, measured
  (steps `ugr2-hp-nbp`, `ugr2-hp-qa`: a no-op statement in
  `transformations.nb_plots` and in `quantity_audit._screen_cells`, against
  `ugr2-hp-head`): 0 of 559 tables, 0 of 2,345 waves, 0 btf, 0 fwimp each.
  Neither function is in any build fingerprint (both run at read time).
- (b) A separate household-grain table (e.g. `(t, i)`, carried area plus the
  count of unchanged parcels it covers): no new grain in `plot_features`, but
  a new table, and `farm_size` reaches it only if taught to.
- (c) Transform-only: the carry as a registered derivation whose inputs a user
  can call, served in no table. Nothing moves.
- (d) Leave NA (as served).
Recommendation: (a') with gates 1-5, if the maintainer accepts the first
`Farm-level` row in `plot_features`; else (c).

### Round 2 verification (builds at `db745d024`; later commits are docs only)

**Cold build of every Uganda table** (step `ugr2-head-all`, private data
root, against `ugr2-base-all` at `04325397a`, both on n0150): 22 of 27 tables
frame-equal (the same 22 as round 1). The five that move are round 1's five
with the same cells (`compare.py`, out/ugr2-cmp.txt): crop_production 134,164
-> 156,351 (+22,187 rows, all 2005-06; no existing column changed on a common
row; new `KgFactor_sold`, `KgFactor_raw`, `harvest_status`); plot_inputs
149,745 -> 149,278 (467 base-only rows; `Purchased` 3 and `u` 2 cells; new
`Value_purchased`); plot_features (new `MeasuredArea`, no cell changed);
household_roster (`Age` 108 cells, new `Derivation`); household_characteristics
(`F 51+` 15, `M 51+` 15, `log HSize` 28). The U8 held test
(`test_gh2129_uganda_kgfactor_raw.py`, its 10,104 / 9,730 pin included) runs
10 of 10, none skipped, on the head data root (step `ugr2-u8held`). The
counter behind the household-size counts matches the served household size in
all 35 built countries (0 differ).

**U8, part 3** (steps `ugr2-preu8` at `f51e226d0`, the commit before U8, and
`ugr2-u8cold`): head `crop_production` against the pre-U8 build, both cold:
the same 156,351-row index; the one added column is `KgFactor_raw` (Float64,
non-null on 19,834 rows, all 2009-10, = 10,104 visit A + 9,730 visit B as
held); frame-equal with it dropped; `KgFactor` non-null on 0 rows of 2009-10;
`harvest_kg` and `harvest_kg_factors` frame-equal; `harvest_kg` sum
49,156,063.668433905 on both (the `test_uganda_harvest_kg_baseline` pin);
rungs identical (reported 116,939, metric 23,679, survey_median 5,412, none
10,321, reported_implausible 522).

**Hash probe** (steps `ugr-hp-base`, `ugr2-hp-head`, `ugr2-hp-ctl`; whole
corpus): base -> `573ab3cf7` moves 28 of 559 `_table_cache_hash` (all
Uganda), 224 of 2,345 `Wave._input_hash` (all Uganda; 30 None both sides), 0
of 45 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`;
the round-1 head `3679c497a` -> `573ab3cf7` moves the same 28 / 224 / 0 / 0
(U8's `uganda.py` and `data_scheme.yml` lines), nothing outside Uganda; the
`KgFactor_raw` declaration in the canonical `data_info.yml` moves nothing.
Positive control (no-op in `food_kg_factors` on the head): 75 / 503 / 0 / 3
(Ethiopia 25 / 125, GhanaLSS 22 / 154, Uganda 28 / 224). Cost unchanged: one
cold Uganda re-warm. `transformations.py` is untouched, so the household-size
item (stopped) moves no hash.

**Mutants.** U8: wiring Q6d as `kg_factor` (the `CROP_COLMAPS` 2009-10 key
renamed) fails 4 tests of `tests/test_gh2129_uganda_kgfactor_raw.py`
(`test_2009_10_q6d_is_raw_and_not_the_ladder_factor`, the two served-raw
tests, `test_the_raw_factor_alone_admits_no_row`); restored, 8 pass. U15 and
the household-size item changed no code, so there is nothing to mutate.

**Tests** (node, `--dist=loadfile`, BLAS pins, private data roots, at
`05a4b53b1`; code as `db745d024`):
- step `ugr2-suiteA`, `-n 4`: every `tests/*uganda*.py`, the round-1
  cross-cutting files (test_derivations, test_gh1578_derivation_duplicates,
  test_schema_consistency, the three test_currency files, test_missing_codes,
  test_build_transform_hash, test_crop_kg_factor, test_median_price_valuation,
  test_gh1528_sold_condition, test_gh1457_malawi_farm_level_sales) and the new
  `test_gh2129_uganda_kgfactor_raw.py` (96 files; list
  `scripts-ugr/r2_suiteA.txt`): **2,369 passed, 0 failed**, 61 skipped.
- step `ugr2-suiteB`, `-n 3`: round 1's 62 files that mention Uganda by
  content, plus every test file naming `household_characteristics` or
  `roster_to_characteristics` (78 files after removing suite A's; list
  `scripts-ugr/r2_suiteB.txt`): **4,125 passed, 0 failed**, 120 skipped, 4
  xfailed. (Step `ugr2-suiteB2` ran the last 32 of those files again, `-n 4`:
  1,782 passed, 0 failed.)

**Merge with the labour lane** (step `ugr2-mt`, a fresh clone of the mirror):
`git merge-tree --write-tree sweep/labor-gate-20261220 HEAD` with the labour
branch at `1a0ba508996792a8518858f98c4fac2525abbac9` (2026-12-20 11:15) and
this branch at `05a4b53b1`: exit 0, tree `c64f38d72`, **no conflicts**.
Re-run with a fresh fetch (step `ugr2-mt2`): labour at
`82231a046c4cc0b3391acb4eef3efa5e623caa28` (2026-12-20 11:37; since
`1a0ba5089` only its ledger and Tanzania's CONTENTS.org changed) against this
branch at `838e4ab16`: exit 0, tree `2e2090b13`, no conflicts. Both
branches touch `Uganda/_/uganda.py`, `Uganda/_/CONTENTS.org` and
`lsms_library/data_info.yml`, in different hunks. On that merged tree (a local
commit in the step's clone, not published), the config-tier tests of
test_gh2129, test_gh1204, test_uganda_plot_labor_flag, test_derivations,
test_schema_consistency and test_gh1120_uganda_labor_observations: 383
passed, 0 failed. Both lanes move every Uganda hash, so the merge is one
Uganda re-warm.

**Scope checks** at `573ab3cf7`: `git diff --stat 04325397a...HEAD --
lsms_library/derivations.yml '*plot_labor*'` is empty; the `data_info.yml`
hunks are in the `plot_features` (731), `crop_production` (1,775: U12 and U8)
and `plot_inputs` (2,060) blocks; `uganda.py`'s hunks end before
`LABOR_SOURCES`; `git diff --check` is clean.

## Final verification (builds at `cdae467f6`; follow-ups re-verified at `3679c497a`)

**Test suite** (node, `-n 8 --dist=loadfile`, BLAS pins, private data root;
every `tests/*uganda*.py` plus test_derivations, test_gh1578_derivation_duplicates,
test_schema_consistency, the three test_currency files, test_missing_codes,
test_build_transform_hash, test_crop_kg_factor, test_median_price_valuation,
test_gh1528_sold_condition, test_gh1457_malawi_farm_level_sales):
- step `ugr-suite` at `cdae467f6`: 2 failed, 2,348 passed, 69 skipped. Both
  failures were this branch's: `test_crop_kg_factor.py::test_uganda_harvest_kg_baseline`
  (U13's row count; fixed in `3679c497a`) and
  `test_gh1045_uganda_roster_nonfinite.py::...[2011-12-2011]` (U14's
  five-component `Age`; fixed in `50660d694`). The U12 `HELD` B = 1,902 pin
  passed.
- step `ugr-suite2` at `3679c497a`: **2,351 passed, 0 failed**, 69 skipped.
- step `ugr-suite3` at `61af08331`: the 62 further test files that mention
  Uganda by CONTENT and touch a moved table or helper (`rg -li uganda tests`,
  filtered; selection by filename had missed two pin files already), plus the
  narrowed U14 test: **3,114 passed, 0 failed**, 122 skipped, 4 xfailed.
- step `ugr-final2` at `3679c497a`: household_roster, household_characteristics
  and crop_production frame-equal to the `cdae467f6` build, so the movement
  table below holds for the head; step `ugr-hp-final2`: the same hash
  footprint against base (28 / 224 / 0 / 0, Uganda only).


**Cold build of every Uganda table** (step `ugr-final`, private data root,
against `ugr-base-all` at `04325397a`): 22 of 27 tables frame-equal --
anthropometry, assets, cluster_features, earnings, enterprise_income, fct,
food_acquired, food_expenditures, food_prices, food_quantities, housing,
income, individual_education, interview_date, livestock,
months_food_inadequate, nonfood_expenditures, nutrition, people_last7days,
plot_labor, sample, shocks. The five that move, every moved cell attributed:

| table | rows base -> head | what moved | item |
|---|---|---|---|
| crop_production | 134,164 -> 156,351 | +22,187 rows, all 2005-06 Farm-level (10,714 A / 11,473 B) | U13 |
| | | new `harvest_status` (2011-12 on) | U10 |
| | | new `KgFactor_sold` (2015-16: 2,662 A / 1,902 B) | U12 |
| | | no existing column changed on any common row | |
| plot_inputs | 149,745 -> 149,278 | -467 visit-B seed repeats (27 / 111 / 83 / 61 / 185, 2011-12 ... 2019-20) | U4 |
| | | `Purchased` NA on 3 merged groups (2010-11 1, 2011-12 2) | U7 (i) |
| | | `u` from the quantity row on 2 rows (2018-19 coffee) | U7 (ii) |
| | | new `Value_purchased` | U11 |
| plot_features | 42,593 = 42,593 | new `MeasuredArea`; no existing column changed | U9 |
| household_roster | 144,704 = 144,704 | `Age` 99 -> NA on 108 rows of 2011-12; new `Derivation` | U14 |
| household_characteristics | 24,364 = 24,364 | 28 households of 2011-12: `F 51+` 15 cells, `M 51+` 15, `log HSize` 28 | U14 |

U6 (visit mapping), U5 (docs) and item 13 (comment) move no served value.
Downstream, on the head frames: `_sold_kg_factors` moves only 2015-16 rows
(1,496 A / 1,096 B; U12), none from U13; Site Q judges all 20,508 positive
2005-06 harvest quantities (each has a reference cell; max 68.75x its
reference) and names none; the reported-factor price screen files no 2005-06
report.

**Hash probe** (steps `ugr-hp-base`, `ugr-hp-final`, `ugr-hp-finctl`; whole
corpus): base -> `cdae467f6` (and -> `3679c497a`) moves 28 of 559 `_table_cache_hash` (all Uganda), 224 of
2,345 `Wave._input_hash` (all Uganda; 30 None both sides), 0 of 45
`build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`. No
other country moves: the `data_info.yml` declarations (MeasuredArea,
Value_purchased), the `currency.py` registry line and the `transformations.py`
docstrings move nothing outside Uganda. Positive control (a no-op statement in
`food_kg_factors` on the head): 75 tables (Ethiopia 25, GhanaLSS 22, Uganda
28), 503 waves (125 / 154 / 224), 0 btf, 3 fwimp -- the documented footprint.
Cost: one cold Uganda re-warm.

**CONTENTS edits outside the new dated entries** (additive, none in a labour
passage): three one-line "Settled 2026-12-20" pointers -- under the GH #1198
note that called serving 7A / 7B "#2152's question", and under the two
passages that called the 2011-12 ages of 99 unresolved.

**Scope checks:** `uganda.py`'s hunks against base end at base line 3,587
(`plot_features_for_wave`, `CROP_VISIT_REFERENCE`, `crop_production_for_wave`,
`CROP_COLMAPS`, `plot_inputs_for_wave`, `INPUT_COLMAPS` and the U4 seed-repeat
block after it); the labour code starts at base line 4,037 (`LABOR_SOURCES`)
and no hunk reaches it. `git diff --stat 04325397a...HEAD -- lsms_library/derivations.yml
'*plot_labor*'` is empty; the `data_info.yml` hunks sit in the `plot_features`
(line 697) and `plot_inputs` (2028) blocks, none in `plot_labor`;
`git diff --check 04325397a...HEAD` is clean.

---

## Review round 1 (review `8dd4720f` of PR #2206 at `044fd8dfb`, 2026-12-21)

Verdict REQUEST_CHANGES; four findings. Fixes are new commits on
`3d4b6f0eb`, none amended.

### F1 -- the Uganda invariance baseline (commit `3d4b6f0eb`)

U14 moves `var/household_roster.parquet` (108 ages, new `Derivation`), and
the fixture still held the old hash. Re-pinned: shape [147612, 5], the
`Derivation` column and dtype, content hash `0bffd6a8...6ee`; the other 52
entries byte-identical. Round 2 missed it because the invariance test skips
a missing or partial parquet and its suites ran on roots that never built
the full roster (step `ug15-skip` shows the three outcomes). The reviewer
confirms no other entry is stale.

### F2 -- `derivation_inputs` depended on the working directory (commit `317a186ef`)

`Country('Uganda').derivation_inputs('Uganda::plot_inputs::seed-visit-b-repeat')`
raised `KeyError: 'No table harmonize_crop at level .../lsms_library/.'` from
any cwd but a Uganda `_/`: `inputs_seed_visit_b_repeat` ->
`_seed_planting_roster` -> `_harmonized_codes` -> `get_categorical_mapping`
with its cwd-relative default `dirs` (`./`, `../../_/`). Builds never saw it
because wave scripts run with cwd = `<wave>/_/`.

Fix: `uganda._country_mapping_dirs()` = `[countries_root()/Uganda/_/]`,
passed as `dirs` by `_harmonized_codes`, `harmonized_unit_labels` and
`harmonized_food_labels`. No Uganda wave has a `categorical_mapping` of its
own (pinned), so builds resolve the same tables; the global level is still
appended last.

Every Uganda `inputs` callable from a neutral tmp directory (`u15_dinp.py`;
`ug15-dinp0` at `3d4b6f0eb`, `ug16-f23` with the fix):

| key | before | after |
|---|---|---|
| plot_inputs::seed-visit-b-repeat | KeyError, every wave and bare | 467 (27 / 111 / 83 / 61 / 185) |
| sample / cluster_features::agriculture-cover | 72 | 72 |
| household_roster::age-99-unknown | 108 | 108 |
| sample::ea-comm-link / ea-own-comm / ea-same-household / ea-tracking-key | 7,397 / 3,701 / 1,303 / 5,895 | same |
| shocks::year-inferred | 5,496 | 5,496 |
| sample / cluster_features::unlocated-identity | bare call refused ("pass wave="), by design (GH #2147); per wave 0 / 76 / 0 / 57 / 1 / 0 / 66 / 1 = 201 | same |

So only the seed key was broken; the two `unlocated-identity` entries work
when given `wave=`, as the reviewer said.

Test `tests/test_gh2206_uganda_inputs_cwd.py`: no wave mapping; the dirs name
the country level; six loaders equal from the country `_/`, a wave `_/` and
`tmp_path` (on the old loaders 7 of 8 config tests fail: the dirs test and
the six loaders); the seed key through `Country.derivation_inputs` from
`tmp_path` returns 467 (by wave as above, 2015-16 alone 83); every Uganda
`inputs` callable from `tmp_path` (first and last wave in scope).

### F3 -- 2005-06 Q3d, ruled 2026-12-21: `KgFactor_raw` until GH #2216 (commit `5d75f0faa`)

The maintainer ruled: serve 2005-06's Q3d as `KgFactor_raw`, like 2009-10,
until #2216's stated-mass rule lands; then wire both waves as `KgFactor`.
`FARM_CROP_COLMAPS['2005-06']` maps `kg_factor_raw` to `a7aq3d` / `a7bq3d`.

Stated-mass count, every wave, on `3d4b6f0eb`'s cold build (step
`ug16-stated`, `u16_stated.py`; positive harvests with a positive factor and a
unit stating a mass, `volume_as_mass=False`; a raw wave counted as if wired):

| wave | judged | > 10x (high / low) | passing the screen (high / low) |
|---|---|---|---|
| 2005-06 (Q3d) | 8,040 | 62 (48 / 14) | 23 (9 / 14) |
| 2009-10 (Q6d, raw) | 8,533 | 138 (109 / 29) | 46 (17 / 29) |
| 2010-11 | 9,129 | 76 (51 / 25) | 43 (18 / 25) |
| 2011-12 | 6,891 | 23 (10 / 13) | 16 (3 / 13) |
| 2013-14 | 5,455 | 25 (5 / 20) | 21 (1 / 20) |
| 2015-16 | 8,891 | 20 (6 / 14) | 14 (0 / 14) |
| 2018-19 | 4,414 | 52 (29 / 23) | 23 (0 / 23) |
| 2019-20 | 8,577 | 106 (64 / 42) | 44 (2 / 42) |

The reviewer's figures, reproduced; the six wired waves' 161 passing is the
same count as the #2128 diagnostic's Uganda 161 (count only; rows not
matched). 2005-06's 23 were served as 8,299 kg against
98,909 kg at the stated weights (`Sack (100 kgs)` 0.5-8 kg x7, `Gram` 18-50
x5, `Sack (120 kgs)` 1-10 x3, `Basket (5 kg)` 55 and 180, `Sack (50 kgs)` 1
x2, one each of four more).

Measured cold, step `ug16-f23` (the F2 + F3 patch on `3d4b6f0eb`, all 27
tables, against `ug15-base-all` = that code's build):
- 26 tables frame-equal (so F2 moves no served value); `crop_production`
  differs in `KgFactor` and `KgFactor_raw` only, on 20,245 rows, all 2005-06:
  same 156,351-row index, other waves frame-equal, 2005-06 equal on every
  other column, the new `KgFactor_raw` = the old `KgFactor` (9,677 A /
  10,568 B), `KgFactor` NA throughout 2005-06.
- `harvest_kg`, 2005-06: 11,689 rows / 7,126,356.675 kg -> 8,945 /
  3,894,610.460 kg; other waves frame-equal; total 49,156,063.668 ->
  45,924,317.453 kg; 97,925 rows (was 100,669).
- rungs of 2005-06's 22,187 rows: reported 20,162, survey_median 571, none
  1,454 -> metric 14,266, none 7,921. Corpus partition: reported 116,939 ->
  96,777, survey_median 5,412 -> 4,841, metric 23,679 -> 37,945, none 10,321
  -> 16,788, reported_implausible 522 -> 439.
- 6,363 of 2005-06's 20,508 positive quantities get no kilogram (13 before;
  the other 6,350 were reported 6,200, survey_median 150; step `ug16-none`):
  `Bunch (Small)` 1,599, `Bunch (Medium)` 1,500, `Number of Units (General)`
  974, `Heap (unspecified)` 792, `Sack (unspecified)` 522, `Bundle
  (Unspecified)` 510, `Bunch (Big)` 276, `Unknown` 121, ...
- No rung reads `KgFactor_raw`: `harvest_kg` and `harvest_kg_factors` of the
  new build are frame-equal with and without the column, `kg_factor_sources`
  equal; the static test (no kg module names the column) passes.
- The build warnings of all 27 tables are identical, base and F3 (step
  `ug16-warn`, the recorded `summary.json` warnings), `crop_production`'s 33
  included: the reported-factor price screen filed nothing for 2005-06 before
  either (U13 entry).
- Sold kilograms do not move: `_sold_kg_factors` resolves from `KgFactor_sold`
  and the unit label, never the harvest `KgFactor`, and its factors and counts
  on the full `crop_production` are equal, base and F3 (step `ug16-sold`).
  2005-06's `Unit_sold` is NA, so its sales fall back to the harvest `u`
  LABEL, as before.

Tests: `test_gh2152` (wiring key, served `KgFactor_raw`, `KgFactor` NA),
`test_gh2129` (2005-06 Q3d raw and never `kg_factor`; the raw-wave set is
{2005-06, 2009-10}; held 7A/7B: only difference, no kilogram moves, counts
9,677 / 10,568), `test_crop_kg_factor::test_uganda_harvest_kg_baseline`
re-pinned with a dated comment citing the ruling and #2216. Mutant (Q3d wired
as `kg_factor` again, run locally on the config tier): 4 fail,
`test_2005_06_q3d_is_raw_and_not_the_ladder_factor`, gh2152's `test_wiring`
and both `test_household_crop_lines_are_farm_level_rows`; restored, 16 pass.

Docs: U13 entry (served list; a dated paragraph with the counts above), U8
entry (one sentence), `data_scheme.yml` comment, the canonical `data_info.yml`
note (two instances, #2216). #2216 follow-up comment drafted with the table
above (`out/drafts/issue-2216-followup-20261221.md`).

### F4 -- disclosures (commit `25c414970` and the PR body)

- U4 pairs on the crop label: 467 pairs, 466 on raw codes; 2019-20 B row
  7518 code 810 paired with A code 811, both `Coffee`. Now in the U4 entry.
- Warnings, from the `ugr2-base-all` (`04325397a`) and `ug15-base`
  (`044fd8dfb`) builds' recorded warnings: `crop_production` gains a
  `NullReadWarning` for `intercropped` in 2005-06, and the `harvest_month`
  one now names 2005-06 as well as 2009-10; `ClusterIdentityWarning` covers
  four boundaries (2005-06 .. 2019-20) instead of three; `plot_inputs`'
  implausible-quantity warnings name 3 rows in 2015-16 (was 4) and 13 in
  2019-20 (was 14), because the dropped seed copies held them.
- Under `LSMS_READ_STRICT=1`, `crop_production(waves=['2005-06'])` returned 0
  rows at `04325397a` (step `ug15-strb`) and raises `NullReadError`
  (`harvest_month` 100% null over 22,187 rows) at `3d4b6f0eb` (`ug15-strh`).
  The all-waves call already raised at base.
- U12: `KgFactor_sold` moves `_sold_kg_factors`' output on 2,592 rows of
  2015-16 (1,118 newly resolved, 1,474 changed); no served table reads it.
- The branch is not strictly one commit per item: U4, U13 and U14 have
  follow-ups, and the review fixes are their own commits.

### Verification at the tip (builds and tests at `25c414970`; the ledger commit after it is docs only)

- **Cold, every table** (step `ug16-tip`, a fresh private root; "Uganda root
  exists at start: False"): 27 of 27 built, all 27 frame-equal to the
  `ug16-f23` patched build.
- **Invariance**: `scripts/check_uganda_invariance.py --complete` on that root:
  "COMPLETE: 53/53 entries, 265/265 required field comparisons; verification
  PASSED"; `tests/test_uganda_invariance.py` on it: 53 passed, 0 skipped.
- **`derivation_inputs` from a neutral directory** (`u15_dinp.py`): every
  Uganda entry works; `seed-visit-b-repeat` 467 bare and by wave; the two
  `unlocated-identity` entries 201 by wave, bare call refused by design.
- **Hash probe** (steps `ug16-hpb` at `3d4b6f0eb`, `ug16-hph` at
  `25c414970`; whole corpus): 28 of 559 `_table_cache_hash` (all Uganda),
  224 of 2,345 `Wave._input_hash` (all Uganda; 30 None both sides), 0 of 45
  btf, 0 of 38 fwimp. `uganda.py` and `data_scheme.yml` are build inputs of
  every Uganda table; the canonical `data_info.yml` note moves nothing. One
  cold Uganda re-warm, the same one round 2 already costs.
- **Suite A** (step `ug16-tip`, `-n 4 --dist=loadfile`, BLAS pins, on the warm
  root): round 2's list plus every `tests/*uganda*.py` at the tip (97 files):
  **2,428 passed, 0 failed, 15 skipped**, all 15 in
  `test_uganda_api_vs_replication.py` (replication package not on the node).
- **The gated tests by name** (step `ug16-named`, `-v`, same root): 59
  passed, none skipped, among them
  `test_seed_repeat_inputs_through_country_from_a_neutral_directory`,
  `test_every_uganda_inputs_callable_from_a_neutral_directory`,
  `test_held_2005_06_raw_factor_moves_no_kilogram[A/B]`, the 2009-10 held
  pair, gh2152's three held tests, `test_uganda_harvest_kg_baseline` and
  gh1988's held tests.
- **Suite B** (step `ug16-tipB`, `-n 3`, a separate cold private root):
  round 2's suite B list plus 34 more files that mention Uganda with a crop,
  kg, `plot_inputs` or derivation term (86 files after removing suite A's;
  `scripts-ugr/r3_suiteB.txt`): **4,588 passed, 0 failed, 122 skipped, 5
  xfailed**. The skips are environmental: Nepal / Armenia with no microdata,
  other countries' caches not warm in that root, and two in
  `test_panel_attrition` that need a warm Uganda roster that root never built.
  Slurm recorded one `oom_kill` event in this step (16G cap); pytest reported
  no lost worker, no error and rc 0, so it hit a child process, which one is
  not known.
- `git diff --check` clean; no parquet in the config tree; scope: no change to
  `derivations.yml`, Uganda `plot_labor` code or the `plot_labor` block of
  `data_info.yml` (the `data_info.yml` hunk is in `crop_production`'s
  `KgFactor_raw`).

## Draft PR body

(Round 3, 2026-12-21, after review `8dd4720f`; replaces the round-2 draft.)

**Title:** Uganda: the 2026-12-19/20 rulings (U4-U14, U8 as a raw column); U15 and household size stopped on their conditions

Implements the maintainer's Uganda rulings of 2026-12-19 and their
2026-12-20 follow-ups (G5 of `.coder/ledger/uganda-rulings-20261219.md`), and
the 2026-12-21 ruling on review finding 3. One commit per item, except that U4,
U13 and U14 have follow-up commits and the review fixes are their own; record
in `.coder/ledger/sweep-uganda-rulings-20261220.md`, per-item entries in
`Uganda/_/CONTENTS.org`.

Resolves #2151
Resolves #1988
Resolves #2122
Resolves #2101
Resolves #2152 (its scope, serving AGSEC7A/7B, is done; the code-table gaps found doing it are a new issue, R4)
Addresses #2068 (the ages of 99 are served NA as ruled; the follow-up to count an age-unknown member in household size was stopped on its condition, question below)
Addresses #2129 (2009-10 Q6d served as the raw `KgFactor_raw`, read by no kg rung; wiring it waits on the stated-mass screen, #2216)
Refs #2216 (2005-06 Q3d is served as `KgFactor_raw` too, ruled 2026-12-21; both waves are wired when the rule lands)
Addresses #2153 (the ruled scope is done; status-only rows were ruled out)
Addresses #2123 (`Value_purchased` served; the purchase-above-use check belongs to the shared sale/use diagnostic, A5, not here)
Addresses #2146 (2015-16 `KgFactor_sold` served raw; no sold-above-harvest flag; no other wave's sold factor wired)
Addresses #637 (closed; the two Uganda seed-group reducer choices, U7 (i)-(ii))
Refs #2126 (U15: the household-level carry was designed and counted, and stopped on its condition; question below)

| item | issue | what | served change |
|---|---|---|---|
| U6 | #2151 | 2009-10 crop visits recorded as A = (2009, 1), B = (2009, 2) from the fieldwork dates | none |
| U7 | #637 | merged seed groups: `Purchased` NA where answers disagree; unit from the quantity row | 3 `Purchased`, 2 `u` cells |
| U4 (d) | #1988 | a visit-B seed planting equal to visit A's (quantity, unit, month, year) leaves `plot_inputs`, a registered deletion | -467 rows; `seed_kg` -68,357 kg |
| U5 | #2122 | the 2019-20 purchase unit and `volume_as_mass` documented | none |
| U9 | #2101 | optional `MeasuredArea` (GPS only) on `plot_features` | new column |
| U10 | #2153 | optional `harvest_status` on existing `crop_production` rows | new column |
| U11 | #2123 | optional monetary `Value_purchased` on `plot_inputs` | new column |
| U12 | #2146 | 2015-16 Q7d as raw `KgFactor_sold` | new column |
| U13 | #2152 | 2005-06 AGSEC7A/7B on `plot_id='Farm-level'` rows; visits A = (2004, 2), B = (2005, 1), accepted (G5); Q3d as raw `KgFactor_raw` (ruling 2026-12-21, #2216) | +22,187 rows; `harvest_kg` +8,945 rows, +3,894,610 kg |
| U14 | #2068 | 2011-12 ages of 99 with no birth year served NA, a registered derivation | 108 `Age`; 28 households' characteristics |
| U8 | #2129 | 2009-10 Q6d as raw `KgFactor_raw` (`KgFactor_` + the distinguishing fact, as `KgFactor_sold`; the name is the lane's choice) | new column (19,834 values, and 2005-06's 20,245); no kilogram moves |
| 13 | -- | a reducer comment dates its counts | none |

Cold, every Uganda table against base: 22 of 27 frame-equal (all `food_*`,
`nutrition`, `plot_labor` among them); the five that move are attributed cell
by cell in the ledger. U8 against the commit before it: frame-equal with
`KgFactor_raw` dropped, `harvest_kg` and its factors frame-equal. Hash probe:
28 Uganda tables and 224 Uganda wave hashes move, nothing else in the corpus,
0 btf, 0 fwimp (positive control in `food_kg_factors`: 75 / 503 / 0 / 3); the
review fixes, probed alone (`3d4b6f0eb` -> `25c414970`), move the same 28 /
224 / 0 / 0, because `uganda.py` is a build input of every Uganda table. One
cold Uganda re-warm.

Tests: one new file per item, each with a mutant a test catches (in the
ledger); the Uganda suite, the cross-cutting files and every roster /
`household_characteristics` test file on the node.

**Review round 1** (`8dd4720f`, 2026-12-21; ledger section "Review round 1"):
- **F1** (`3d4b6f0eb`): the Uganda invariance baseline re-pinned for U14's
  `household_roster` (108 ages, new `Derivation`); on a cold all-table root
  the `--complete` checker matches 53 of 53 entries.
- **F2** (`317a186ef`): `Country('Uganda').derivation_inputs(...)` for the
  U4 seed key raised `KeyError: 'No table harmonize_crop ...'` from any
  working directory but a Uganda `_/`. The Uganda code-table loaders now read
  `countries_root()/Uganda/_/`; from a neutral directory the call returns the
  467 rows. Every other Uganda `inputs` callable already worked; the two
  `unlocated-identity` entries take `wave=` (a bare call is refused by
  design). No served value moves; `uganda.py` is a build input, so every
  Uganda hash moves (above).
- **F3** (`5d75f0faa`), ruled 2026-12-21: 2005-06's Q3d is served as
  `KgFactor_raw`, as 2009-10's Q6d is, until the stated-mass rule of #2216
  lands. Wired as `KgFactor`, 62 of its 8,040 judged reports were more than
  10x from the stated weight and the screen passed 23 (8,299 kg served
  against 98,909 kg stated). Cost, cold: 2005-06 `harvest_kg` 11,689 rows /
  7,126,357 kg -> 8,945 / 3,894,610 kg; 6,363 of its 20,508 positive
  harvests, in units stating no mass (bunches, heaps, `Number of Units
  (General)`, `Sack (unspecified)`), get no kilogram (13 before). Every other
  wave and table is unchanged, as are the build warnings and the sold-unit kg
  factors; no rung reads `KgFactor_raw`.
- **F4**, disclosed here:
  - `crop_production` gains a `NullReadWarning` for `intercropped` in
    2005-06 (not asked), and the `harvest_month` one now names 2005-06 too;
  - `ClusterIdentityWarning` on `crop_production` covers four wave
    boundaries instead of three, as 2005-06 joins;
  - the `plot_inputs` implausible-quantity warnings name 3 rows in 2015-16
    (was 4) and 13 in 2019-20 (was 14): the dropped seed copies held them;
  - under `LSMS_READ_STRICT=1`, `crop_production(waves=['2005-06'])`
    returned 0 rows at base and now raises `NullReadError` (`harvest_month`
    is 100% null over its 22,187 rows); the all-waves call already raised;
  - U12's `KgFactor_sold` moves the output of
    `transformations._sold_kg_factors` on 2,592 rows of 2015-16 (1,118
    newly resolved, 1,474 changed); no served table reads it;
  - U4 pairs a visit-B planting with visit A's on the crop LABEL: 467 pairs,
    466 on raw codes (2019-20 codes 810 and 811, both `Coffee`). In the
    CONTENTS entry.

**Stopped, with a question each** (counts in the ledger, round 2):
- **Household size (#2068 follow-up).** Counting an age-unknown member in
  household size would add 23,903 people to 12,702 households in 25
  countries. Most are not members: Nigeria W3's "still a member?" is NO on
  exactly the 5,268 blank ages of 2015Q3; of the 35 Uganda people the ruling
  was about, 28 left permanently (`h2q7`). Options: (a) as ruled, everywhere;
  (b) only where the wave has a residence question; (c) a marker on the
  #1983 `ResidenceMissingCode` precedent (moves exactly the 35); (d) leave it
  and fix membership first (new issue, R10). Recommendation (d).
- **U15 (#2126).** A household carry of the 2015-16 parcel total reaches 892
  of 1,921 households (+1,281 ha of 2018-19 `farm_size`) and tracks the
  2019-20 farm size (67% within 2x, Spearman 0.70; a random pairing 37%), but
  its only carrier is a `plot_id='Farm-level'` row, the first household-grain
  row in any `plot_features`, which `nb_plots` would count and Site Q would
  judge as a parcel. Options (a) row as is, (a') row plus `nb_plots` / Site Q
  dropping `Farm-level` rows (those two edits move no hash, measured), (b) a household table, (c) a registered
  derivation served nowhere, (d) leave NA. Recommendation (a'), else (c).

Not in this PR: U16 (design note); U17 (another lane). Uganda `plot_labor`
and `lsms_library/derivations.yml` are untouched.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---

## Residual issue drafts

**R10. NEW ISSUE (cross-country, tier B), "household_characteristics: the
residence filter admits departed members, and the age blank is doing the
membership filter's work".** Body: "`roster_to_characteristics` keeps a
member whose months present are > 0, and drops any member with no age. The
roster questionnaires skip age for people who have left, so the age drop has
been filtering departures. Uganda 2011-12: 1,297 blank-age people pass the
residence filter (`h2q5` 1-11 months); `h2q7` says 1,165 left permanently and
81 are guests. 1,439 people WITH an age are also recorded 'Left
permanently' (how many of them pass the filter is not counted yet). Nigeria (no residence column): W3 `s1q4` 'still a member?' is NO on
exactly the 5,268 blank ages of 2015Q3, and W3 PH `s1q4a` 'still lives in
this HH?' on exactly the 6,651 of 2016Q1; W2 2,168 of 2,664 (PP) and 1,054
of 1,073 (PH `s1q14`). Corpus: 23,903 kept blank-age members with a sex, 17,291
of them in count-everyone waves. Ruled 2026-12-20 (G5) that an age-unknown
member counts in household size; the count showed that most of them are not
members, so it was stopped (Uganda rulings PR, ledger). Proposed: read a
membership / residential-status answer where the roster has one (Uganda
`h2q7`, Nigeria `s1q4` / `s1q14`), measure each country, then count genuinely
age-unknown members in size. Also: 24,361 kept members with an age and no sex
are dropped from every count (Mali 2018-19 23,059)."

**R9. NEW ISSUE (G5 asks for it), tier B (silent wiring: wrong kilograms
served; the rule is ruled, the corpus measurement is not done).**
Title: "harvest_kg: reject a reported KgFactor more than 10x from the mass
its unit's label states (all countries; measure first)".
Body: "Ruled @ligon 2026-12-20 (G5 of `.coder/ledger/uganda-rulings-20261219.md`,
#2129): a reported crop factor more than 10x from the mass its unit's label
states is rejected, in every country, measured across the corpus before it
lands. Today `_screen_reported_factors` rejects only a `Kg` factor far from 1,
a factor over the 250 kg ceiling and a year-like value, and `reported`
outranks `metric`, so a contradicted factor is served.
Evidence. Uganda 2009-10 Q6d, counted wired-as-`KgFactor` (not served; it is
`KgFactor_raw` since #2129): 138 of the 8,533 positive harvests with both a
positive Q6d and a stated mass disagree by more than 10x; the screen rejects
92 and passes 46 (17 high: 10 `Gram` at 0.03-0.05 kg per gram, 3 `Basket (2
kg)` at 80-100, ...; 29 low: 21 `Sack (100 kgs)`, ...; 16 report 1 kg per 100
kg sack). In Uganda's six wired waves #1755's price screen names 45 low
passing factors (0.2-2 kg on `Plastic Basin (15 lts)` / `Tin (Debe) (20 lts)`,
26 at exactly 1; 8-15 on `Sack (unspecified)`), but those units state a
VOLUME or nothing, so whether the rule covers them is part of the design:
under `volume_as_mass=True` a litre label states a mass, otherwise not.
To do: (1) define 'states a mass' (metric labels only, or volume labels under
`volume_as_mass`); (2) count, per country and wave, the reported factors more
than 10x off in each direction and where each row would land (`metric`, else
`inferred` / `none`); (3) measure served `harvest_kg` before/after;
(4) `transformations.py` edit: the fingerprint of every country whose scripts
import the kg ladder (Ethiopia, GhanaLSS, Uganda via
`framework_imports_fingerprint`). Then wire Uganda 2009-10 Q6d as `KgFactor`
and retire `KgFactor_raw`."
Filed as #2216. Since the 2026-12-21 ruling 2005-06's Q3d is raw too, so
"six wired waves" above is now six wired plus two raw; a follow-up comment
with all eight waves' counts (review round 1, F3) is drafted at
`out/drafts/issue-2216-followup-20261221.md`.

**R1. #2129 (U8), comment:** "2009-10 Q6d is not wired. The ruling's
condition was that the reported-factor screen and the 250 kg ceiling reject
the 138 reports more than 10x from the unit's stated mass; 92 are rejected and
46 pass (17 high, 29 low; 16 of the low report 1 kg per 100 kg sack). Wired as
ruled, those 46 would be served at the reported factor because `reported`
outranks `metric`. Options: (a) do not wire; (b) wire, and reject a reported
factor more than 10x from a stated mass in `_screen_reported_factors`, all
waves and countries, measured first; (c) wire with a 2009-10 mask; (d) serve
Q6d as a raw column the ladder does not read. Recommendation (b), else (d)."
(Full counts: ledger, U8.)
Superseded 2026-12-20: the maintainer chose (d) and asked for (b) as a
separate issue (G5). Built as `KgFactor_raw` (round 2, U8); the screen rule
is R9. New comment for #2129: "2009-10 Q6d is served as `KgFactor_raw`
(10,104 visit-A and 9,730 visit-B positive values), a raw column no kg rung
reads: no served kilogram moves. Wiring it as `KgFactor` waits on the
stated-mass screen (new issue, R9)."

**R2. #2126 (U15), comment:** "No carry-forward built. Link rate 78% (2,864
of 3,662 unchanged parcels), but the preloaded attributes (size, location,
tenure, soil, topography) are not released for unchanged parcels, the one
comparable stable feature (owned vs use rights) disagrees on 16% (52% of
linked use-rights parcels), and a parcelID match predicts nothing a different
parcel of the same household does not. Options: (a) leave NA; (b) carry only
corroborated links; (c) request the wave-6 preload; (d) a household-level
carry. Recommendation (a), and (c) as the only route to the survey's own
link." (Full counts: ledger, U15.)
Superseded 2026-12-20: the maintainer chose (d), a household-level carry,
designed and counted first (G5); it stopped again (round 2, U15). New comment
for #2126: "Household-level carry-forward designed and counted, not built. It
reaches 892 of the 1,921 households with an unchanged parcel (1,648 of 3,662
parcels; the gates: a tracked parent with a parcel roster, no shared parent,
every previously held parcel unchanged, the same parcel count as 2015-16, every
2015-16 parcel with an area) and adds 1,281 ha to 2018-19 `farm_size` (727 ->
2,008 ha; 803 households gain one). Against 2019-20 farm size it is within 2x
for 67% (Spearman 0.70), against 59% (0.60) for a 2015-16 total and 76% (0.83)
for an adjacent-wave observation; random 37% (-0.04). Not built because the
carrier that reaches `farm_size` is a `plot_id='Farm-level'` row, the first
household-grain row in any `plot_features`: `nb_plots` would count it (+1 in
892 households) and Site Q would judge household totals as parcels. Options:
(a) the row as is; (a') the row plus `nb_plots` / Site Q dropping
`Farm-level` rows; (b) a household table; (c) a registered derivation served
nowhere; (d) leave NA. Recommendation (a'), else (c). Separately, 2018-19's
new and resized parcels lack an area too (909 of 2,149)." (Full counts:
ledger, round 2, U15.)

**R3. #2146, follow-up:** sold-above-harvest flags (the issue's second ask)
are not built, and only 2015-16 carries `KgFactor_sold`; check whether other
waves ask a sold-unit factor before wiring. 2015-16's Q7d equals Q6d on 96% of
same-unit records (copied, recorded not repaired); `_sold_kg_factors` now reads
4,553 supplied factors (11 rejected) and moves 2,592 sold factors.

**R4. New issue, "Uganda 2005-06 crop codes missing from the shared tables":**
manual Annex 10 condition codes 10, 15, 25, 30, 34 (64 lines) are not in
`harvest_conditions`; Annex 7 unit 74 "Gologolo (4 - 5 lts)" (71 lines) is
not in `harvest_units`; Annex 9 crop 850 "Curry" (1 line) is not in
`harmonize_crop`. Served as `unknown_condition` / `Unknown` / dropped. Adding
them moves other waves wherever the codes occur; measure first.

**R5. #2068, follow-up note:** the 8 kept ages of 99 have a recorded birth
year, and six of them (1979, 1988, 1994, 1995, 2007, 2008) cannot be 99:
`age_handler` keeps the stated age when the birth date disagrees by more than a
year. Kept as ruled. Separately, a person with NA `Age` leaves
`household_characteristics`' household size as well as its age brackets
(framework behaviour, every country): 35 of the 108 were counted before, in
28 households. Superseded 2026-12-20: the maintainer ruled
to fix household size in this PR (G5); the count stopped it (round 2, "U14
side effect"): 28 of the 35 left permanently, and a blank age marks a
departed member across the corpus (Nigeria `s1q4`). See R10.

**R6. #2153, note:** status-only records (immature crops, 2019-20 B's 109
partial harvests with blank quantities) have no row and stay unserved, as
ruled.

**R7. #637 / U7, note:** merged seed groups' `Improved` still takes `max`
(not ruled).

**R8. #2190, note:** not mooted by U6 (`_UnprovedUgandaCropWave` reads input
keys, not the visit mapping).
