# Prior-Art Ledger — sweep-malawi-ethiopia-20261220 (Malawi and Ethiopia owner lane)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md` and `lsms_library/data_info.yml` rather than re-copying.
> Lane: "Sue (Malawi-Ethiopia owner)". Branch `sweep/malawi-ethiopia-20261220`,
> base development `04325397a` (PR #2180 merged; #2155, #2164, #2173, #2174,
> #2175 merged before it).

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not connect
in this session (`CONNECTION_CLOSED`); `rg` call-site sweeps stood in for
`gitnexus_impact` (CLAUDE.md "Code intelligence" table), and `git diff --stat`
plus the tests below for `gitnexus_detect_changes`.

## §1 Task, restated

Five queue items, in order, one commit per item that changes anything.

| item | reconciliation on `04325397a` | outcome |
|---|---|---|
| #2078 Malawi IHS4/IHS5 FIES helpers | open-valid: `_fies_yesno` in `2016-17/_/mapping.py` and `2019-20/_/mapping.py` reads the string `'1'` as yes | code + test, commit `(issue 2078)` |
| #2141 Ethiopia Section 5 `_f` flags | resolved by `d66476bdc` (PR #2169, merged 2026-12-19) | no code; draft close comment |
| #1960 Site Q and `plot_labor` | resolved by `3aa755f8a` (PR #2169) | no code; draft close comment |
| #2085 current-area donor breakdown | partial: the CONTENTS note is in (`Malawi/_/CONTENTS.org:53`); the diagnostic is not | code + test in `food_audit.py`, commit `(issue 2085)` |
| #2140 sale above harvest (stretch) | open; ruling A5 (one shared report-only screen, with #2112, #2139, #2144, #2146, #2071) is a recommendation, not ruled; PR #2169's ledger lists it as awaiting a ruling | measured, no code, nothing in the diff; stopped (§6 Q1) |

Commits: `da2e161cc` (#2078), `6ff16aa63` (#2085), then this ledger. `da2e161cc`
replaced `f19947ba9` on the lane branch: the hook published `f19947ba9` (code and
test), and the #2078 CONTENTS entry was added by amend after the cold
measurement, then pushed with `--force-with-lease` pinned to `f19947ba9`.
`git diff --stat f19947ba9 da2e161cc` is
`Malawi/_/CONTENTS.org` only (19 insertions, 1 deletion), so the tests, mutants
and frame comparison taken at `f19947ba9` stand for `da2e161cc`, and the hash
probe confirms it (0 moved between the two).

**Correction from the coordinator (2026-12-20), recorded:** never amend, rebase
or force-push a published commit again, lease or not; every commit is published
to the shared mirror at once. A correction is a new commit. No repair was asked
for `da2e161cc`, and every later change in this lane is a new commit:
`a3f46cbe3` (docs: `current=` in the country guide), `b4f0ecb03` (Malawi
CONTENTS corrections found on the full read), `155e2f793` (docs: what the
labels are), then this ledger update. None of them changes code.
Then `55d1b3a2d` (ledger) and the coordinator's `0d47d3c40` (the
`valuation_support` docstring: "Those are a wave's reported labels, which need
not be where a household lived that wave"). PR #2199 was opened at `0d47d3c40`
and merged into development as `9b1978096` on 2026-12-20; `9b1978096` has the
same tree as `0d47d3c40`. The review's findings F1-F10 are taken up on
`sweep/mwe-followup-20261220` (ledger `.coder/ledger/mwe-followup-20261220.md`).

`food_security` is a Wave-path YAML table (`hh_t13`..`hh_t20` through
`mapping.fies_yesno` / `fies_score`). `valuation_support` is the opt-in,
read-only #1998 audit beside `food_expenditures(valuation='median_price')`; it
is not a table and reaches no build fingerprint.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|--------|------|--------------|---------|----------------------|
| `_fies_yesno`, `fies_yesno`, `fies_score` | `Malawi/{2013-14,2016-17,2019-20}/_/mapping.py` | per-item FIES binarisation and the 0-8 score | yes (`tests/test_gh2077_fies_wave.py`) | extend the two later helpers; 2013-14 unchanged |
| `df_data_grabber` myvars apply | `lsms_library/local_tools.py` | `df[s].apply(f)`; catches only `AttributeError` | yes | reuse: a raise from the helper reaches the caller |
| `get_dataframe(..., convert_categoricals=True)` | `local_tools.py` | the Wave path hands the helper value labels | yes | reuse |
| `missing_codes` tier A/B | `lsms_library/missing_codes.py`, GH #1983 | `hh_t13`..`hh_t20` are `keep` (labelled categorical) | yes | unaffected |
| `valuation_support`, `_Support`, `_summarize` | `lsms_library/food_audit.py` | #1998 donor-count audit, positional observer on the ladder | yes (`tests/test_food_valuation_support.py`) | extend: optional `current=` |
| `_median_price_rung` / `median_price_valuation(_observe_cells=)` | `lsms_library/transformations.py` | calls the observer once per ladder level with the cell keys and the usable-donor mask | yes | reuse unchanged; `transformations.py` not edited |
| `PURCHASE_GAP_QUALIFIED_GEO` | `transformations.py` | `{'District': 'Region'}`: a District is a place only within its Region (GH #2156) | yes | reuse for the current-area key |
| `Country.sample()` `District` / `Region` | Malawi 2024-25 cover | the household's current cover labels | yes | the caller passes them as `current=` |
| `quantity_audit._SCREENED_COLUMNS` (`plot_labor`) | `lsms_library/quantity_audit.py:584` | #1960's Site Q entry, landed in `3aa755f8a` | yes (`tests/test_gh1960_plot_labor_site_q.py`) | evidence for the #1960 close |

## §3 Definitions & conventions in force

- A failure must not read as absence: CLAUDE.md "A Failure Must Not Read as
  Absence". `FiesCodeError` subclasses `Exception`.
- Missing-value codes: CLAUDE.md "Missing-value codes in source files" (GH #1983).
- Derived values / no served value may move: CLAUDE.md "Derived Values"; the
  #2085 diagnostic is read-only and changes no frame.
- Valuation ladder `v` -> `District` -> `Region` -> national, District keyed with
  its Region: CLAUDE.md "Purchase-gap valuation (GH #2147)", and
  `transformations.PURCHASE_GAP_QUALIFIED_GEO`.
- Cache: a wave's `mapping.py` is in that wave's input hash for every table it
  builds, and every wave folds into every L2-country hash of the country
  (CLAUDE.md, the PR #900 note under "Derived Values").
- `CONTENTS.org` is excluded from every hash (CLAUDE.md "Cache Behavior").

## §4 Invariants & assumptions — and the idiosyncrasy behind each item

- **#2078, Malawi: the FIES answer codes reverse between IHPS 2013 and IHS4/IHS5.**
  `Malawi/_/CONTENTS.org` "Food security response codes change after IHPS 2013
  (GH #2077)". Read on the held files and questionnaires (node step
  `mwe-fiescb`, base `04325397a`):

  | wave | file (md5) | value labels on `hh_t13`..`hh_t20` | questionnaire |
  |---|---|---|---|
  | 2013-14 | `HH_MOD_T_13.dta` (`80567809…`) | 1 YES, 2 NO | IHPS 2013 HH p. 62: YES 1, NO 2 |
  | 2016-17 | `Cross_Sectional/hh_mod_t.dta` (`0382d918…`) | 1 no, 2 yes, 3 DON'T KNOW, 4 refused | IHS4 HH p. 64: NO 1, YES 2, DON'T KNOW 3, REFUSED 4; "T13 - T20 ASKED OF ONLY CROSS-SECTIONAL HOUSEHOLDS" |
  | 2019-20 | `Cross_Sectional/HH_MOD_T.dta` (`57ae102d…`) | 1 NO, 2 YES, 3 DON'T KNOW, 4 REFUSED | IHS5 HH p. 73: same as IHS4 |

  Codes and labels cross-tabulate one to one. The labelled read hands the helper
  only `str` and float `NaN` (2016-17: 12,447 rows, 1-2 NaN per item; 2019-20:
  11,434 rows, 2 NaN per item), so no digit reaches the helper on the public
  path and no served value is expected to move.
- **#2085, Malawi: retained IHPS households keep their baseline EA as `v` while
  the cover labels say where they live now.** `Malawi/_/CONTENTS.org:42-56`
  (R23 a: the 51 retained EAs have no `cluster_features` row; District varies in
  49 of them and Region in 35) and `:3540-3575` (GH #323: tracked movers are not
  a broken key; re-keying on the current district would fracture real EAs). So
  the diagnostic must never re-key `v` and never pass the current labels through
  `geo`.
- **#2085, framework: a bare District code is not a place** (Ethiopia, GH #2156;
  `PURCHASE_GAP_QUALIFIED_GEO`). Malawi's district names are unique, so
  qualifying by Region changes no Malawi count; it keeps the diagnostic correct
  for a country whose codes repeat.
- **#2141, Ethiopia: one Section 5 flag for two boxes.** `Ethiopia/_/CONTENTS.org:5895-5922`.
- **#1960, Malawi: hired days run on a much smaller scale than family days**, so
  Site Q never pools labour sources (`Malawi/_/CONTENTS.org` GH #1934 entries).
- **#2140, Malawi: the sale has its own unit and condition** (`Malawi/_/CONTENTS.org:1122-1240`,
  read; GH #824, #833): a sale attaches only where one harvest row of the crop
  has the sale's unit. **Ethiopia: §11 and §12 are separate sale sources and
  permanent crops have a 12-month window** (GH #820, #1256; cited from the
  outline headings at `Ethiopia/_/CONTENTS.org:2139` and `:2598` and from
  `ethiopia._S11_RAW`, not read in full), and W1 is outside the issue's check
  (#1570).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| FIES code decode | extend the two wave helpers | the codebook is the wave's own; no shared helper reads both codings |
| current-area donor counts | extend `_Support.observe` | the observer already holds the cell keys and the usable mask; recomputing the ladder outside would duplicate `median_price_valuation` |
| District qualifier | reuse `PURCHASE_GAP_QUALIFIED_GEO` | one rule for "a District is a place within its Region" |
| identifier matching | reuse the exact-key convention of `_check_price_labels` / `_validate_ladder_keys` | `1`, `1.0` and `'1'` stay distinct, as in #1998 |

## §6 Open questions for the human

**What was read.** First round: NOT in full (outlines, every `TODO` /
`WAITING` heading, and the sections named in the first version of this
paragraph). On the coordinator's instruction both files were then read in full:
`Malawi/_/CONTENTS.org` lines 1-3900 and 3901-7730 (then 7,730 lines) and
`Ethiopia/_/CONTENTS.org` lines 1-5922, by three read-only reader agents in
consecutive 300-400-line chunks, each reporting every passage on FIES /
`food_security`, median-price valuation, donors, `v` against current location,
District / Region labels, and every `TODO` / `WAITING` / `LOGBOOK` entry, with
line numbers. Every passage quoted below was re-read with `sed -n` before use.
`TODO` / `WAITING` / `LOGBOOK`: Malawi has three `TODO` headings (1881 #1228
cowpea checkpoint, 3340 and 3443 #116 conversion table and FCT), no `WAITING`
and no `LOGBOOK` drawer; Ethiopia has one `TODO` (293, #115 FCT), no `WAITING`,
no `LOGBOOK`. None bears on #2078 or #2085.

What bears on this lane's work, and what changed (`b4f0ecb03`, `155e2f793`):

1. *Malawi 3584-3587 (#2085)*: "IHPS-2016 records =district= / =region= at
   *baseline* (0 of 2,508 households sit outside their EA's modal district) but
   =reside= *currently*". So `sample()`'s labels are not current in 2016-17.
   Measured (step `mwe-dist`, `check2085b.json`): `sample()` serves all 2,508
   panel households the District and Region of their own `v`'s
   `cluster_features` row, 0 differ. 2013-14: 519 of 4,000 differ; 2019-20:
   839 of 3,178 (the file's 588 and 747 use other references: the district
   coded in `ea_id`, and the EA's modal district). 2024-25: the 1,948 retained
   households have no `cluster_features` row. Added to the #2085 CONTENTS
   entry and the docs note. The `food_audit.valuation_support` docstring said
   `current=`'s "columns say where each household lives now" with the Malawi
   `sample()` example and no wave. I left it for the coordinator, who added the
   caveat in `0d47d3c40` ("Those are a wave's reported labels, which need not
   be where a household lived that wave: Malawi's 2016-17 panel cover records
   the baseline location").
2. *Malawi 3812-3816 (#2085)*: "2019-20's stayers themselves disagree on
   =District= in 37 EAs, mostly city vs. district (Lilongwe / Lilongwe City,
   Blantyre / Blantyre City)". Measured: Malawi's city labels are exactly
   Blantyre City, Lilongwe City, Mzuzu City, Zomba City; of the 201 `v`-step
   `elsewhere` District rows of 2024-25, 19 (13 households) have a donor in the
   recipient's city/district twin (Mzuzu City paired with Mzimba by me, not by
   the survey). A caveat on the 201, recorded; the classification is unchanged.
3. *Malawi 2955-2961 (#2078)*: "the FIES battery is =hh_t13..hh_t20=, present
   only in =Cross_Sectional/hh_mod_t.dta= ... it is NOT established that those
   households were never asked; separating =not-asked= from
   =asked-not-distributed= needs the IHS4/IHPS4 questionnaire (C4).  Do not
   write a closing verdict without it." This contradicted my #2078 entry, which
   said "The IHS4 and IHS5 forms say "T13 - T20 ASKED OF ONLY CROSS-SECTIONAL
   HOUSEHOLDS"". Re-read (pypdf, page text): the IHS4 form, which covers both
   halves (p. 1 "A05. PANEL OR CROSS-SECTIONAL"), carries the sentence on p. 64;
   the combined IHS5 / IHPS 2019 form does NOT (p. 73 prints T13-T20 with
   "NO 1 / YES 2 / DON'T KNOW 3 / REFUSED 4" and no restriction). And
   `2019-20/Data/Panel/hh_mod_t_19.dta` carries `hh_t13`-`hh_t20` for 1,755 of
   3,178 households (1,423 blank), coded and labelled as the cross-section
   (steps `mwe-pt`, `mwe-pt2`); `food_security` reads only the cross-section, so
   those answers are not served. 2024-25 holds the battery in both halves
   (12,884 of 12,888; 2,763 of 2,763, counting a row that answers any of the
   eight items, as the other counts here do; 2,761 answer all eight. The panel
   figure read 2,762 until 2026-12-20, the count for `hh_t13` or `hh_t19`
   alone, step `mwf-codes`) and declares no `food_security`. The
   #2078 entry is corrected, and a dated bracket under the 2016-17 note gives
   the questionnaire evidence without writing a verdict row. The code is
   unaffected: the helper's codebook is the same in the panel file.
4. *Malawi 6797-6800 (#2078 wording)*: "104 of 104 Malawi =Wave._input_hash=
   values (counting a wave only for the tables it declares)". My "52 (all 26
   tables of 2016-17 and 2019-20)" counts table names per wave (the probe asks
   every scheme table in every wave; 2016-17 declares no `community_prices`,
   5487 / 5546-5547). Reworded in CONTENTS, below and in the PR body.
5. *Malawi 53 (#2085 bracket)*: named the target entry by a title that is not
   its heading. Now quotes the heading.
6. *"Malawi's district names are unique"* was asserted in the #2085 entry, not
   measured. Measured (step `mwe-dist`, `district2085.json`): in every wave of
   `sample()` and `cluster_features()`, no District label occurs under two
   Regions, none is missing, and Region has 3 values (no South / Southern
   split). Entry reworded to cite it.
7. *Malawi 7262 (#2085)*: "Do not treat an estimate pooled across source
   components as a single national probability sample." My wave-wide counts
   (both sample components) are counts, not estimates; no change.
8. *Ethiopia (#2085, nothing to change)*: `sample()` declares no `District` or
   `Region` (`Ethiopia/_/data_scheme.yml`: `v`, `weight`, `panel_weight`,
   `strata`, `Rural`), so an Ethiopia caller builds `current=` from
   `cluster_features` through `v`; and 1143-1145 "the household -> EA
   projection disagrees ONLY on the coordinates (=Region= / =District= /
   =Rural=: 0 EAs in every wave)", so at the `v` step every donor is `same` by
   construction. 3228-3233 ("=District= is a bare 1-2 digit code: 37 distinct
   values, of which *30 occur in more than one Region*") supports qualifying
   District by Region. ESS movers get no household questionnaire (4134-4141),
   so no food row. `current=` adds nothing for Ethiopia today.
9. *Ethiopia (other items)*: 5895-5922 carries #2141 as my close comment says
   (5901, 5911-5915, 5920-5921). #1960 and #2140 are not mentioned anywhere in
   the file; 2336-2341 holds an all-crop sold-above-harvest count ("7.5% of §12
   rows vs 5.4% of §11 rows in 2013-14 (439 vs 406 rows) and 2.7% vs 1.4% in
   2015-16 (971 vs 643); W1 has only 7 such §12 rows"), relevant to Q1 / A5.
   The missing per-country #1960 note is a gap, not filled here.

Nothing read contradicts the #2078 code or the #2085 code. No code change in
this round; wording corrections in CONTENTS, the docs note, this ledger and the
PR body.

**Q1. #2140 (with A5): build the sale-above-harvest screen now, or with A5?**
Stopped here; no code. The brief asked for a build, and the measurement below
found no technical blocker: the served frame with the issue's own filters comes
within 13 pairs and 1 flagged row of the issue's raw rule in every wave, so
option (a) is ready to build on the coordinator's word. It was not built because:
- A5 ("(b) one read-time screen beside Site Q, comparing like units only,
  warning and accessor, never altering a quantity", for six issues across four
  countries) is unruled in `DECISIONS.org`, and PR #2169's ledger parked #2112 and
  #2139 on the same diagnostic. A two-country version now would be the first
  instance of a shared design that the Nigeria and Uganda lanes would extend.
- Row-level agreement between the raw and served pairs is unproven (counts only).
- Ethiopia 2013-14's served sale quantity omits the grams part that the issue
  adds, and whether the screen joins `LSMS_QUANTITY_STRICT` is open.

Measured at base `04325397a` (node steps `mwe-x2140c`; served frames are the
cold base builds of `crop_production`):

| wave | issue (above / pairs) | raw rows, issue's rule | served, issue's filters | served, every like-unit pair |
|---|---|---|---|---|
| Malawi 2010-11 | 69 / 2,865 | 69 / 2,865 | 70 / 2,878 | 105 / 5,112 |
| Malawi 2013-14 | 15 / 995 | 15 / 995 | 15 / 1,001 | 33 / 1,768 |
| Malawi 2016-17 | 75 / 2,989 | 75 / 2,989 | 75 / 2,989 | 111 / 4,529 |
| Malawi 2019-20 | 101 / 4,289 | 101 / 4,289 | 101 / 4,289 | 161 / 7,099 |
| Malawi 2024-25 | (not in issue) | | | 22 / 1,196 |
| Ethiopia 2011-12 | (omitted, #1570) | | 25 / 247 | 106 / 1,347 |
| Ethiopia 2013-14 | 13 / 152 | 13 / 152 | 12 / 155 | 57 / 886 |
| Ethiopia 2015-16 | 1 / 38 | 1 / 38 | 1 / 39 | 39 / 1,698 |
| Ethiopia 2018-19 | 1 / 15 | 1 / 15 | 1 / 15 | 32 / 1,138 |
| Ethiopia 2021-22 | 1 / 38 | 1 / 38 | 2 / 40 | 57 / 991 |

"Above twice harvest" also reproduces: Malawi 173 (issue 52 + 121), Ethiopia 13.
The raw rule had to drop identical RECORDS on the full raw row before
projecting (a first run that de-duplicated the projected columns over-counted,
93 / 2,934 in 2010-11). "Served, issue's filters" = harvest row not
`Farm-level`, `Quantity > 0`, `Quantity_sold > 0`, `u == Unit_sold`; Malawi
`u` in {`Kilogramme`, `50 kg Bag`}, `condition == Condition_sold` in {shelled,
unshelled, shell_not_applicable}, Module G rows (`production_obs`
`reported:G:`), not code 48; Ethiopia `j` in {Teff, Maize, Wheat, Sorghum,
Barley}, `u == 'Kg'`. The served counts differ from the raw by at most 13 pairs
and 1 row above per wave; row-level matching was not done (panel ids are walked
in the served frame). Ethiopia 2013-14's served sale quantity omits the grams
part (`ph_s11q03_b`), which the issue adds; that is one known source of the
difference.

Options:
- (a) A read-time screen on served `crop_production`, with the issue's
  comparable set recorded per country (Malawi: kg and 50 kg bag, matching
  stated condition, Module G, not code 48; Ethiopia: five cereals in kg,
  W2-W5). Names 261 Malawi and 16 Ethiopia rows. Expected 0 hashes (read path,
  callables in `_EXCLUDED_CALLABLES`, which must be checked by probe); warns on
  every read of the two countries.
- (b) The same screen on every like-unit pair. Names 432 Malawi and 291 Ethiopia
  rows, including permanent crops whose reference periods differ (#1256) and
  Ethiopia W1 (#1570), so it names rows that are not discrepancies.
- (c) The issue's raw-row rule at build time. Moves every hash of both
  countries (a country re-warm each) and needs a stamp and replay to survive
  the cache (#323's lesson).
- (d) Notes only, in both `CONTENTS.org` files, with the table above.

Recommendation: rule A5 first, then (a) as A5's first instance, with the
per-country comparable set kept next to each country's reference-period note
(the Nigeria W1/W2 A3 note from #2139 is the model). Built for two countries
now, it would leave the Nigeria (#2112 / #2139) and Uganda (#2144 / #2146)
lanes each adding their own scope to the same function. The issue's other ask,
distinguishing uncheckable cases from comparable discrepancies, maps onto (a)
directly: per wave, the like-unit pairs outside the comparable set, the unit
mismatches and the `Farm-level` sales are the uncheckable counts. Open with it:
whether the screen joins `LSMS_QUANTITY_STRICT` or gets its own lever.

**Q2. #2078 residual, none.** The brief delegated "refuse or decode" to the held
codebook; the codebook settled it (decode 1 / 2, keep 3 / 4 missing, refuse
anything else). No ruling needed.

**Q3. #2085.** Done on the coordinator's word: `docs/guide/country.md` shows
`current=` (`a3f46cbe3`) and says what the labels are (`155e2f793`); 0 hashes
(below). The `valuation_support` docstring carries the 2016-17 caveat since
`0d47d3c40` (item 1 above); nothing is open here.

---
### Measurements

All on Slurm job 43569066 (n0168), private data roots under
`/local/job43569066/data/`, BLAS pinned to 1, `LSMS_BUILD_WORKERS=1`.

**#2078, cold, every Malawi table, base `04325397a` against `f19947ba9`**
(steps `mwe-bmw` / `mwe-hmw78`, roots `mwe-base-mw` / `mwe-hmw78`): all 25 tables
frame-equal (`assert_frame_equal`): anthropometry 31,038; assets 422,826;
cluster_features 4,042; community_prices 82,635; crop_production 196,947;
food_acquired 1,303,269; food_coping 200,738; food_expenditures 929,965;
food_prices 928,050; food_quantities 1,302,666; food_security 27,878 (2013-14
4,000, 2016-17 12,446, 2019-20 11,432); household_characteristics 71,749;
household_roster 324,998; housing 71,954; individual_education 234,663;
interview_date 84,322; livestock 53,164; months_food_inadequate 40,152;
people_last7days 271,833; plot_features 89,963; plot_inputs 301,807;
plot_labor 89,313; sample 71,954; shocks 268,220; subjective_well_being 36,147.
No build error on either side. The 26th Malawi hash is `panel_ids`, the
committed JSON, which this branch does not touch. No moved cell.

Type count behind "nothing moves" (step `mwe-fiescb`): the labelled read hands
`_fies_yesno` only `str` and float `NaN` (2016-17: 12,447 rows, 1-2 `NaN` per
item; 2019-20: 11,434 rows, 2 per item).

**#2085, Malawi 2024-25** (step `mwe-a2085`, `f19947ba9` plus the committed
`food_audit.py`, md5 `95004db6…`, byte-identical to `6ff16aa63`'s): the issue's
own script, run in the same process, gives 48,067 retained acquisitions, 9,355
imputed, 1,694 priced at `v` (889 households); District: 201 acquisitions, 123
households, MWK 351,389.87 chosen / 393,492.71 national; Region: 46, 27,
98,682.92 / 116,144.50 -- the issue's table exactly. The diagnostic: the same
1,694 rows at `v`; `current_District_support` `elsewhere` on exactly the issue's
201 rows (0 only in either), `current_Region_support` `elsewhere` on exactly its
46; `unknown` 0 (every 2024-25 household has a cover label). `rows[plain]`,
`by_support`, `sensitivity` and the valued frame are `assert_frame_equal` to the
default call and to `food_acquired_valued(a, 'median_price', geo=g)`. Wave-wide
`by_current_area` (all imputed rows): District area -- `District` step 50,360
same; `Region` step 14,627 same / 1,708 elsewhere; national 9,274 / 3,115; `v`
3,271 / 201. Region area -- `Region` step 16,335 same; national 11,986 / 403;
`v` 3,426 / 46. Cost: 12.3 s (default) and 17.8 s (`current=`) for one warm wave.

Self-checks on the same root at `6ff16aa63` (step `mwe-v2085`), over all 82,556
imputed acquisitions of 2024-25: `donor_households_same_*` and
`donor_households_unknown_*` are never NA (no recipient is unlocated);
`same + unknown <= donor_households` on every row; no `elsewhere` row has a
same-area donor. An independent recount from the served purchases (positive
amount and quantity, both sample components, District keyed by Region) agrees
with the diagnostic on every row: national step 3,115 (District) and 403
(Region) of 12,389; Region step 1,708 (District) and 0 (Region) of 16,335.
Caveat, not a code change: `median_price` does not exclude the recipient's own
household from the donors, so a `same` count can be the recipient's own
purchase. The 201 and 46 are therefore lower bounds on "no OTHER household in
the area", as the issue's own script counts them too.

**Labels behind `current=`** (step `mwe-dist` at `a3f46cbe3`, root
`mwe-hmw78`, warm): `district2085.json` -- in every Malawi wave, `sample()` and
`cluster_features()`, 0 District labels under two Regions, 0 missing District
or Region, 3 Regions; `sample()` Districts 26 / 31 / 31 / 32 / 32 / 33 by wave.
`check2085b.json` -- served District against the `v`'s `cluster_features`
District, panel households: 2013-14 519 of 4,000, 2016-17 0 of 2,508, 2019-20
839 of 3,178, 2024-25 no cluster row for 1,948; cross-sections 0. City/district
twins among the 201: 19 rows, 13 households (recount found donors for all 201).

**FIES outside the served cross-section** (steps `mwe-pt`, `mwe-pt2`):
`Panel/hh_mod_t_16.dta` has no `hh_t13`-`hh_t20` (stops at `hh_t12_oth`);
`Panel/hh_mod_t_19.dta` has them, 1,755 of 3,178 answered, every code matching
its label (1 NO, 2 YES, 3 DON'T KNOW, 4 REFUSED); 2024-25 Cross_Sectional 12,884
of 12,888 and Panel 2,763 of 2,763 answered (any of the eight items; 2,761
answer all eight; corrected 2026-12-20 from 2,762, the count for `hh_t13` or
`hh_t19` alone, step `mwf-codes`). Questionnaires, page text: IHS4
p. 64 "T13 - T20 ASKED OF ONLY CROSS-SECTIONAL HOUSEHOLDS"; IHS5 / IHPS 2019
p. 73, no such line.

**#2140**: §6 Q1.

**#1960, own check**: the base cold builds warn `QuantityImplausibleWarning` on
`plot_labor` for Malawi 2016-17 (1 row) and 2019-20 (5) and Ethiopia 2011-12 (3),
2013-14 (4), 2015-16 (6), 2018-19 (1), matching #2169's Malawi 6 and Ethiopia 14.

### Hashes

Corpus probe (`scripts-ugr/hashprobe.py`): `Country._table_cache_hash` (tch),
`Wave._input_hash` (wih), `build_transforms_fingerprint` (btf),
`framework_imports_fingerprint` (fwimp); 559 / 2,345 (30 `None` on both sides) /
45 / 38 values.

| from -> to | tch | wih | btf | fwimp | countries |
|---|---|---|---|---|---|
| `04325397a` -> `f19947ba9` (#2078 code) | 26 | 52 | 0 | 0 | Malawi only: 26 of 26 tables; 52 = the probe's 26 scheme tables in each of 2016-17 and 2019-20 (counted per table name, not per declared table) |
| `f19947ba9` -> `da2e161cc` (amend: CONTENTS) | 0 | 0 | 0 | 0 | none |
| `da2e161cc` -> `6ff16aa63` (#2085) | 0 | 0 | 0 | 0 | none |
| `04325397a` -> `6ff16aa63` (branch) | 26 | 52 | 0 | 0 | Malawi only |
| `6ff16aa63` -> `a3f46cbe3` (docs) | 0 | 0 | 0 | 0 | none |
| `a3f46cbe3` -> `155e2f793` (CONTENTS, docs) | 0 | 0 | 0 | 0 | none |
| `da2e161cc` -> `0d47d3c40` (#2085, docs, the coordinator's docstring), measured by the PR #2199 review (`hashcmp.txt` in its evidence directory), not by me | 0 | 0 | 0 | 0 | none |
| positive control: `6ff16aa63` + one no-op in `local_tools.df_data_grabber` | 559 | 2,315 | 45 | 11 | every country |

Why #2078 costs a Malawi re-warm: a wave's `mapping.py` is in that wave's input
hash for every table it builds (CLAUDE.md, PR #900 note). `food_audit.py` is
imported by no country script and referenced by `transformations.py` only in a
docstring.

### Tests and mutants

New: `tests/test_gh2078_malawi_fies_codes.py` (data-free: scalar decode for both
later waves, refusal of unlisted numbers, label handling, the issue's
eight-negative example, the 2013-14 control, and the Wave path with a
monkeypatched unlabelled read); `tests/test_gh2085_current_area_support.py`
(13 data-free test cases and one `requires_s3` Malawi 2024-25 test).

Runs, all at `6ff16aa63` with `--dist=loadfile -n 4`, output to files:
- Malawi group (every `tests/test_*malawi*` file, the two new files,
  `test_gh2077_fies_wave.py`, the three `food_audit` test files,
  `test_gh1960_plot_labor_site_q.py` including its Malawi `requires_s3` test,
  `test_gh819_vjoin_order.py`, `test_gh919_country_qualified_units.py`,
  `test_u_code_leak.py`, `test_ethiopian_calendar.py`; root warmed by the #2078
  head build): **1,883 passed**, 0 failed (811 s).
- Ethiopia group (every `tests/test_*ethiopia*` file, EthiopiaRHS excluded;
  root warmed by the base build): **1,048 passed**, 0 failed (259 s).
- Static sweep: the 55 test files not in either group that glob every wave or
  country module (`rg -l "glob\([^)]*(mapping\.py|\*\.py|\*/_/)" tests/`) plus
  `test_failure_is_not_absence.py`, `test_derivations.py`,
  `test_build_transform_hash.py`, `test_gh1509_build_time_food_api_dependency.py`,
  `test_missing_codes.py`, `test_no_build_input_in_contents_org.py`, with
  `-m 'not requires_s3'`, `-n 6`, fresh root: **3,010 passed**, 5 skipped,
  1 xfailed, 0 failed (279 s).
- Combined tree, framework lane: at `a3f46cbe3` in a node clone,
  `git merge-tree --write-tree HEAD origin/sweep/framework-20261220` (`1e732b62b`)
  then `git read-tree -u --reset` (no commit), root `mwe-o2085`: the #2085 file
  and `test_food_valuation_support.py`, **84 passed**; the framework's
  `test_food_audit_last_purchase.py` and `test_purchase_gap_valuation.py` with
  `-m 'not requires_s3'`, **126 passed**, 2 skipped, 1 xfailed. The framework's
  later commits to `ba230844d` do not touch `food_audit.py`.
- Final head `155e2f793` (docs and CONTENTS only since the runs above): the
  static sweep's 55 + 6 files, the nine tests that read `docs/`, every test that
  names both Malawi and `CONTENTS`, and `test_food_valuation_support.py`, with
  `-m 'not requires_s3'`, `-n 8`, fresh root (85 files): **4,056 passed**,
  9 skipped, 1 xfailed, 0 failed (424 s).
- `0d47d3c40`, the merged tree (one docstring since `155e2f793`): the PR #2199
  review ran 89 files there, warm root, `-n 8 --dist=loadfile`, `requires_s3`
  included: 2,938 passed, 2 skipped, 1 xfailed, 0 failed (review evidence
  `pytest_head.txt`; not rerun by me).
- Earlier, at `f19947ba9` in a cold root: the #2078 file plus
  `test_gh2077_fies_wave.py`, 77 passed; the #2085 file plus
  `test_food_valuation_support.py` with the overlay, 84 passed (the Malawi
  `requires_s3` test cold, 718 s in all).

Mutants (each shown caught):

| item | mutant | result |
|---|---|---|
| #2078 | 2019-20 codebook reversed to the IHPS 2013 coding | 16 failed |
| #2078 | 2016-17 reads an unlisted code as missing instead of raising | 11 failed |
| #2078 | 2016-17 decodes integers only (no `1.0` / `'1.0'`) | 13 failed |
| #2085 | District not qualified by Region | 1 failed |
| #2085 | no `unknown` branch for unlocated donors | 2 failed |
| #2085 | conflicting copies of a household treated as located | 1 failed |
| #2085 | donor counts not restricted to the usable mask | 5 failed |

The PR #2199 review found two mutants these tests let through, the wave dropped
from the `(t, i)` key (F4) and `FiesCodeError(ValueError)` (F5), and a real-data
test that pinned an ordering, not the issue's counts (F6). The follow-up closes
all three (`.coder/ledger/mwe-followup-20261220.md`).

`git diff --check 04325397a...HEAD`: clean.

### Merge-tree

`git merge-tree --write-tree <branch> HEAD` against every other lane branch,
read-only. Earlier runs at `6ff16aa63` and `52d38b659`: every run exit 0, no
conflict, no shared file. Latest, after `git fetch`, at `155e2f793`:

| lane | tip | merge base | exit | conflicts | files both touch |
|---|---|---|---|---|---|
| ehcvm-a | `f2f233bc9` | `04325397a` | 0 | 0 | none |
| ehcvm-b | `ffe0c285b` | `04325397a` | 0 | 0 | none |
| framework | `ba230844d` | `04325397a` | 0 | 0 | `lsms_library/food_audit.py` (theirs: a `screen_last_purchases` docstring line and a blank line, `9c30387b4`; mine: `valuation_support`; no shared hunk; combined tests above) |
| labor-gate | `1d9ab3c07` | `04325397a` | 0 | 0 | none |
| nigeria-niger | `f5691b313` | `04325397a` | 0 | 0 | none |
| uganda-rulings | `db745d024` | `04325397a` | 0 | 0 | none |

No lane touches `docs/guide/country.md` or `Malawi/_/CONTENTS.org`.

### Phase 3 -- verification

- `_fies_code`, `FiesCodeError`, `_FIES_CODES` (2016-17, 2019-20) -- OK (anchored on §4, the codebook table): decodes by the wave's own labels; the 2013-14 helper keeps its own coding.
- `valuation_support(current=)`, `_current_areas`, `_by_current_area`, `_Support` area counts -- OK (anchored on §2 / §5): extends the #1998 observer, no second ladder; District keyed by `PURCHASE_GAP_QUALIFIED_GEO`; exact-key identifiers as in `_check_price_labels`.
- No CONTRADICTION or REINVENTION found.

### Draft PR body

**Title:** Malawi and Ethiopia: FIES codes decoded by their own codebook; current-area donors in valuation_support

Two code items, two issues already resolved on development, one stopped for a
ruling. No served value moves: every Malawi table is frame-equal to base, cold.

Resolves #2078
Resolves #2085
(#2140: not in this PR. Measured and stopped for rule A5, ledger §6 Q1; the issue stays open as is. If the coordinator wants a line, the residual title is "Sale above harvest: build A5's screen for Malawi G/I and Ethiopia sections 9/11", narrowed to the ruling and folded into A5 with #2112, #2139, #2144, #2146.)

(#2141 and #1960: resolved by PR #2169; close comments drafted in the ledger, not linked here.)

### Malawi FIES helpers (#2078, `da2e161cc`)

- `_fies_yesno` in 2016-17 and 2019-20 read the string `'1'` as yes, the IHPS 2013 coding. The held IHS4 / IHS5 files label `hh_t13`-`hh_t20` 1 no, 2 yes, 3 DON'T KNOW, 4 refused, and the questionnaires (IHS4 p. 64, IHS5 / IHPS 2019 p. 73) print the same codes.
- Each helper now decodes `1`, `1.0`, `'1'`, `'1.0'` by its own codebook, keeps 3 and 4 missing, and raises `FiesCodeError` (an `Exception`) for a number the codebook does not list. Labels, nulls and other text behave as before; 2013-14 is unchanged.
- The Wave path reads labels, so no digit reaches the helper: all 25 Malawi tables frame-equal to base, cold.
- Cache: 26 of 26 Malawi table hashes and 52 wave hashes (26 scheme tables in each of 2016-17 and 2019-20) move (a Malawi re-warm); no other country; btf and fwimp 0.
- Found on the full CONTENTS read: only the IHS4 form restricts T13-T20 to the cross-section; the 2019-20 panel file carries the battery for 1,755 households that no table reads (recorded, not wired).

### Current-area donors (#2085, `6ff16aa63`)

- `food_audit.valuation_support(..., current=sample()[['District', 'Region']])` adds, per imputed acquisition, `donor_households_same_<area>`, `donor_households_unknown_<area>` and `current_<area>_support` (same / elsewhere / unknown), and `by_current_area`. It never enters the ladder; `v`, every valued amount and the default outputs are unchanged.
- A District is compared within its Region; missing, blank or conflicting labels are unknown; identifiers match exactly.
- Malawi 2024-25: the issue's script and the diagnostic agree row for row (1,694 at `v`; 201 elsewhere by District; 46 by Region). 0 hashes.
- `docs/guide/country.md` shows `current=` and says what the labels are: Malawi 2016-17's panel cover is baseline (the labels equal the `v`'s for all 2,508 panel households), and a city and its district are separate labels (19 of the 201 have a donor in the twin). Malawi District labels never repeat across Regions in any wave, measured.

### Not changed

- #2140: measured, stopped for rule A5 (ledger §6 Q1); nothing in the diff.
- Ethiopia: no file in the diff and 0 hashes moved, so there is no Ethiopia head build; the base build is used for the #2140 measurement only.

### For the reviewer

- `da2e161cc` replaced `f19947ba9` on the lane branch by a force-push with the lease pinned to `f19947ba9` (a CONTENTS-only amend). That should not have happened; every later correction is a new commit.
- Both `CONTENTS.org` files were read in full after the first draft; what that changed is in the ledger, §6 "What was read". No code changed.
- gitnexus did not connect; `rg` call-site sweeps stood in. `food_audit` has no build-time caller.

Sue (Malawi-Ethiopia owner)

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft close comments

**#2141 (Ethiopia Section 5 flags).**

> Resolved on development by `d66476bdc` (PR #2169, merged 2026-12-19).
> `Ethiopia/_/CONTENTS.org` now carries "2026-12-18 -- ESS1-3 household cover: the
> Section 5 'missing / incomplete' marks are not interview completion (GH #2141)".
> It records that each cover has separate `Sec 5A` and `Sec 5B` boxes (W1 / W2 / W3
> questionnaire pages cited) while the releases keep one flag per contact,
> `hh_saq16_f` / `hh_saq20_f` / `hh_saq24_f`, labelled "(Section 5)"; that the
> flags are `X` or blank apart from one `6` (W1) and one `1` (W2); that field
> completion is `hh_saq33_a`; and the per-wave counts by this issue's rule, which
> reproduce 25 (18 / 7 / 0), 56 (37 / 18 / 1) and 42 (20 / 18 / 4) exactly, with
> the three file md5s. It ends with the instruction this issue asked for: if
> date support is extended to ESS1-3, keep the flags apart from `hh_saq33_a`, and
> do not read a contact date as the date of the food questions. No served value
> changes, and `CONTENTS.org` is in no cache hash. PR #2169 said "Addresses" only
> because that instruction is conditional on future work; it now sits where the
> author of an ESS1-3 `interview_date` will read it. Nothing remains here.
> Rechecked on `04325397a` (2026-12-20). Closing.

**#1960 (Site Q and `plot_labor`).**

> Resolved on development by `3aa755f8a` (PR #2169, merged 2026-12-19), every
> item of the ask:
> - `quantity_audit._SCREENED_COLUMNS` has `"plot_labor": ("PersonDays",)`
>   (upper tail). A comparison cell keeps country, wave, labour source and any
>   season, and stage and worker where the cell has enough positive rows; sources
>   and seasons never pool. Site Q counts and names and never clips, drops or NaNs.
> - Read across the corpus, not only Malawi (cold, 15 countries): 48 rows named in
>   13 reports across 8 countries, of 907,857 judged (Ethiopia 14, Benin 13, Mali 8,
>   Malawi 6, Burkina Faso 2, Cote d'Ivoire 2, Uganda 2, GhanaSPS 1). Malawi 2019-20
>   case 104011740093, 15,000 hired days on one plot, is named at 625x its
>   reference of 24. Every served frame equals base; 13 waves newly raise under
>   `LSMS_QUANTITY_STRICT=1` (listed in CLAUDE.md's Site Q table).
> - Cache cost re-measured: 0 of 547 `_table_cache_hash`, 0 of 2,280
>   `Wave._input_hash`, 0 of 44 `build_transforms_fingerprint`, 0 of 38
>   `framework_imports_fingerprint`, against a positive control that moved
>   547 / 2,250 / 44 / 11. Read cost 41-43 ms of a 1.0-1.1 s warm Ethiopia read.
> - Tests: `tests/test_gh1960_plot_labor_site_q.py`; dropping the registry entry
>   fails 2 tests and dropping `source` from the cell keys fails 6.
>
> Rechecked 2026-12-20 on a later development (`04325397a`, the Malawi-Ethiopia
> lane): `test_gh1960_plot_labor_site_q.py` passes, including its Malawi
> `requires_s3` case, and cold base builds warn on `plot_labor` for Malawi
> 2016-17 (1 row) and 2019-20 (5) and Ethiopia 2011-12 (3), 2013-14 (4), 2015-16
> (6) and 2018-19 (1), the same 6 and 14 as above. Adjudicating any named row
> was left out of scope by this issue. Closing.
