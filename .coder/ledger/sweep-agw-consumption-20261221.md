# Prior-Art Ledger — AgWelfare consumption aggregates (issue 2212, with 2166)

Lane: `sweep/agw-consumption-20261221`, base `8034b77db`.  Owner: Sue (AgW
consumption owner).

**Search tier used:** ripgrep + git floor.  The `gitnexus` MCP server failed to
connect in this session (CONNECTION_CLOSED); per CLAUDE.md the substitutes are
`rg` call-site sweeps and `git diff --stat`, and this ledger says so.

**Status (2026-12-21, evening): stage 1 is BUILT and VERIFIED on the lane
branch.**  The commit hook publishes each commit to the branch.  No PR is
open and nothing is posted.
- **Rulings.**  The maintainer ruled S1-S6 on 2026-12-21, accepting every
  recommendation.  The rulings and what was built are in "Stage 1 as built",
  at the end of this ledger.  It holds the measurements, tests, mutants,
  merge-tree, and the drafted PR body and issue comments.
- **Open.**  Ruling S1 (d), the EHCVM price basis, is still open: no held
  document has been read that settles it.  Stage 2 is inventoried, not
  built.
- **This ledger's earlier sections.**  From §1 to the stage-2 inventory,
  they are the pre-build design, kept as written.  Where the build
  departed from them, "What changed from the design above" says so.
- **Stage 2 was built on 2026-12-24** on `sweep/consumption-stage2-20261224`:
  "Stage 2 as built", the last section.
- **Where the design-time measurements came from.**  They are cold reads
  in `/local/job43595150/data/agwc-inv1` (node n0228, commit `8034b77db`),
  with logs in `.../out/agwc-logs/`.

## §1 Task, restated

Serve each survey producer's own household consumption aggregate as a new
registered table `consumption`, read natively from the producer's welfare /
consumption-aggregate file (YAML path, one source file per wave plus a
country `df_edit` hook that reshapes it), long by `Component` x `Basis`, with
the producer's conventions as columns and NA where the producer does not state
one (maintainer ruling, 2026-12-21).  Add a read-time harmonised annual
household total in local currency, registered as a derivation.  Migrate
EthiopiaRHS's existing wide `(t, i)` `consumption` table to the same long
shape without changing a value.  Stage 1: the EHCVM welfare files and
EthiopiaRHS; stage 2 (Ethiopia ESS, Malawi, Nigeria, Tanzania, Uganda with the
#2166 reader rules): inventory only.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| EthiopiaRHS `consumption` | `countries/EthiopiaRHS/_/data_scheme.yml:99`, `2004/_/data_info.yml`, `2009/_/data_info.yml`, hook `_/ethiopiarhs.py` `consumption()` -> `_drop_all_nan_value_rows` | the only `consumption` table today; wide `(t, i)`, 6 columns | coverage `sane` 2004 (1,368), 2009 (1,357) | migrate (stage 1) |
| df_edit dispatch | `country.py:2476` (`final_mapping['df_edit']`), `:3035-3039` (run inside `build_context`) | a callable named after the table in the country module / wave `mapping.py` reshapes the grabbed frame | yes | reuse |
| `_join_v_from_sample` | `country.py:4504` | left merge of `v` from `sample()` on `(i, t)`, no `validate=` | yes | reuse; many-to-many refusal scoped to `consumption` (§5) |
| `_no_v_join_tables` / `_compute_no_v_join` | `country.py:12503-12560` | exempts tables whose Index Info omits `v` | yes | register `consumption` WITH `v` |
| `_check_table_kwargs` | `country.py:1053` | one rule for table-gated kwargs; Feature refuses up front from its parameters | yes | extend with `harmonised=` |
| generated table method | `country.py:11398`; finish `_finish_legacy_result` `:11872` | serves a `data_scheme` table; market / numeraire post-steps | yes | extend (harmonise step) |
| `recall.PERIOD_DAYS` | `recall.py:~640` | `day 1, week 7, month 365.25/12, year 365.25` | yes | reuse for annualisation factors |
| `currency_for` | `currency.py:162` | ISO code per country / wave from `data_info.yml Currency` | yes | reuse at read time for the `Currency` column |
| `_DEFAULT_MONETARY` | `currency.py:87` | deliberately omits deflated columns ("e.g. EthiopiaRHS `consumption.RealConsumptionPC`") | yes | precedent for NOT marking the value monetary |
| derivation registry | `derivations.py` docstring, `lsms_library/derivations.yml` `::food_expenditures::purchase-gap-median` | framework entries, `countries:` scoping, `inputs` with a `country` parameter | yes | new framework entries |
| `ehcvm.py` | module docstring | shared EHCVM build code, deliberately untagged so a change re-warms only importing waves | yes | NOT edited (shared with lanes ehcvm-a/b); new module instead |

No library code reads `dtot`, `dali`, `dnal`, `rexpagg`, `totcons`, `expm`,
`nrrexp30` or `total_cons_ann` as a served value (triage packet P2,
`out/agw-triage/TRIAGE.org`; re-checked with `rg` at `8034b77db`).

## §3 Definitions & conventions in force

- Maintainer ruling 2026-12-21 (lane brief): table `consumption`; long by
  `Component` (total / food / nonfood) and `Basis` (household / per capita /
  per adult equivalent); columns `Period`, price basis (nominal or real, with
  base year), `Currency`, producer's household size; "A convention the
  producer does not state is NA"; read-time harmonised annual household total
  in local currency; EthiopiaRHS migrated.
- #2212: retain household and visit keys, source variable, currency,
  reference period, deflation and base year, total vs per person, denominator;
  "Leave unknown conventions explicit"; "No new common deflator or poverty
  line is needed"; test `dtot` against its components; reject a many-to-many
  join to the household sample.
- #2166: drop only exact repeated rows, check uniqueness, leave unmatched
  totals missing; count invalid denominators.
- Derivation fit rule and carriers: CLAUDE.md "Derived Values"; key
  `::table::name`, assumption `basis` from `derivations.BASES` (ladder
  questionnaire > variable-label > config-comment > derived-from-data >
  filename > modelling-choice).
- `v` is joined at API time; do not bake `v` (CLAUDE.md "sample() and Cluster
  Identity"); keep `v` in the registered index (cross-country-features skill
  §2).
- Site I: a NaN on a declared index level warns (`NullIndexKeyWarning`) and is
  deleted by the next `groupby` (CLAUDE.md "Site I").

## §4 Invariants & assumptions

- EHCVM `i = [grappe, menage]`, `v: grappe` in every wired wave's `sample`
  block (checked: Mali, Niger, Burkina Faso, Senegal 2018-19, Togo 2018,
  Guinea-Bissau, Cote d'Ivoire, Benin).  Burkina Faso 2021-22 reads `Panel/`
  and `Cross_Section/` as one two-file list, the cross-section through
  `mapping: cs_i` (`CS_` prefix).  The welfare blocks must copy each wave's
  `sample` key spec verbatim.
- A build that reads the welfare file fails when the file cannot be fetched
  (Senegal `CONTENTS.org` 2026-11-12: the salt selector stopped reading
  `ehcvm_welfare_sen2021.dta` for that reason).  For `consumption` the welfare
  file is the only source, so that is the right behaviour, and it stays off
  every other table's build.
- A country module's text is in every table's input hash of that country, and
  a framework import in it folds the imported closure in too (`Wave._input_hash`
  `binp:` / `fwimp=`).  So the `df_edit` hook costs one full re-warm per wired
  country, and the build-time melt's closure must not reach read-time code.
- `.yml` siblings in `_/` and the canonical `data_info.yml` / `derivations.yml`
  are not build inputs.

### Idiosyncrasies found (named, per country)

- *Mali*: the 2018-19 welfare `grappe` carries a value label
  `{-999999999: 'missing'}` (none of the 6,602 rows has it); `CONTENTS.org`
  records a 1.4 kg x `hhsize` constant in 7B whose mapper deliberately avoids
  reading the welfare file.  2014-15 (pre-EHCVM) ships
  `eaci2014_agregatconso.dta` (3,804 rows, `dalim`, `dnali`, `dtot`, `pcexp`
  "Dépenses de consommation par capita", and a "Strata deflator").
- *Niger*: 2011-12 and 2014-15 (ECVMA, pre-EHCVM) welfare files are what
  `sample` already reads; 2021-22 `hhid` is a 3-5 digit id (101-99,628) unlike
  2018-19's (1,001-710,016).
- *Burkina Faso*: 2021-22 is the EHCVM-2 panel half (3,227) plus the
  cross-section (7,176) in two directories with one file name each
  (`ehcvm_welfare_2b_bfa2021.dta`), confirmed by name; 2014 EMC
  `emc2014_welfare.dta` holds 10,411 of the 10,800 households `sample` serves
  (GH #1464) and labels `deptotnd` "Dépense totale du ménage, nominale" -- the
  only welfare file in stage 1's reach that states "nominal".
- *Senegal*: see §4 (welfare file removed as a food build input).
- *Benin*: `hhid` in `ehcvm_welfare` 2021-22 is a 2021-22 id; the panel link
  is the `(grappe, menage)` key itself.
- *Togo*: 2018 data live in `Data1/` (`Data1/ehcvm_welfare_tgo2018.dta`).
- *Guinea-Bissau*: `grappe` is a large code (111,227 - 27,711,122) and `hhid`
  is float64 up to 2.8e10 (exact in float64).
- *Cote d'Ivoire*: 2018-19 ships no welfare file; 2021-22 does (12,965).
- *EthiopiaRHS*: `i` is the composite `(paid|pa, hhid)` and the long run of
  nines in `hhid` is part of the key (GH #1983, `CONTENTS.org` 2026-12-16).
  The data description footnote 17 (`Overview and Acknowledgements and Data
  Description.pdf`, identical in `2004/` and `2009/Documentation/`) states that
  `consumptionaggregates_123456` holds "all food consumption in the last week,
  scaled to a month (by 4.28) ... Non-food consumption items were restricted
  to direct consumables ... but exclude school and health expenditure".  It
  says nothing about the round-7 file `consumptionAggrgates_r7.tab`, nor about
  any price base.  The scheme comment "TotalConsumption: total real
  consumption, Birr" is wrong: `rconspc6 = cons6 / hhsize6 / (fpi6/100)` and
  `rconspc7 = conspc7 / fpi7` exactly (max relative error 3.8e-16 and 0), so
  `cons` is the undeflated amount the producer deflates; and the two rounds'
  `fpi` are on different scales (median 116.8 vs 3.57).  `cons7 = food7_all +
  nfood7_all` (max 1.2e-7); the served `FoodConsumption` is `food7`, a
  different variable from `food7_all` on some rows.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|---|---|---|
| reading a welfare file | reuse: YAML path, `df_data_grabber` via the wave's `data_info.yml` | one source file per wave; `get_dataframe` only |
| household key `i` | reuse each wave's `sample` key spec verbatim | the join to `sample()` must match by construction |
| `v` | reuse `_join_v_from_sample` | `v` is never baked |
| wide -> long reshape, #2166 rules 1, 2, 5 | new: one build-time helper in a new module `lsms_library/consumption.py`, imported by each wired country module's `consumption` hook | `ehcvm.py` is shared with two other lanes and would put ERHS into the EHCVM module |
| annualisation factor | reuse `recall.PERIOD_DAYS` | one Julian-year convention across the library |
| `Currency` | reuse `currency.currency_for` at read time | the canonical map is not a build input |
| harmonised total | extend: one `_check_table_kwargs` parameter and one step in the generated method; transform in the same new module, read path only | see the design below |
| #2166 rule 4 (many-to-many) | new, read time, scoped to `consumption` | a framework `validate=` would change every table |
| derivation entries | reuse the framework registry (`countries:` scoping, `inputs` with `country`) | precedent `::food_expenditures::purchase-gap-median` |

## Design (written before any code)

### Index and grain

`consumption: (t, v, i, Component, Basis)`, household grain.  `v` is joined
from `sample()` as for any household table (not baked).  A visit level is not
added: Nigeria already serves each post-planting / post-harvest visit as its
own `t` (`2010Q3`, `2011Q1`, ... via `wave_folder_map`), so the W1-W3
`cons_agg_waveN_visit1/2` files map to distinct `t` (S4 asks to confirm).

### Vocabularies

| field | where | values |
|---|---|---|
| `Component` | index | `total`, `food`, `nonfood` |
| `Basis` | index | `household`, `per capita`, `per adult equivalent` |
| `Period` | column | `day`, `week`, `month`, `year` (the keys of `recall.PERIOD_DAYS`); NA when unstated |
| `Prices` | column | `nominal`, `real`; NA when unstated |
| `PriceBase` | column | the producer's base period as written (e.g. `2013`, `April 2016`, `2009/10`); NA when unstated |
| `Currency` | column, read time | ISO 4217 from `data_info.yml Currency` via `currency_for(country, t)` |
| `HouseholdSize` | column | the producer's household size from the same file |
| `Variable` | column | the source variable name (#2212 asks for it) |
| `Consumption` | column | the producer's amount |

The amount is named `Consumption`, not `Value`: `Value` is already in
`currency._all_monetary_columns()` through `assets`, and a long frame mixing
`nominal` and `real` rows must not be scaled by `convert()`.  `consumption`
is therefore not a monetary table (`currency.py:87` already excludes deflated
columns by design); `currency=` / `numeraire=` are refused on `Country` and a
no-op in `Feature`, and the `Currency` column states the unit instead.
`Currency` is attached at read time so an edit to the canonical `Currency`
map cannot leave a stale parquet.

EthiopiaRHS's `FoodPriceIndex` and `Poor` stay as country-only columns
declared in its `data_scheme.yml`, repeated on each row of the household, so
no served value is lost.

### Reader rules (#2166), in the shared build-time melt

1. An exact repeated source row (every column equal) is dropped and counted.
2. Two rows on one household key that differ anywhere raise
   `ConsumptionKeyError` (an `Exception` subclass, so no fallback reads it as
   absence), naming the keys.
3. Unmatched keys are kept: a household in the aggregate file but not in
   `sample()` keeps its rows with `v` NA (Site I warns and names it); a
   household in `sample()` without an aggregate gets no row, i.e. a missing
   total in any join.  Join coverage is measured per wave, both directions.
4. A many-to-many join is refused at read time, scoped to `consumption`: after
   the v-join each `(t, i)` must carry one `v` and the index must be unique,
   else `ConsumptionJoinError`.  Not a framework `validate=` in
   `_join_v_from_sample` (that would change every table and needs its own
   census).  Where it can arise: `sample()` is collapsed to a unique `(i, t)`
   by `_normalize_dataframe_index` before the join, so through the framework
   a many-to-many needs a `sample` that reaches the join unnormalised (an
   `assume_cache_fresh` read of a parquet written before the collapse, or a
   future change to the collapse); on the consumption side rule 2 already
   refuses duplicate keys.  So the check is a guard on an invariant, and its
   mutant test will have to inject a duplicated `sample()` (monkeypatch).
5. An invalid denominator (`HouseholdSize` NA or <= 0) blocks a per-capita to
   household conversion for that household; counted.

### Read-time harmonised total: a kwarg, `consumption(harmonised=True)`

Returns, per household, one `(total, household)` row in the same long schema,
`Period = year`.  Chosen over a derived table because the frame keeps the
canonical index, so `Feature('consumption')(harmonised=True)` assembles with
no new Feature code (the kwarg is one parameter of `_check_table_kwargs`,
which Feature already reads), whereas a derived table needs `_FOOD_DERIVED`-
style plumbing at six `country.py` sites plus `feature.py`.  The transform
lives in a new read-path module `lsms_library/consumption.py`, separate from
the build-time melt helper so no build closure reaches it.

Ladder, per `(t, i)`, first hit wins:

1. a `(total, household)` row with `Period = year` -> served as is, no key;
2. a `(total, household)` row with another known `Period` -> times
   `PERIOD_DAYS['year'] / PERIOD_DAYS[Period]`, key
   `::consumption::annualised`;
3. a `(total, per capita)` row with a known `Period` and a valid
   `HouseholdSize` -> times `HouseholdSize` (and annualised), key
   `::consumption::per-capita-to-household` (both keys when both apply);
4. otherwise no row (counted in `attrs`).

Rows with `Prices = real` are never used (no common deflator); per adult
equivalent rows are never used (the ruling names only the household size).
Whether a row with `Prices` NA is eligible is S1; whether a spatially
adjusted, otherwise nominal row is eligible is S6.

Derivation entries (framework file, `countries:` naming only the countries
that stamp them; `inputs` takes `country` and returns the native rows used):
assumptions (a) a producer's month is one twelfth of a year and a week 7 /
365.25 of one (`modelling-choice`; note ERHS's month is 4.28 weeks = 29.96
days, 1.6% short of 365.25/12); (b) the producer's per-capita amount divides by
the household size in the same file (`variable-label` where the label says
so; `derived-from-data` where an exact identity shows it); (c) no deflation is
applied (`modelling-choice`, #2212 "No new common deflator").

### Registration

- `data_info.yml` `Index Info`: `consumption: (t, v, i, Component, Basis)`
  beside the other household tables; `Columns: consumption:` with
  `Consumption` (float, required), `Period`, `Prices`, `Variable` (str,
  required), `PriceBase`, `HouseholdSize`, `Currency`, `Derivation`
  (optional).  Cost 0 hashes (not a build input).
- Each wired country's `data_scheme.yml` declares the table (a country-hash
  event); each wave's `data_info.yml` gains a `consumption:` block with the
  welfare file and the wave's own `sample` key spec.
- The hook: one line per EHCVM country module importing the shared melt from
  `lsms_library/consumption.py` (not `ehcvm.py`, which two other lanes edit).

### What stage 1 would serve (by the ruling as written)

| country / waves | file | rows per household |
|---|---|---|
| Benin 2018-19, 2021-22; Burkina Faso 2018-19, 2021-22 (Panel + Cross_Section); Cote d'Ivoire 2021-22; Guinea-Bissau 2018-19, 2021-22; Mali 2018-19, 2021-22; Niger 2018-19, 2021-22; Senegal 2018-19, 2021-22; Togo 2018, 2021-22 | `ehcvm_welfare_*` (16 files, 109,424 households, no duplicate `(grappe, menage)`, no exact repeats, no NA in `dali`/`dnal`/`dtot`, no `hhsize` <= 0) | `dtot` (total, household, year), `dali` (food), `dnal` (nonfood); `Prices` NA (S1); `pcexp` withheld (S2) |
| EthiopiaRHS 2004, 2009 | `consumptionaggregates_123456.tab` (`*6` slice, 1,368), `consumptionAggrgates_r7.tab` (1,357) | `cons` (total, household), `food` (food, household), `rconspc` (total, per capita, `Prices` real); `Period` month in 2004, NA in 2009; `PriceBase` NA |

`dtot = dali + dnal` holds in all 16 EHCVM files to a relative error of at
most 6e-8 (98% of rows differ beyond 1e-9: float storage), so the test uses a
relative tolerance of 1e-6.

### Measured facts the design rests on

- `pcexp = dtot / (hhsize x def_spa)` in all 16 EHCVM files, every row within
  1e-6 (median 2.3e-8).  No variant with `def_temp`, `def_temp_adj`,
  `def_temp_cpi` or `def_temp_prix2021m1x` reproduces it (best median 2.6e-3),
  nor does `eqadu1` (0.29-0.38).  So `pcexp` is per capita and spatially
  deflated; whether `dtot` already carries the temporal deflator cannot be told
  from the file.
- `dtot` is not the plain sum of `ehcvm_conso_*.depan` per household (median
  relative gap 1.8-7.4%, every household differs), so the conso file does not
  pin `dtot`'s price basis either.
- The held EHCVM documentation (Mali 2021-22 BID, Burkina Faso and Togo 2018
  BIDs, Niger DDI 4296, Mali 2021-22 DDI 6275) says only "Annual total
  household consumption" / "Conso annuelle totale menage" for `dtot` and
  "Well-being indicator" for `pcexp`; it states no price basis, deflator base
  or per-person basis.  (The Burkina Faso *rapport général* could not be read:
  no PDF text tool on this cluster, and its fonts defeat a stream parser.)

## §6 Open questions for the human

Each is: question, options, recommendation, cost.  S1, S3 and S6 block the
build; S2 and S4 do not; S5 blocks the EthiopiaRHS migration.

**S1 -- EHCVM price basis, and which rows the harmonised total may use.**
No held EHCVM document states whether `dtot` / `dali` / `dnal` are nominal,
so by the ruling `Prices` is NA on all 16 waves (109,424 households).  The
harmonised total is "nominal only".  Read as "only rows the producer states
are nominal", it is empty for every EHCVM wave -- the core of stage 1.
- (a) Only stated-nominal rows are eligible.  EHCVM harmonised total empty;
  ERHS likewise (its `cons` price basis is not stated either).
- (b) The library applies no deflator: a total the producer does not mark
  `real` is eligible, and the harmonised row carries the source's `Prices`
  (NA stays NA, visibly).  EHCVM and ERHS 2004 get totals; ERHS 2009 does not
  (no stated `Period`).  The brief's own wording, "nominal only, no common
  deflator", glossed by #2212's "No new common deflator ... is needed", reads
  as this.
- (c) Admit an exact identity in the producer's own file as `derived-from-data`
  evidence (S5).  ERHS `cons` becomes `nominal` (it is the undeflated base of
  the producer's real series); EHCVM `dtot` stays NA (no identity pins it), so
  (c) alone does not rescue EHCVM.
- (d) Find a producer statement first: no EHCVM methodology note on the
  welfare aggregate is held, and the Burkina Faso *rapport général* (held,
  3.9 MB) could not be read here; acquiring the UEMOA/EHCVM welfare note, or
  reading the rapport with a PDF tool, may settle it as a statement.
- Recommendation: (b), with (d) in parallel.  Cost: (b) none beyond stating
  the rule in the derivation's assumptions; (d) an acquisition or a reading
  task, and a rebuild of the nine wired countries if it changes a served
  `Prices` after the build.

**S2 -- `pcexp`.**  Its label is only "Indicateur de bien-être"; the exact
identity `pcexp = dtot / (hhsize x def_spa)` shows per capita and spatially
deflated, base not stated.  `Basis` is an index level, so it cannot be NA.
- (a) Omit `pcexp` (the household aggregates #2212 names are `dtot`, `dali`,
  `dnal`, `hhsize`).  (b) Serve it as `(total, per capita)` with the price
  basis S6 settles, on the identity (`derived-from-data`).
- Recommendation: (a) for stage 1; (b) once S5 and S6 are settled.  Cost:
  adding it later rebuilds the nine wired countries' `consumption` (and, as
  every wave-block edit does, every table of those waves).

**S3 -- the index is not unique for stage 2, and it is registered now.**  The
ruling puts the price basis in a column, but nearly every stage-2 producer
ships two series of the same `Component` x `Basis`:
Malawi IHS4-6 `expagg` (nominal, household) and `rexpagg` (real, household);
Tanzania `expm` / `expmR` (household, annual); Uganda `nrrexp30` (nominal,
monthly) and `cpexp30` (constant prices); Nigeria 2018-19 `totcons_pc`
(nominal, per capita) and `totcons_adj` plus `totcons_adj_norm` (both
"spatially and temporally adjusted", per capita); Ethiopia W4-W5
`nom_totcons_aeq` and `spat_totcons_aeq` (per adult equivalent).  Ethiopia
also ships components beyond the three (`educ_cons_ann`, `fafh_cons_ann`,
`utilities_cons_ann`), and Malawi twelve COICOP categories.
- (a) Keep `(t, v, i, Component, Basis)` and serve one series per cell
  (e.g. prefer nominal); the other is dropped -- against #2212's "keep the
  producer's series distinct".
- (b) Add the price basis to the index: `(t, v, i, Component, Basis, Prices)`.
  It collides with S1: `Prices` is NA on every EHCVM row (3 x 109,424) and on
  ERHS `cons`, i.e. a NaN key on all of stage 1 (Site I warns; the next
  `groupby` deletes them).  So (b) needs a declared value such as
  `not stated` in place of NA, which departs from the ruling's "NA"; and it
  still leaves Nigeria 2018-19's two adjusted per-capita series colliding.
- (c) Add the source `Variable` to the index: `(t, v, i, Component, Basis,
  Variable)`.  Unique by construction, no NA key, every producer series kept;
  the conventions stay columns as ruled.  Costs a level users select on (for
  stage 1 it is one variable per cell, so `Variable` is a passenger there).
- Extra components: extend the `Component` vocabulary per producer
  (`education`, `food away from home`, `utilities`, COICOP groups) or serve
  only total / food / nonfood.
- Recommendation: (c), and extend `Component` per producer.  Cost: whatever
  is chosen, choosing it after stage 1 is built means changing the registered
  index and every wired wave's parquet -- a cold re-warm of all tables of the
  nine wired countries (eight EHCVM plus EthiopiaRHS), since the hook lives in
  each country module.

**S4 -- Nigeria visits (confirm).**  Reading: W1-W3 visit-1 and visit-2
aggregates are served under their own `t` (`2010Q3` / `2011Q1`, ...), not a
`visit` level.  Also: the W1-W2 CSVs carry no labels, and #2212 says W1-W3
`totcons` is per person; W3's label agrees ("Total consumption per capita"),
W1-W2 have no statement, so their `Basis` would rest on #2212 and W3.
Recommendation: confirm both.  Cost: none in stage 1 (Nigeria is stage 2).

**S5 -- what counts as "the producer states".**  Labels and documentation
only, or also an exact identity in the producer's own file
(`derived-from-data`, recorded per variable and tested)?  Decides ERHS `cons`
`Prices`, the ERHS `rconspc` `Basis` / `Prices` (the `.tab` files have no
labels; the library's column name `RealConsumptionPC` asserts both today), and
`pcexp`.
- (a) Statements only: ERHS `rconspc` has no stated `Basis`, and an index
  level cannot be NA, so the migration cannot place it.  (b) Admit exact
  identities.
- Recommendation: (b).  Cost: none beyond recording the basis per variable;
  blocks the EthiopiaRHS migration under (a).

**S6 -- `nominal` / `real` cannot say "spatially adjusted only".**  Full
labels (re-read untruncated; Stata stores at most 80 characters):
- Uganda 2013-14 `nrrexp30` "Monthly nominal household expenditures in
  market prices & after regional price a[djustment]" -- labelled nominal AND
  regionally adjusted; `cpexp30` "... in constant prices after adjusting for
  regional p[rices]".
- Ethiopia W4 `spat_totcons_aeq` "Annual consumption per AEQ, spatially
  adjusted (food prices only)".
- EHCVM `pcexp` = `dtot / (hhsize x def_spa)` (spatial only, by identity).
- Malawi IHS4 `rexpagg` "Total annual per capita consumption, spatially &
  (within IHS4) temporally adjust[ed]" (and household-scale values, see the
  inventory); Nigeria 2018-19 `totcons_adj` "spatially and temoraly adjusted";
  2023-24 "2023 prices, spatio-temporal adjustment within surve[y]".
Which side a spatially-adjusted-only series falls on decides whether the
"nominal only" harmonised total may use it (Uganda 2013-14 `nrrexp30` is the
household total there).
- (a) Keep the binary and call any spatial or temporal adjustment `real`.
  (b) Widen `Prices` to `nominal`, `spatially adjusted`, `temporally
  adjusted`, `spatially and temporally adjusted` (`real` meaning a stated
  constant-price base), plus `PriceBase`.  (c) Keep the binary and add a
  `Deflation` column naming what the producer applied.
- Recommendation: (b).  Cost: a vocabulary choice made before the build is
  free; after it, a rebuild of every wired country.

## Stage-2 inventory (evidence; nothing built)

Read with `get_dataframe(..., convert_categoricals=False)` and `pyreadstat`
metadata at `8034b77db` (`out/agwc-logs/inv2.log`, `inv2b.log`; labels in the
inventory log are cut at 70 characters, the S6 labels were re-read whole with
`scripts-agwcons/labels.py`).

| country | wave file | key | candidate variables (label) | notes |
|---|---|---|---|---|
| Ethiopia | `2011-12/Data/cons_agg_w1.dta` (3,969) | `household_id` | `total_cons_ann` "Total annual household consumption" (3,832 non-null), `food_cons_ann`, `nonfood_cons_ann`, `educ_cons_ann`, `nom_totcons_aeq` "Nominal annual consumption per adult equivalent", `hh_size`, `adulteq`, `price_index_hce` | 137 households without totals |
| Ethiopia | `2013-14/.../cons_agg_w2.dta` (5,262), `2015-16/.../cons_agg_w3.dta` (4,954) | `household_id2` (wave-1 `household_id` has blanks) | as W1 | |
| Ethiopia | `2018-19/.../cons_agg_w4.dta` (6,770), `2021-22/.../cons_agg_w5.dta` (4,959) | `household_id` | as W1 plus `fafh_cons_ann`, `utilities_cons_ann`, `nom_foodcons_aeq`, `nom_nonfoodcons_aeq`, `spat_totcons_aeq` "spatially adjusted (food prices only)" | S3 |
| Malawi | `2010-11/Data/Panel/Round 1 (2010) Consumption Aggregate.dta` (3,246), `2013-14/Data/Round 2 (2013) Consumption Aggregate.dta` (4,000; file label "ALL CONSUMPTION VARIABLES SPATIALLY/TEMPORALLY DEFLATED, IN 2013 PRICES") | `case_id` / `y2_hhid` | `rexpagg` "Total real annual consumption per household - 2013 Prices", `pcrexpagg` per capita, `rexp_cat*`, `hhsize`, `adulteq`, `price_indexL` | per-person identity testable (#2212) |
| Malawi | `2016-17/.../ihs4 consumption aggregate.dta` (12,447) | `case_id` | `expagg` "Total nominal annual consumption per household", `rexpagg` labelled "Total annual per capita consumption, spatially & (within IHS4) tempora[lly adjusted]" | label says per capita, values are household scale (median 581,704 vs `expagg` 594,800): a label/data conflict to resolve before wiring |
| Malawi | `2019-20/.../ihs5_consumption_aggregate.dta` (11,434), `2024-25/.../ihs6_consumptionaggregates.dta` (12,502), `2010-11/Data/Full_Sample/ihs3fc2M_consumption.dta` (12,271), `2004-05/Data/ihs2_pov.dta` (11,280) | `case_id` | `expagg` nominal, `rexpagg` real, per household; IHS2 `rexpagg` "Total Annual HH exp" | S3 |
| Nigeria | `2010-11/Data/cons_agg_wave1_visit1.csv` (4,933) / `visit2` (4,839); `2012-13/.../wave2_visit1/2.csv` (4,600 / 4,738) | `hhid` | `totcons`, `hhsize` (no labels in CSV) | S4 |
| Nigeria | `2015-16/Data/cons_agg_wave3_visit1/2.dta` (4,590 / 4,579) | `hhid` | `totcons` "Total consumption per capita", `hhsize` | per capita: do not divide again (#2212) |
| Nigeria | `2018-19/Data/totcons_final.dta` (4,976), `2023-24/Data/totcons_final.dta` (4,715), `2018-19-NLSS/Data/Household/totcons.dta` (22,110) | `hhid` | `totcons_pc` "annual, pc, nominal", `totcons_adj` "spatially and temporally adjusted" (2023-24: "2023 prices"), `totcons_adj_norm` | S3 |
| Tanzania | `2019-20/Data/consumptionsdd.dta` (1,184), `2020-21/Data/consumption_real_y4.dta` (3,352) and `_y5.dta` (4,709), `2014-15-EXT/.../consumptionnps4_extended_panel.dta` (988) | `sdd_hhid` / `y4_hhid` / `y5_hhid` | `expm` "Total consumption, annual, nominal(, hh)", `expmR` "annual, real", `foodbev`, `hhsize`, `adulteq` | S3; Tanzania's NPS back-casting design applies to the keys |
| Uganda | `2013-14/Data/UNPS 2013-14 Consumption Aggregate.dta` (3,118 rows, 3,117 `HHID`) | `HHID` | `nrrexp30` "Monthly nominal household expenditures in market prices & after regional...", `cpexp30` constant prices, `welfare`, `hsize`, `equiv` | one exact repeated row (#2166 rule 1) |
| Uganda | `2019-20/Data1/pov2019_20.dta` (3,099 rows; 3,074 with `hsize`) | `hhid` | `nrrexp30` "Monthly household expenditures in nominal prices", `cpexp30` "2009/10 constant prices", `welfare`, `hsize`, `equiv`, `spline` | 24 aggregate-only and 23 cover-only keys; `Data/HH` and `Data1/HH` are the same files (`Uganda/_/CONTENTS.org`) |

Pre-EHCVM files reachable later: Burkina Faso 2014 `emc2014_welfare.dta`
(`dalim`, `dnalim`, `deptotnd` nominal, `pcexp`), Niger 2011-12
`ECVMA2011_Welfare_en.dta` (`dalim`, `dnali`, `dtot`, `pcexp`), Niger 2014-15
`ECVMA2014welfare_T1c.dta`, Mali 2014-15 `eaci2014_agregatconso.dta`.

## Reads not yet completed

Read only in part.  This was written before the build, and the build went
ahead on the ruling, so it stays as a record of what was not read.  During
the build, these were added:
- every `TODO` / `WAITING` heading and open checkbox in the nine
  `CONTENTS.org`, by grep;
- every passage naming a welfare file, by grep;
- the Senegal 7B salt passage in full;
- EthiopiaRHS's `* Status` section in full.

The list as written before the build:
- `CONTENTS.org` of every wired country -- Mali, Niger, Burkina Faso,
  Senegal, Benin, Togo, Guinea-Bissau, Cote d'Ivoire and EthiopiaRHS.  What
  was read: the sections that grep for welfare / consumption aggregate /
  `hhid` / `dtot`, the Senegal salt passage, the Benin panel-key passage, the
  Burkina Faso 2014 / 2021-22 sample passages, and EthiopiaRHS's status,
  open-questions and 2026-12-16 sections.  Their TODO / WAITING / LOGBOOK
  entries were not read in full.
- `lsms_library/ehcvm.py`: the first 30 lines of the module docstring only.
- `.claude/skills/add-feature/SKILL.md`: the section list and the
  registration passages only.  `cross-country-features/SKILL.md` §1-§5 were
  read in full.

---

## Rulings (maintainer, 2026-12-21, relayed by the coordinator)

Every recommendation in §6 was accepted:

- **S1 (b).** A total whose price basis the producer does not state is
  eligible for the harmonised total. The row carries the source's `Prices`,
  so an NA stays NA. The rule is stated in the derivation's assumptions.
  **(d)**, in parallel and low priority: look for an EHCVM producer
  statement on the welfare aggregate's price basis (status below).
- **S2 (a).** `pcexp` is omitted from stage 1.
- **S3 (c).** The index is `(t, v, i, Component, Basis, Variable)`. The
  `Component` vocabulary is extended per producer as series need it.
- **S4.** Confirmed: Nigeria W1-W3 visits are separate `t`, and W1-W2
  `totcons` is per capita. Stage 2 only.
- **S5 (b).** An exact identity in the producer's own file is admitted as
  `derived-from-data` evidence, recorded per variable and tested. The
  wrong "total real consumption" comment in EthiopiaRHS is corrected.
- **S6 (b).** `Prices` takes `nominal`, `spatially adjusted`, `temporally
  adjusted`, `spatially and temporally adjusted` and `real` (a stated
  constant-price base), plus `PriceBase`.

## Stage 1 as built

Commits on `sweep/agw-consumption-20261221` (base `8034b77db`):

| commit | step |
|---|---|
| `dc2305c43` | the table: `lsms_library/consumption.py`, the `harmonised=` gate, the serve hook, the `Feature` carrier, the canonical registration, the three framework derivations, tests |
| `0a8d5b53f` | EthiopiaRHS migrated to the long table; scheme comment corrected (S5) |
| `ae8eab13a` | EHCVM: 16 files, 15 wave blocks, 8 country modules and schemes |
| `6a37bf838` | wave blocks and serve hook moved clear of sibling lanes (merge-tree) |
| `7b73971d2` | the three registry entries moved off the end of `derivations.yml` (merge-tree) |
| `def134f0e` | `Feature` keeps the all-NA convention columns (S1 b); registry-inputs and empty-wave tests |
| `04bb4dcfb` | `consumption` added to the `Feature Vocabulary` (the >= 3 declarers ratchet) |
| `d24c10008` | dated CONTENTS entries, nine countries |
| `085fb1b40` | this ledger, interim |
| `6ce8a5208` | `harmonise`: the dead empty-frame guard removed (a surviving mutant) |
| `e486cd2ec` | this ledger: tests, mutants, merge-tree, drafts |
| `de45e4258` | test: the nine-country `Feature('consumption')` call native as well as harmonised |
| `f6e9de04b` | this ledger: final measurements |
| `a8d1220b0` | two hunks moved clear of `crop-disposition` and `framework-small` (merge-tree), no behaviour change |
| `895757a38` | this ledger: the `a8d1220b0` checks (hashes 0 moved, 163 tests passed) |
| (last) | this ledger: the head run (861 passed) and labels by commit |


### What changed from the design above, and why

- **Index.** S3 (c) adds `Variable` as the last index level. Country frames
  come back `(i, t, v, Component, Basis, Variable)`, because
  `_finalize_result` puts `i, t, v` first for every table. `Feature`
  reorders them to the canonical order.
- **Every harmonised row carries `::consumption::harmonised-total`.** The
  design said a row served as-is would carry no key. But S1 (b) puts a rule
  in the derivation's assumptions, namely that an unstated price basis is
  eligible, and a rule needs a key on the rows it governs. The design's two
  other keys are joined to it with `+` where they apply. So an EHCVM
  harmonised row is `::consumption::harmonised-total`, and an EthiopiaRHS
  2004 row is `...harmonised-total+::consumption::annualised`.
- **Preference inside a rung.** A stated `nominal` row beats one whose
  `Prices` is not stated, and a household row beats a per capita one. Two
  rows still tied raise `ConsumptionHarmoniseError`. Neither tiebreak fires
  in stage 1, because every household has exactly one eligible total.
- **Where the code lives.** Both halves are in `lsms_library/consumption.py`.
  The build fingerprint folds only the closure of the imported callable
  (`framework_imports_fingerprint` walks `ehcvm_welfare` / `melt_aggregates`
  and their references), so a read-time edit costs no hash. The hash probe
  below measures this rather than assuming it.
- **The serve hook sits first in the generated method's
  `_finish_legacy_result`.** That is before the `j` relabel, which
  `consumption` lacks, and before `market=`. It was first written after the
  Mali block. A sibling lane (`framework-small`) appends there, so it was
  moved to remove the merge conflict.
- **The wave `consumption:` blocks sit right after each wave's `sample:`
  block, not at end of file.** `crop-disposition` appends at end of file in
  Burkina Faso and Mali 2021-22, and both lanes appending there conflicted.
- **Guinea-Bissau's hook module is `guinea-bissau.py`.** The framework loads
  `{name.lower()}.py`, and a helper `guinea_bissau.py` sits beside it. The
  first wiring went into the helper, and the hook never ran: the build
  narrowed the index and the grain collapse warned. The registration test
  now reads the file the framework loads.

- **`Feature` keeps the convention columns** (`def134f0e`).  Before the
  concat, `Feature` drops every column that is all NA for a country.  So a
  pooled frame lost `Prices` on the EHCVM countries and lost `PriceBase`
  everywhere, against S1 (b)'s "an NA stays visible as NA".
  `consumption.CONVENTION_COLUMNS` (`Period`, `Prices`, `PriceBase`) is now
  exempt from that drop for this table, and only for it.
- **`consumption` is in the coverage matrix's `Feature Vocabulary`**
  (`04bb4dcfb`).  `tests/test_feature_vocabulary.py` requires every feature
  declared by three or more countries to be listed there.  Each other
  country now grades `undeclared` for it, about 29 cells.

### (d) The EHCVM price basis: status

Not settled. The node has no PDF text tool (`pdftotext`, `gs`, `mutool`,
`qpdf`: none), and the session's PDF reader needs `pdftoppm`, which is also
absent. The Burkina Faso *rapport général*
(`Burkina_Faso/2018-19/Documentation/ehcvm_2018_rapport_general.pdf`, copied
to `.../out/agwc-docs/pdf/`) is therefore unread. Its fonts defeat a stream
parser. What the files show:

- `pcexp = dtot / (hhsize x def_spa)` holds exactly in all 16 files.
- Every file also ships `def_temp`, and no variant using it reproduces
  `pcexp`.

So `pcexp` applies only the spatial deflator. That is consistent with two
readings: `dtot` is undeflated, or `dtot` already carries the temporal
adjustment. The file cannot tell them apart. Either of two documents would
settle it:

1. The EHCVM consumption-aggregate methodology note, "Note méthodologique
   sur le calcul des agrégats de consommation et de pauvreté". Not held in
   any wave's `Documentation/`.
2. The welfare chapter of a country *rapport général*. The Burkina Faso one
   is held but unread.

The question is whether `dtot` is in the survey's current prices or carries
`def_temp`. If it is current prices, `Prices` becomes `nominal` on all 16
waves. That is a config edit in `consumption.EHCVM_WELFARE` and a country
re-warm for eight countries.

**Round 2 (2026-12-22): still open.** The coordinator extracted and read the
Burkina Faso *rapport général* (171 pages) and the Basic Information
Document. Neither states the price basis of `dtot`. The BID says only that
the welfare file includes "a spatial deflator, and a temporal deflator". The
Senegal, Mali and Niger catalog pages list no methodology note. The reading
is the coordinator's, not this lane's; it is recorded in
`consumption.EHCVM_WELFARE_EVIDENCE['dtot']['Prices']`, the eight EHCVM
CONTENTS entries and `docs/guide/consumption.md`. `Prices` stays NA, and
`dtot` stays eligible for the harmonised total (S1 b). Only the methodology
note named in item 1 above would settle it.

### Measurements (cold, private data roots, node n0228)

All builds are cold, in private data roots on node n0228. Each figure
names the commit it was measured at. Scripts are in
`/global/scratch/users/ligon/tmp/sue-compute/scripts-agwcons/`, and outputs
in `.../out/agwc-*`.

**Served table at `04bb4dcfb`, the last commit that changes a build input or the served frame (root `agwc-fin`,
`coverage.py`).** Every wired wave joins one-to-one to `sample()`:
- 0 households are unmatched on either side;
- 0 rows have `v` NA;
- rule 4 (many-to-many) does not fire.

| country | wave | households | in `sample()` | consumption only | `sample()` only | `v` NA rows | harmonised served | not served (reason) |
|---|---|---|---|---|---|---|---|---|
| Benin | 2018-19 | 8,012 | 8,012 | 0 | 0 | 0 | 8,012 of 8,012 | - |
| Benin | 2021-22 | 8,032 | 8,032 | 0 | 0 | 0 | 8,032 of 8,032 | - |
| Burkina_Faso | 2018-19 | 7,010 | 7,010 | 0 | 0 | 0 | 7,010 of 7,010 | - |
| Burkina_Faso | 2021-22 | 10,403 | 10,403 | 0 | 0 | 0 | 10,403 of 10,403 | - |
| CotedIvoire | 2021-22 | 12,965 | 12,965 | 0 | 0 | 0 | 12,965 of 12,965 | - |
| Guinea-Bissau | 2018-19 | 5,351 | 5,351 | 0 | 0 | 0 | 5,351 of 5,351 | - |
| Guinea-Bissau | 2021-22 | 5,351 | 5,351 | 0 | 0 | 0 | 5,351 of 5,351 | - |
| Mali | 2018-19 | 6,602 | 6,602 | 0 | 0 | 0 | 6,602 of 6,602 | - |
| Mali | 2021-22 | 6,143 | 6,143 | 0 | 0 | 0 | 6,143 of 6,143 | - |
| Mali | warnings: NullReadWarning, UnicodeWarning |||||||
| Niger | 2018-19 | 6,024 | 6,024 | 0 | 0 | 0 | 6,024 of 6,024 | - |
| Niger | 2021-22 | 6,622 | 6,622 | 0 | 0 | 0 | 6,622 of 6,622 | - |
| Senegal | 2018-19 | 7,156 | 7,156 | 0 | 0 | 0 | 7,156 of 7,156 | - |
| Senegal | 2021-22 | 7,120 | 7,120 | 0 | 0 | 0 | 7,120 of 7,120 | - |
| Togo | 2018 | 6,171 | 6,171 | 0 | 0 | 0 | 6,171 of 6,171 | - |
| Togo | 2021-22 | 6,462 | 6,462 | 0 | 0 | 0 | 6,462 of 6,462 | - |
| EthiopiaRHS | 2004 | 1,368 | 1,368 | 0 | 0 | 0 | 1,368 of 1,368 | - |
| EthiopiaRHS | 2009 | 1,357 | 1,357 | 0 | 0 | 0 | 0 of 1,357 | period_not_stated 1,357 |

- **EHCVM:** 109,424 households and 328,272 rows, three per household. The
  household count equals the inventory's count of rows in the 16 files.
- **EthiopiaRHS:** 8,175 rows for the same 1,368 and 1,357 households. Keyed
  on `(t, i, v)` and pivoted back to the old wide columns, the head frame
  equals the base build's `consumption()` exactly: 2,725 households x 6
  columns, `assert_frame_equal(check_exact=True)`. The base frame came from
  the cold `agwc-tb-b3-ERH` root at `8034b77db` and the head frame from
  `agwc-tb-h3-ERH` at `04bb4dcfb` (`erh_keyed.py`).
- **Harmonised:** 110,792 of 112,149 households are served. The 1,357 not
  served are EthiopiaRHS 2009, all `period_not_stated`.
- **Warnings:** the consumption calls raise none, with one exception. Mali's
  raise a `NullReadWarning` and a `UnicodeWarning`. The `NullReadWarning`
  says `sample.strata` is empty in 2014-15; it comes from the nested
  `sample()` that the v-join reads, and the table it names is unchanged by
  this lane. The `UnicodeWarning` is pre-existing too: the base build's cold
  `sample()` raises it (`tables-Mali.json`, base and head alike).

**Cache cost (stash-probe, `scripts-ugr/hashprobe.py` / `hashcmp.py`;
"tables" is `Country._table_cache_hash`, "wave-tables" is
`Wave._input_hash`).**

| from -> to | tables | wave-tables | `build_transforms_fingerprint` | `framework_imports_fingerprint` |
|---|---|---|---|---|
| base `8034b77db` -> `dc2305c43` (framework: module, gate, hook, carrier, registrations) | 0 of 559 | 0 of 2,345 | 0 of 45 | 0 of 38 |
| `dc2305c43` -> `0a8d5b53f` (EthiopiaRHS migration) | 18, all EthiopiaRHS | 144, all EthiopiaRHS | 0 | 1 (EthiopiaRHS) |
| `0a8d5b53f` -> `ae8eab13a` (EHCVM wiring) | 193, the 8 EHCVM countries | 602 | 0 | 8 |
| `ae8eab13a` -> `04bb4dcfb` | 193, the 8 EHCVM countries | 364 | 0 | 0 |
| **base -> `04bb4dcfb` (the last build-input change; = base -> head)** | **211 of 567** | **746 of 2,370** | **0 of 45** | **9 of 38** |
| `04bb4dcfb` -> `6ce8a5208` (the CONTENTS entries, the ledger, the `harmonise` guard) | 0 | 0 | 0 | 0 |
| `6ce8a5208` -> `a8d1220b0` (the two hunks moved for merge-tree) | 0 of 567 | 0 of 2,370 | 0 of 45 | 0 of 38 |
| positive control: no-op statement in `melt_aggregates` at `ae8eab13a` | 211 | 746 | 0 | 9 |
| negative control: no-op statement in `harmonise` at `ae8eab13a` | 0 | 0 | 0 | 0 |

- The `ae8eab13a` -> `04bb4dcfb` row comes from `6a37bf838`, which moved each
  EHCVM wave block inside its `data_info.yml`, a build input. No commit after
  that touches a build input:
  - `7b73971d2` moves the entries inside `derivations.yml`;
  - `def134f0e` is read-time `feature.py` and `consumption.py`;
  - `04bb4dcfb` is the vocabulary list in `data_info.yml`;
  - `d24c10008` and the ledger are documentation;
  - `6ce8a5208` is read-time `harmonise`;
  - `de45e4258` is a test;
  - `a8d1220b0` makes the consumption branch of `_attach_table_derivations`
    its own `if` ahead of `food_expenditures`, and lists `consumption` one
    line earlier in the vocabulary.

  The `04bb4dcfb` -> `6ce8a5208` and `6ce8a5208` -> `a8d1220b0` probes
  measure this: 0 of every kind.
- At base -> final, every table and every wave-table of the nine countries
  moves, and nothing else does. That includes 8 new tables (`consumption`
  in the 8 EHCVM countries) and 25 new wave-tables. So the re-warm is cold
  and covers every wave of all nine countries, not only the wired EHCVM
  waves; Cote d'Ivoire alone is 132 wave-tables.
- The cause is that the nine country modules import `ehcvm_welfare` /
  `melt_aggregates`, and `framework_imports_fingerprint` folds that import
  into every hash of the country. An edit to the build-time half of
  `consumption.py` is therefore a cold re-warm of these nine countries,
  which the positive control confirms. An edit to the read-time half
  (`serve`, `harmonise`) moves nothing, which the negative control confirms.
- *Superseded in round 2* (review finding 4): the EHCVM import moved into
  the wired waves' `mapping.py`, so only those waves, EthiopiaRHS and the
  country-level tables fold it now (518 of 2,370 wave-tables). See
  "Round 2", below. The round-1 figures here describe `04bb4dcfb`.

**Other tables, base vs head.** Every table of each country was built cold
in its own private root by `tables.py`, once at base `8034b77db` and once at
a head commit. `cmp_tables.py` then compared shape, index names, columns,
dtypes and a hash of the values.

| country | head built at | other tables frame-equal to base | same error both sides | `consumption` |
|---|---|---|---|---|
| Benin | `7b73971d2` | 22 of 22 | 0 | new, 48,132 rows |
| Burkina_Faso | `ae8eab13a` | 24 of 24 | 0 | new, 52,239 rows |
| CotedIvoire | `04bb4dcfb` | 21 of 21 | 0 | new, 38,895 rows |
| Guinea-Bissau | `04bb4dcfb` | 22 of 22 | 0 | new, 32,106 rows |
| Mali | `ae8eab13a` | 23 of 23 | 0 | new, 38,235 rows |
| Niger | `ae8eab13a` | 24 of 24 | 0 | new, 37,938 rows |
| Senegal | `ae8eab13a` | 22 of 22 | 0 | new, 42,828 rows |
| Togo | `7b73971d2` | 22 of 22 | 0 | new, 37,899 rows |
| EthiopiaRHS | `04bb4dcfb` | 16 of 16 | 0 | long, 2,725 -> 8,175 rows |

All 196 other tables are frame-equal, and none fails on either side. The
heads sit at three commits because the queues started as the lane
advanced; none is at `a8d1220b0` or later. The comparison still holds for the head, for two reasons:
- every later commit either moves a wave block within its `data_info.yml`,
  which leaves its content unchanged, or touches only read-time code gated
  on `consumption` or `Feature` (`a8d1220b0`'s `if` included), and no hash
  moves after `04bb4dcfb`;
- the three countries built at `04bb4dcfb` are frame-equal too.

### Tests and mutants

All runs used `--dist=loadfile` with an explicit `-n`, BLAS pinned and
`LSMS_BUILD_WORKERS=1`, on node n0228, with output to files under
`.../out/agwc-dev7/` and `.../out/agwc-fin/`.

- **Final count, at the head `895757a38`** (`agwc-fin/final-head.log`,
  `-n 6`, warm root): 861 passed, 2 skipped, 1 xfailed, 0 failed. The run covers the eight files of the `de45e4258` run below,
  plus `test_purchase_gap_valuation`, `test_plot_labor_derivations` and
  `test_own_production_valuation`, which `rg` selects for
  `_attach_table_derivations` / the purchase-gap unlisting that
  `a8d1220b0` touched. `test_coverage_matrix` and
  `test_feature_vocabulary` (`-m "not requires_s3"`) at the same head
  (`agwc-dev7/covmat-head.log`): 89 passed.
- **At `de45e4258`**
  (`agwc-fin/final-de45.log`, `-n 4`): 616 passed, 0 failed, 0 skipped.
  The run covers `test_consumption`, `test_consumption_data`,
  `test_feature_attrs_carriers`, `test_gh1911_feature_gated_kwargs`,
  `test_schema_consistency`, `test_currency`, `test_derivations` (with its
  `requires_s3` tests) and `test_feature_vocabulary`.
- **At `a8d1220b0`, after the two hunks moved for merge-tree**
  (`agwc-mut2/t-a8d1220b0.log`, `-n 3`): `test_consumption`,
  `test_consumption_data`, `test_feature_vocabulary` and `test_derivations`
  give 163 passed, 0 failed.
- **The lane's suites, at `def134f0e`** (`mine-d13.log`): 558 passed, 0
  skipped. The suites are `test_consumption`, `test_consumption_data`
  (`requires_s3`, 9 countries), `test_feature_attrs_carriers`,
  `test_gh1911_feature_gated_kwargs`, `test_schema_consistency` and
  `test_currency`. Earlier, at `7b73971d2`, the same set plus
  `test_derivations` gave 598 passed.
- **Registry-wide suites, selected by `rg` on what the lane touches**
  (`index_info`, `_check_table_kwargs`, `_ATTRS_CARRIERS`, `_no_v_join`,
  `framework_imports_fingerprint`, the scheme and registry enumerators;
  `-m "not requires_s3"`, `broad-d13.log`): 27 files, 1,468 passed, 2
  skipped, 1 xfailed and 1 failed. The failure was
  `test_feature_vocabulary`'s three-declarer ratchet, which `04bb4dcfb`
  fixes. At `04bb4dcfb`:
  - `test_feature_vocabulary` + `test_nonfood_expenditures_schema`: 34
    passed, 1 skipped;
  - `test_coverage_matrix` (`not requires_s3`): 79 passed;
  - `test_table_structure -k consumption` (`requires_s3`, on the warm
    `agwc-fin` root): 54 of 54. That covers the nine cached parquets, the
    declared columns, no all-null non-optional column, and
    `is_this_feature_sane`.
- **`Feature('consumption')`, all nine countries, native and harmonised,
  with a parquet round-trip; and the registry's `inputs` callables for
  Mali and EthiopiaRHS**, at `de45e4258` on the warm `agwc-fin` root: 4
  passed.
- **Mutants**, run at `04bb4dcfb` (step `agwc-mut2`, `mutants.py`); the
  eight `harmonise` / serve mutants were re-run at `6ce8a5208`.
  `mutants.py` predates `a8d1220b0`, but none of its anchors is on a line
  that commit moved. Each mutant replaces one line, runs only the tests it
  names, and must fail them:

| mutant | result at `04bb4dcfb` |
|---|---|
| `rule1-keep-repeats` | KILLED |
| `rule2-no-raise` | KILLED |
| `spec-real-without-base` | KILLED |
| `harmonise-real-eligible` | KILLED |
| `harmonise-pc-first` | KILLED |
| `harmonise-no-tie-raise` | KILLED |
| `harmonise-no-annualise` | KILLED |
| `harmonise-dtype` | KILLED |
| `rule4-no-check` | KILLED |
| `currency-wrong` | KILLED |
| `unlist-noop` | KILLED |
| `gate-open` | KILLED |
| `gate-any-table` | KILLED |
| `carrier-dropped` | KILLED |
| `ehcvm-pcexp` | KILLED |
| `registry-scope` | KILLED |
| `wave-key` | KILLED |
| `feature-drops-conventions` | KILLED |
| `serve-empty-crash` | SURVIVED rc=0 |
| `inputs-wrong-component` | KILLED |
| `serve-hook-removed` | KILLED |
| `erhs-rconspc-nominal` | KILLED |
| `erhs-keep-out-of-round` | SURVIVED rc=0 |
| `ehcvm-dali-as-dtot` | KILLED |

  22 of 24 are killed. The two survivors:
  - `serve-empty-crash` forced `harmonise`'s grouped branch on an empty
    candidate frame, and the empty-frame test still passed: pandas groups
    an empty frame without error. So the `if len(cand):` guard was dead.
    `6ce8a5208` removes it, the mutant is retired with it, and the
    `harmonise` mutants were rerun at `6ce8a5208`: 8 of 8 killed: `harmonise-real-eligible`, `harmonise-pc-first`, `harmonise-no-tie-raise` (re-anchored to the new indentation), `harmonise-no-annualise`, `harmonise-dtype`, `rule4-no-check`, `currency-wrong` and `unlist-noop`. The remaining data-free `test_consumption.py` suite and the empty-wave, EthiopiaRHS-harmonised and EHCVM-`Feature` data tests give 60 passed at `6ce8a5208`.

  - `erhs-keep-out-of-round` survives, as it did at `ae8eab13a`. It removes
    the `_drop_all_nan_value_rows` call before the EthiopiaRHS melt. It is
    **equivalent on the served values**, for two reasons:
    - `melt_aggregates` keeps only rows whose `Consumption` is not NA, and
      an out-of-round household of the pooled R1-R6 file is NA in every
      series;
    - the pooled file's `i` is unique across all 1,598 rows, so rules 1 and
      2 see no repeat either way.

    The call is kept, not deleted. It scopes rules 1 and 2 to the round's
    own 1,368 households, which matters if a future pooled file repeats a
    key outside the round. It is also the documented R6-population filter
    the other EthiopiaRHS aggregate tables use.

### Merge-tree

`git merge-tree --write-tree <branch> HEAD` was run against
`origin/development` and against every `origin/sweep/*` branch touching a
file this lane touches. It was rerun after each commit that could add a
conflict. The last sweep is a snapshot at `895757a38`, after a fetch on
2026-12-21 at about 18:00. Sibling branches keep moving after that.
Conflicts found and removed:
- `crop-disposition`: end of file in the Burkina Faso and Mali 2021-22
  `data_info.yml`. Fixed by placing each wave block after `sample:`.
- `framework-small`: the generated method's finisher in `country.py`.
  Fixed by moving the serve hook to the top of the finisher.
- `plot-labor-keys`: end of file in `derivations.yml`. Fixed by moving
  the entries.
- `crop-disposition` (after a fetch late in the session): the
  `Feature Vocabulary` line after `community_prices`. Fixed by listing
  `consumption` before it (`a8d1220b0`).
- `framework-small` (the same fetch): the branch after `food_expenditures`
  in `_attach_table_derivations`. Fixed by making the consumption branch
  its own `if`, ahead of it (`a8d1220b0`).

What remains cannot be avoided:
- **`framework-20261220`**, **`framework-small-20261221`** and
  **`agw-participation-note-20261221`** each append a carrier at the end of
  `feature._ATTRS_CARRIERS`, as this lane does (`valuation`,
  `labels_collisions` and `farm_participation`). Each also extends the two
  literals in `tests/test_feature_attrs_carriers.py`.
  - Resolution: keep every entry.
  - Each of those three branches asserts its own carrier at index 12, so
    they also conflict with one another, and every one that lands after the
    first must move its index.
  - Moving this lane's carrier off the end would not help: it would
    shift theirs past index 12 with no textual conflict to say so.
  - This lane finds its carrier by name, so `consumption_harmonised` can
    go last.
- **`crop-kg-20261221`** reports conflicts in `AGENTS.md` and
  `Ethiopia/_/CONTENTS.org`. Neither file is touched here: the same
  conflicts appear between that branch and this lane's base `8034b77db`
  alone. Against current `origin/development` it merges cleanly.

## Round 2 (PR #2262 review `083c702c`, 2026-12-22)

The independent review returned REQUEST_CHANGES and every number it gave
reproduced. Fixed with new commits on the branch, no rebase:

| finding | what was wrong | fix |
|---|---|---|
| F1 | `derivations.call_inputs` runs an inputs callable with missing-value decoding off (`missing_codes.native()`, GH #1983). These callables read the served table through the Country API, so on a cold root they built and cached `consumption` and `sample` undecoded, under the ordinary hash: Mali's `sample` lost 6 missing-code reports and Niger's 5, for good | `consumption._native` resets the flag to its default for its own call and restores it after |
| F2 | `harmonise` took the rung minimum and the unstated-price minimum apart, so they could fall on different rows: `(household, year, NA)` beside `(household, month, nominal)` served the household nothing | one rank, `2 * rung + unstated`: the first rung with a row wins, `nominal` preferred within it |
| F3 | the ineligible case was tested for `real` only; the reviewer's two mutants (`spatially adjusted`, `spatially and temporally adjusted` made eligible) survived | the test is parametrised over every value of `PRICES` but `nominal`, on both Bases, alone and beside an eligible row |
| F4 | the hook import in each EHCVM country module folded `melt_aggregates` into every hash of the country, unwired waves included (336 wave-tables of other waves) | coordinator decision: the import moved into each of the 15 wired waves' `mapping.py`; the eight country modules are byte-identical to base. EthiopiaRHS is left as built: it has no `mapping.py`, and its spec lives in its module |
| F5 a | `annualised_inputs` returned 2,736 EthiopiaRHS rows (`cons6` and the ineligible `rconspc6`) for 1,368 annualised totals | `annualised_inputs` / `per_capita_inputs` return exactly the native rows `harmonise` chose and stamped with that key (`_select` is shared by both) |
| F5 b | rule 1's repeat count is a build-time warning and does not survive the cache | stated as a stage-2 prerequisite (residuals, below); no stamp now, per the coordinator |
| F5 c | rule 3 was described as "kept and measured" | chosen: **no call reports a `sample()` household with no aggregate.** The other half (an aggregate with no `sample()` household) is served with `v` NA and reported by Site I. Stated in `serve`'s docstring, the guide, the CONTENTS entries and here |
| F5 d | `cons7` had no `Basis` entry; `food6` / `food7` `Basis` cited an inequality as `derived-from-data`; a comment named the wrong test file | `cons7` `Basis` rests on `conspc7 = cons7 / hhsize`, exact; `food6` / `food7` are labelled kind `inequality`; `consumption.EVIDENCE_KINDS`; an `ast` test requires an entry for every stated convention and never counts an inequality as an identity; the comment names both test files |
| F5 e | `Period`, `Prices`, `PriceBase` were `required` canonically but NA by ruling | `optional: true` in `lsms_library/data_info.yml`, as every country scheme already had them |
| F5 f | no user guide | `docs/guide/consumption.md`, in the mkdocs nav |
| F5 g | the merge note named carriers on mirror-only branches | refreshed against the `sweep/*` branches on GitHub (below) |
| CI 1 | CI on `d359bd74c`: `test_api_discoverability::test_dispatcher_kwargs_are_discoverable`, "Undocumented data-method kwarg(s): harmonised" | the round-2 guide already satisfied it (the test looks for `harmonised=` anywhere under `docs/`); `harmonised=` is also a row of the generated kwarg table (`scripts/gen_data_method_docs.py` and `docs/guide/data-methods.md`, the same row, so `--check` stays current), linking the guide |
| CI 2 | CI: `test_gh1136_roster_derived_attrs::test_two_waves_carry_what_the_roster_carries`, the new carrier `consumption_harmonised` is on neither side | **listed in `NOT_CARRIED`**, with the reason: it is the report of `consumption(harmonised=True)`, written only on the `consumption` table, and the roster is never harmonised, so the roster-derived path has nothing to attach |
| CI 3 | CI: `test_gh1500_senegal_missing_food_unit::test_live_yaml_and_2021_binding_remain_source_exact` pins four Senegal files whole, and this lane adds to each | the test guards Senegal's `food_acquired` `u` path (GH #1500): the 2018-19 binding of `s07bq03b`, the 2021-22 module's food hooks, the scheme's `food_acquired` entry. The additions cannot be kept out of the pinned files (a wired wave's block and its hook import live there), so each pin is renewed as the test's earlier renewals were, with a dated comment naming what was added and that no guarded line changed: 2018-19 and 2021-22 `data_info.yml` (a `consumption` block), 2021-22 `mapping.py` (the hook import, from F4), `data_scheme.yml` (the `consumption` entry). `categorical_mapping.org` is untouched; the test's `food_acquired` substring assertions are unchanged and pass |

**`cons6`'s `Basis` changed kind too.** It cited "Overview fn 17:
household consumption aggregates", a documentation claim this lane cannot
re-check (the extracted Overview text in the session outputs does not hold
it). It now rests on the exact identity `rconspc6 = cons6 / hhsize6 /
(fpi6/100)`, which `test_erhs_identities` checks at rtol 1e-12. The `Period`
entries citing footnote 17 are unchanged and not extended.

### Round-2 commits

| commit | step |
|---|---|
| `546a69756` | F4: the EHCVM hook moved into the 15 wired waves' `mapping.py`; the 8 country modules byte-identical to base |
| `660509907` | F1, F2, F3, F5 a/c/d/e: code, registry text, evidence, tests |
| `c8311ba8b` | F5 f: `docs/guide/consumption.md`; the nine CONTENTS entries |
| `e9ed1cae9` | this ledger, interim |
| `2a8bcbfd3` | merge of GitHub `development` `568143654` (no conflicts; `git diff --check 568143654 HEAD` clean) |
| `e9da6d382`, `5d538c6af` | this ledger (`e9da6d382` also published the merge, which the post-commit hook does not) |
| `db5fdbff3` | F5 c: a data-free test of rule 3's reported half (Site I names an aggregate household `sample()` lacks); the 15 wired waves' `data_info.yml` comments now name the wave's `mapping.py` |
| `9f7f5112c` | CI 1-3: the `harmonised=` kwarg row, `NOT_CARRIED`, the four Senegal pins |
| `289463e6e` | the fourth Senegal pin (2018-19 `mapping.py`, the F4 import) |
| `e38379295` | this ledger (pushed to GitHub by the coordinator) |
| (last) | this ledger: the unit tier, the six countries' tables |

### F4: where the hook lives, and the hash probe

The wave's formatting functions are its country's updated with its own
`mapping.py` (`Wave.formatting_functions`), and a callable named after the
table is its `df_edit` hook, so `from lsms_library.consumption import
ehcvm_welfare as consumption` in a wave's `mapping.py` is the hook for that
wave alone. Each import sits right after the wave's `import
lsms_library.local_tools as tools` line, clear of every sibling hunk.

Stash-probe, base `8034b77db` -> `546a69756` (`scripts-ugr/hashprobe.py`):

| | round 1 (`04bb4dcfb`) | round 2 (`546a69756`) |
|---|---|---|
| `_table_cache_hash` | 211 of 567 | 211 of 567 |
| `Wave._input_hash` | 746 of 2,370 | **518 of 2,370** |
| `build_transforms_fingerprint` | 0 of 45 | 0 of 45 |
| `framework_imports_fingerprint` | 9 of 38 | **1 of 38** (EthiopiaRHS) |

Wave-tables by country at `546a69756`: Benin 48, Burkina Faso 53, Cote
d'Ivoire **27** (of 132; the reviewer's arm 3 measured the same), EthiopiaRHS
144, Guinea-Bissau 46, Mali 52, Niger 54, Senegal 48, Togo 46. In each EHCVM
country that is every table of each wired wave, plus the new `consumption`
wave-table of each unwired wave (10, its scheme entry being new). Every
country-level table of the nine still moves, because a country table folds
every wave.

**Positive control** (a no-op statement in `melt_aggregates`, against
`546a69756`): 211 tables, 508 wave-tables, 1 `framework_imports_fingerprint`.
All 9 country `consumption` tables move, and 23 of the 33 `consumption`
wave-tables: the 15 wired EHCVM waves and EthiopiaRHS's 8. The 10 that do not
move are the unwired waves (Burkina Faso 2014, Cote d'Ivoire 1985-86 to
1988-89 and 2018-19, Mali 2014-15 and 2017-18, Niger 2011-12 and 2014-15),
which do not run the hook. So an edit to the melt re-warms the wired waves,
every EthiopiaRHS wave and the nine countries' country-level tables, and
nothing else.

Round 1's docstring and the cache-cost text said the closure "folds into
every hash of the country". That is now true of EthiopiaRHS only. Both
are corrected, the round-1 measurement section carries a pointer here, and
the 15 wave `data_info.yml` comments that called the hook "the country's"
now name the wave's `mapping.py`.

### Round-2 measurements on the merge (`e9da6d382`, node n0228, cold private roots)

`e9da6d382` is the merge `2a8bcbfd3` plus one ledger-only commit, so
every code and config input is the merge's. Later commits: `db5fdbff3`
adds a data-free test and changes comments in the 15 wired waves'
`data_info.yml` (build inputs, so it is re-probed below); `9f7f5112c`
changes tests, a docs page and the docs generator only (no build input,
no served value).

**Hashes at `db5fdbff3`** (the comment edits): `development` `568143654`
-> `db5fdbff3`, 211 of 567 tables, 518 of 2,370 wave-tables, 0 of 45
`build_transforms_fingerprint`, 1 of 38 `framework_imports_fingerprint`:
the same counts and the same countries as the merge. Against the merge
itself, 193 tables and 364 wave-tables move, all in the eight EHCVM
countries (EthiopiaRHS none), and no fingerprint: the comment edits re-warm the eight
EHCVM countries once more, which the merge's figures already include.

**Hashes.** `development` `568143654` -> `e9da6d382`: 211 of 567 tables,
518 of 2,370 wave-tables, 0 of 45 `build_transforms_fingerprint`, 1 of 38
`framework_imports_fingerprint` (EthiopiaRHS), the same as base ->
`546a69756`. Controls on `e9da6d382`: a no-op in `melt_aggregates` moves
211 / 508 / 0 / 1, including all 9 `consumption` tables and the 23 wired
`consumption` wave-tables; a no-op in each of `_select` and `_native` moves
0 / 0 / 0 / 0.

**The served table, all nine countries** (`coverage.py`, root
`agwc-r2m-final`, compared with round 1's `agwc-fin` at `04bb4dcfb` by
`cmp_cov.py`): every country's record is identical, the per-wave counts, the
join to `sample()`, the harmonised report and the per-wave sum of the
harmonised totals included.

| | round 1 (`04bb4dcfb`) | round 2 (`e9da6d382`) |
|---|---|---|
| households / rows | 112,149 / 336,447 | 112,149 / 336,447 |
| of which EHCVM | 109,424 / 328,272 | 109,424 / 328,272 |
| unmatched to `sample()`, rows with `v` NA | 0, 0 | 0, 0 |
| harmonised, served of households | 110,792 of 112,149 | 110,792 of 112,149 |

So moving the hook changed no served value, and neither did the single
rank (no stage-1 household has two eligible totals).

**Other tables.** Togo, every table, cold, `568143654` against
`e9da6d382`: 22 of 22 equal; `consumption` is new. Cote d'Ivoire, every
table, the same comparison: 21 of 21 equal (every wave, the five unwired
ones included); `consumption` is new. Neither side failed on any table.

**The other six EHCVM countries, every table** (`r2n`, 2026-12-22): each
built cold in its own private root, once at `development` `568143654` and
once at `db5fdbff3`, compared by `cmp_tables.py`:

| country | other tables frame-equal | same error both sides | `consumption` (head only) |
|---|---|---|---|
| Benin | 22 of 22 | 0 | 48,132 rows |
| Burkina_Faso | 24 of 24 | 0 | 52,239 rows |
| Guinea-Bissau | 22 of 22 | 0 | 32,106 rows |
| Mali | 23 of 23 | 0 | 38,235 rows |
| Niger | 24 of 24 | 0 | 37,938 rows |
| Senegal | 22 of 22 | 0 | 42,828 rows |

137 of 137, and each `consumption` has round 1's row count. With Togo and
Cote d'Ivoire (on the merge, below): 180 of 180 across the eight EHCVM
countries. `db5fdbff3` differs from the merge in comments and a data-free
test; later commits change tests, docs and the ledger only.

**EthiopiaRHS keyed equality** (`ethiopiarhs.py` changed in round 2): the
head frame, pivoted back to the old wide columns and keyed on `(t, i, v)`,
equals the base build's table exactly, 2,725 households x 6 columns
(`erh_keyed.py compare`).

**Tests on `e9da6d382`.**
- `tests/test_consumption.py`, `tests/test_consumption_data.py`,
  `tests/test_feature_attrs_carriers.py`, `tests/test_derivations.py`,
  `tests/test_schema_consistency.py`, with credentials, cold root,
  `-n 2 --dist=loadfile`: **502 passed**, 0 failed, 0 skipped (18 m 46 s).
- The unit tier: all of `tests/`, as the CI `unit-tests` job runs it
  (credentials hidden: `LSMS_SKIP_AUTH=1`, no S3 credentials file, an empty
  config dir; `conftest.aws_creds_available()` False). Started on
  `e9da6d382` (`-n 3`) and cancelled at 59% when CI's three failures
  arrived; it had shown 2 F and 10 E, none identified, part of it while the
  node's `/local` was full (below). Not cited. Run again at the head: see
  "Tests at the head", below.
- Vocabulary and coverage-matrix suites (`test_feature_vocabulary.py`,
  `test_coverage_matrix.py`, `test_nonfood_expenditures_schema.py`), with
  credentials: 115 passed, 1 skipped.
- `make docs-check`'s two halves: `tests/test_api_discoverability.py`, 6
  passed; `mkdocs build --strict`, clean (the node's venv has no `mkdocs`, so
  the `docs` group, `mkdocs-material` and `mkdocstrings[python]`, was
  installed into a temporary directory for this one build).
- Before the merge, on the tree committed as `660509907`: the data-free
  tests and carriers, 105 passed; **33 of 33 data-free mutants killed**
  (round 1's 18, and 15 new: the two rank orders, the reviewer's two price
  mutants and the other two non-nominal values, the flag reset, both
  inputs filters, three evidence mutants, `Prices` required again, the hook
  back in a country module, the hook missing from a wired wave); the F1
  stamp test passed in 43 s, and failed on the mutant without the reset
  (the Niger `sample` parquets of both tiers lose their
  `lsms_missing_code_audit`, with the same `lsms_cache_hash`).
- Round 1's five data mutants, rerun on `db5fdbff3` (F5 a rewrote the
  code the first targets, and F4 moved what the hook ones exercise):
  4 of 5 killed (`inputs-wrong-component`, `serve-hook-removed`,
  `erhs-rconspc-nominal`, `ehcvm-dali-as-dtot`). `erhs-keep-out-of-round`
  survives, as it did in round 1, and is equivalent on the served values
  for the reason given under "Tests and mutants" (the melt keeps only rows
  with a `Consumption`, and an out-of-round household is NA in every
  series). `tests/test_consumption.py` on `db5fdbff3`: 67 passed.

### CI's three failures, and why the earlier runs missed them

CI on `d359bd74c` (round 1's head) failed the same three tests in
`unit-tests`, `pr-data-validation` (25,006 passed, 3 failed) and
`docs-check` (findings CI 1-3 above). None of this lane's earlier runs was
the whole tier: round 1's 861 were the eight files touched plus three
`rg` selected, and round 2's suites were the five named files. The gh1136
and gh1500 tests are in neither selection. `test_api_discoverability`
already passed at the round-2 merge (6 passed above), because the guide
names `harmonised=`; the kwarg row is added anyway.

A fourth pin, which CI could not see: `test_gh1500_senegal_missing_food_unit::
test_all_other_mapping_symbols_and_imports_keep_the_base_source` pins
Senegal 2018-19's `mapping.py` (all but the `food_acquired` hook), and the
F4 hook import is new since CI's run. It failed when the gh1500 file ran at
`9f7f5112c` (1 failed, 63 passed); the protected text differs from
`development`'s by the three import lines only, and the pin is renewed in
`289463e6e` the same way.

A search for other whole-file pins: the sha256, md5 and sha1 of the
`568143654` version of every file this lane changes, and each file's git
blob id and CR-stripped md5, searched across `tests/`, `lsms_library/`,
`bench/`, `scripts/` and `.coder/`: no hit (the four Senegal pins had
already been renewed). Partial-text pins like the fourth cannot be found
that way; the unit tier at the head is the net for them.

### Tests at the head

- **CI on `e38379295`** (pushed to GitHub by the coordinator; read
  2026-12-22 about 10:25): `unit-tests` and `docs-check` passed,
  `windows-smoke` passed, `pr-data-validation` still running. `e38379295`
  contains `289463e6e`.

- `make docs-check` at `9f7f5112c` (`289463e6e` changes one test file
  only): its pytest half, 7 passed (`test_api_discoverability.py` and
  `test_gh1455_no_cache_reducer.py::test_documented_hashless_cache_reads`,
  `LSMS_SKIP_AUTH=1`); `mkdocs build --strict`, clean, with the `docs`
  group installed into a temporary directory as before.
- The three CI files (gh1500, gh1136, `test_api_discoverability`) at
  `9f7f5112c`: 63 passed, 1 failed, the fourth pin above; at `289463e6e`:
  64 passed, 0 failed.
- The unit tier, all of `tests/`, CI's environment as above, `-n 4
  --dist=loadfile --timeout=600`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, at
  `9f7f5112c`: **21,270 passed, 6,673 skipped, 4 xfailed, 1 failed**
  (2 h 06 m; no `blas_thread_init` or lost worker). The one failure is
  the fourth pin above, renewed in `289463e6e`, where the gh1500 file
  passes (previous bullet). CI's other two tests pass, and so does every
  test touching the 15 wired waves' `mapping.py` that runs without
  credentials. The 6,673 skips are mostly tests that need credentials or
  data (not counted by reason); at the head those run only in CI's
  `pr-data-validation` (the five-file suite above ran with credentials, on
  the merge). The tier was not rerun whole after
  `289463e6e`. Since `9f7f5112c` the branch changes one test file
  (`289463e6e`) and this ledger, and no library or
  config file. The coordinator pushed `e38379295` to GitHub for CI.

**Node disk.** On 2026-12-22 about 07:55 the node's `/local` (901 GB,
shared with other agents) was full, and every step of the first
follow-up queue died at `git clone` ("No space left on device"). This lane
removed its own finished step clones and data roots there (all `agwc-*`
except the running unit tier; outputs on scratch are kept), after which
87 GB were free, and the later steps delete their data roots when they
end. At the end of round 2 (about 10:30) it removed every remaining
`agwc-*` clone and data root there, with no `agwc` step running.

### Residuals and questions after round 2

1. **S1 (d), open.** No held document states the price basis of EHCVM
   `dtot` (the coordinator's 2026-12-22 reading). `Prices` stays NA.
2. **The `Basis` of EthiopiaRHS `food6` / `food7` rests on an inequality
   only.** Necessary, not sufficient; no exact identity exists in either
   file. It is labelled `inequality`, not passed off as S5 evidence. A
   question for the maintainer: is an inequality enough to serve `Basis`
   `household`? The alternative, `Basis` NA, would put a NaN on an index
   level, which Site I reports on every read.
3. **Stage-2 prerequisite: rule 1's count must survive the build.** The
   repeat warning fires when the table is built and is not stamped, so a
   warm read is silent. No stage-1 file has a repeat. A stage-2 file that
   has one needs a stamp-and-replay like the grain audit's before it is
   wired.
4. **Rule 3, half reported, by choice.** A `sample()` household with no
   aggregate is reported by no call (0 such households in stage 1).
5. **A framework hazard beyond this lane.** `derivations.call_inputs` runs
   every inputs callable inside `missing_codes.native()`. Any callable that
   reaches the Country API (and so may build and cache a table) writes
   undecoded parquets under a valid hash, as this lane's did. This lane
   resets the flag in its own callables. Others reach the Country API too
   (`lsms_library/ehcvm.py`, two `Country(...)[wave]` calls; Nigeria
   2010-11 `mapping.py`); whether they write a cache was not measured. A
   framework guard would refuse or bypass cache writes while the flag is
   set.
6. **Pre-EHCVM aggregate files are not wired** (Mali 2014-15 EACI, and the
   other countries' earlier waves); stage 2 or later.
7. **Carrier conflicts.** `agw-participation-note` (GitHub, `afeef9060`,
   GH #2211) conflicts with this lane in three files, the third being the
   gh1136 test's `NOT_CARRIED`, which both add to; two mirror-only
   branches conflict in two. Keep both entries in each (Merge note).
8. **`development` moved to `98a72e59d`** (#2244, #2235) after the ordered
   merge; merge-tree is clean, not merged, not tested here.

## PR body and issue comments (drafts, NOT posted)

### PR body

**Title:** consumption: the producers' household consumption aggregates, served long (stage 1: EHCVM, EthiopiaRHS)

Part of #2212 (stage 1 of 2). It implements the #2166 reader rules for the
files wired here. It follows the maintainer's rulings S1-S6 of
2026-12-21.

## Round 2 (review `083c702c`)

New commits on the branch, then a merge of GitHub `development`
`568143654`; no rebase.

| finding | fix | evidence |
|---|---|---|
| F1: inputs-first on a cold root cached undecoded `sample` / `consumption` under a valid hash | `consumption._native` turns decoding back on for its own Country call | a cold two-root test (Niger: inputs first vs read first) compares every parquet's hash and missing-code audit; it fails on the mutant without the reset |
| F2: rung and price minima ranked apart | one rank, `2 * rung + unstated` | the reviewer's two cases are tests |
| F3: ineligible case tested for `real` only | every non-`nominal` value of `PRICES`, both Bases | the reviewer's two mutants, and the other two, killed |
| F4: hook import re-warmed every wave of each EHCVM country | the import is in the 15 wired waves' `mapping.py`; the 8 country modules are byte-identical to base; EthiopiaRHS unchanged (no `mapping.py`, spec in its module) | wave-tables moved 746 -> 518 of 2,370 (Cote d'Ivoire 132 -> 27); `framework_imports_fingerprint` 9 -> 1 of 38; controls below |
| F5 a: annualised inputs returned every candidate | the inputs callables return the rows `harmonise` chose under that key | EthiopiaRHS: 1,368 `cons6` rows, not 2,736 |
| F5 b: rule 1's count does not survive the build | stated as a stage-2 prerequisite | "Not in this PR" |
| F5 c: rule 3 | stated: no call reports a `sample()` household with no aggregate | docstring, guide, CONTENTS |
| F5 d: S5 evidence | `cons7` `Basis` (an exact identity); `food6` / `food7` labelled `inequality`; a test requires evidence for each stated convention | three evidence mutants killed |
| F5 e: conventions `required` canonically | `optional` | a mutant restoring `required` killed |
| F5 f: no guide | `docs/guide/consumption.md`, in the nav | |
| F5 g: stale merge note | refreshed against GitHub | "Merge note" |
| CI on `d359bd74c`: `test_dispatcher_kwargs_are_discoverable` ("Undocumented data-method kwarg(s): harmonised") | `harmonised=` is a row of the generated kwarg table (generator and page), linking the new guide, which already documents it | the test and `gen_data_method_docs.py --check` pass at the head |
| CI: `test_two_waves_carry_what_the_roster_carries` (`consumption_harmonised` on neither side) | listed in `NOT_CARRIED`: the report is written only on `consumption(harmonised=True)`, and the roster is never harmonised | the test passes at the head |
| CI: `test_live_yaml_and_2021_binding_remain_source_exact` (Senegal 2018-19 `data_info.yml`) | the test pins four Senegal files whole to guard the `food_acquired` `u` path (GH #1500); this lane adds a block or an import to each (both waves' `data_info.yml`, 2021-22 `mapping.py`, `data_scheme.yml`). Each pin is renewed as the test's earlier renewals were, with a dated comment naming the addition and that no guarded line changed | the test's `food_acquired` assertions are unchanged and pass |

No served value changed: on the merge, all nine countries' served
`consumption` records (counts, joins, harmonised report, per-wave totals)
equal round 1's, and the other 180 tables of the eight EHCVM countries
equal `development`'s (Togo and Cote d'Ivoire on the merge, the other six
at `db5fdbff3`). S1 (d) is
still open: the coordinator's reading of the Burkina Faso report and the
BID is recorded in the evidence, the CONTENTS entries and the guide.

## What this adds

- **A new table, `consumption`.** It serves each survey producer's own
  household consumption aggregate, read from the producer's file and
  served long. The index is `(t, v, i, Component, Basis, Variable)`, one row
  per household and producer series. `Variable` is the producer's own name
  for the series, so a nominal total and a deflated total are both served.
  The producer's conventions are columns:
  - `Period` (`day` / `week` / `month` / `year`);
  - `Prices` (`nominal`, `spatially adjusted`, `temporally adjusted`,
    `spatially and temporally adjusted`, `real`);
  - `PriceBase`;
  - `HouseholdSize`.

  A convention the producer does not state is NA. `Currency` (ISO 4217) is
  added at read time. The table is not monetary, so `numeraire=` / `currency=`
  do not rescale it.
- **A user guide**, `docs/guide/consumption.md`.
- **Stage 1 wires 16 files and migrates one table.** The files are all 16
  held EHCVM `ehcvm_welfare` files: Benin, Burkina Faso, Cote d'Ivoire,
  Guinea-Bissau, Mali, Niger, Senegal, Togo; 2018-19 (Togo 2018) and
  2021-22. Cote d'Ivoire has only 2021-22. They serve `dtot` / `dali` /
  `dnal`: annual, household, `Prices` NA, `pcexp` omitted (S2 a). The
  migration is EthiopiaRHS's existing wide `consumption` table: no value
  changes, and the "total real consumption" label was wrong (S5).
- **`consumption(harmonised=True)`.** It returns one annual household total
  in local currency per household, from the producer's own total.
  - Rung order: household before per capita. The first rung with an
    eligible row wins, and within it a stated `nominal` row is preferred
    to an unstated one.
  - A deflated total is never used.
  - A total with no stated price basis is used, and keeps `Prices` NA
    (S1 b).
  - Three registered derivations: `::consumption::harmonised-total` on every
    row, plus `::consumption::annualised` and
    `::consumption::per-capita-to-household` where they apply.
  - A per-wave report of who was not served, and why, is in
    `attrs['consumption_harmonised']`. `Feature` carries it.
- **The #2166 reader rules.**
  1. An exact repeated source row is dropped and counted.
  2. Two different rows on one household key are refused
     (`ConsumptionKeyError`).
  3. An aggregate whose household `sample()` lacks is served with `v` NA
     and reported (Site I). A `sample()` household with no aggregate is
     reported by no call; the CONTENTS entries count them (0 everywhere).
  4. A many-to-many join to `sample()` is refused (`ConsumptionJoinError`).

  Every error subclasses `Exception` directly, so a refusal is never read as
  a failed build (#1546).

## Measured (cold, private data roots)

All builds are cold, in private data roots. Round 1 measured at
`04bb4dcfb`. Round 2 re-measured the join, the EHCVM and EthiopiaRHS
counts, `harmonised=True` and `Feature` on the merge `e9da6d382`, each
unchanged, and re-checked every other table of the eight EHCVM countries
against `development` (180 of 180 equal; Togo and Cote d'Ivoire on the
merge, the other six at `db5fdbff3`). EthiopiaRHS's other tables were not
rebuilt in round 2:
- **Join to `sample()`.** 17 of 17 wired waves join one-to-one: 0
  households are unmatched on either side, and 0 rows have `v` NA.
- **EHCVM.** 109,424 households and 328,272 rows, the same households as
  the 16 files hold. The served `dtot = dali + dnal` holds to 6e-8
  relative.
- **EthiopiaRHS.** 8,175 rows for the same 1,368 and 1,357 households.
  Keyed on `(t, i, v)` and pivoted back to the old wide columns, they
  equal the base build's table exactly (2,725 households x 6 columns).
- **`harmonised=True`.** 110,792 of 112,149 households are served. The
  other 1,357 are EthiopiaRHS 2009, `period_not_stated`.
- **`Feature('consumption')`.** It assembles all nine countries, native
  and harmonised, keeps `Prices` / `PriceBase` (NA where unstated), and
  round-trips through parquet.
- **Other tables.** Every other table of the nine countries, built cold, is
  frame-equal to base: 196 of 196 across the nine countries, none failing on either side (round 1, with the hook in the country modules). Round 2, with the hook in the waves' `mapping.py`, every EHCVM country again, cold, `development` `568143654` against the head (`db5fdbff3` for six, the merge for Togo and Cote d'Ivoire): 180 of 180 frame-equal, none failing on either side, and each `consumption` table the size round 1 measured. EthiopiaRHS's other tables were not rebuilt in round 2 (its module changed in evidence text only; its `consumption` was checked keyed, below). The per-country table is in the ledger.

Per-wave counts are in the ledger and in each country's CONTENTS entry.

Tests on the merge `e9da6d382` (round 2):
- The consumption, carriers, derivations and schema suites
  (`tests/test_consumption.py`, `tests/test_consumption_data.py`,
  `tests/test_feature_attrs_carriers.py`, `tests/test_derivations.py`,
  `tests/test_schema_consistency.py`), with credentials, cold: 502 passed,
  0 failed.
- The unit tier, all of `tests/` as the CI `unit-tests` job runs it
  (credentials hidden), at `9f7f5112c`: 21,270 passed, 6,673 skipped,
  4 xfailed, 1 failed. The failure is the fourth Senegal pin below,
  renewed in `289463e6e`, where its file passes. CI on `e38379295`
  (which contains it): `unit-tests` and `docs-check` passed;
  `pr-data-validation` was still running when this was written.
- Vocabulary and coverage matrix: 115 passed, 1 skipped.
  `make docs-check` at `9f7f5112c`: 7 passed, and `mkdocs build --strict`
  clean.
- CI's three tests pass at the head. A fourth Senegal pin CI could not
  see (2018-19 `mapping.py`, where the hook import now sits) is renewed
  too. Round 1's runs were file selections, not the tier, which is why they
  missed these.
- Mutants: 33 of 33 data-free mutants killed (round 1's 18, and 15 for
  round 2); round 1's five data mutants, rerun on the head: 4 of 5 killed, the fifth the equivalent mutant round 1 reported.
  `tests/test_consumption.py` is data-free; `tests/test_consumption_data.py`
  is `requires_s3`.

Round 1's runs (861 passed, 2 skipped, 1 xfailed at `895757a38`; 22 of 24
mutants killed, one survivor a dead guard since removed and one equivalent)
are in the ledger.

## Cache cost

Measured by a stash-probe (`hashprobe.py`):

| | round 1, base -> `04bb4dcfb` | round 2, base -> `546a69756` | round 2, `development` `568143654` -> head |
|---|---|---|---|
| `_table_cache_hash` | 211 of 567 | 211 of 567 | 211 of 567 |
| `Wave._input_hash` | 746 of 2,370 | 518 of 2,370 | 518 of 2,370 |
| `build_transforms_fingerprint` | 0 of 45 | 0 of 45 | 0 of 45 |
| `framework_imports_fingerprint` | 9 of 38 | 1 of 38 | 1 of 38 |

- **What moves.** Every country-level table of the nine countries (a
  country table folds every wave), and, at the wave level: every table of
  each wired EHCVM wave, every table of every EthiopiaRHS wave, and the new
  `consumption` wave-table of each unwired EHCVM wave. Cote d'Ivoire: 27 of
  132 wave-tables. Nothing outside the nine countries moves.
- **Why.** The EHCVM hook (`ehcvm_welfare`, which calls `melt_aggregates`)
  is imported by each wired wave's `mapping.py`, so only those waves fold
  it (round 2, review finding 4). EthiopiaRHS's waves have no `mapping.py`
  and its spec lives in its country module, so all its hashes fold it.
- **Controls, on the head.** A no-op in `melt_aggregates` moves
  211 tables, 508 wave-tables and 1 `framework_imports_fingerprint`
  (all 9 `consumption` tables and the 23 wired `consumption` wave-tables). A no-op in the read-time `_select` and `_native` moves
  nothing (0 of 567, 0 of 2,370, 0 of 45, 0 of 38). So an edit to the read half (`serve`, `harmonise`, the inputs
  callables) costs no cache; an edit to the melt re-warms the wired waves,
  EthiopiaRHS and the nine countries' country-level tables.

## Coverage matrix

`consumption` joins the `Feature Vocabulary`, because
`test_feature_vocabulary` requires it of any feature three or more
countries declare. Each of the other countries then grades `undeclared`
for it, about 29 cells, which moves every country's denominator.
`.coder/coverage/latest.csv` was not refreshed; `make matrix` was not run.

## Not in this PR

- Stage 2: Ethiopia ESS, Malawi, Nigeria, Tanzania, Uganda. Their
  inventory is in the ledger.
- The EHCVM price basis, ruling S1 (d), still open. The files cannot
  settle whether `dtot` carries the temporal deflator. On 2026-12-22 the
  coordinator read the Burkina Faso *rapport général* (171 pages) and the
  Basic Information Document: neither states it, and the BID says only that
  the file includes "a spatial deflator, and a temporal deflator". The
  Senegal, Mali and Niger catalog pages list no methodology note. `Prices`
  stays NA; only the EHCVM aggregate methodology note would settle it.
- Rule 1's repeat count is a build-time warning and is not stamped into the
  cache, so a warm read does not repeat it. No wired file has a repeat. A
  stage-2 file that has one needs the count to survive the build (a stamp,
  as the grain audit does) before it is wired.

## Merge note

Merged with GitHub `development` at `568143654` (no conflicts). Since
then `development` has moved to `98a72e59d` (PR #2244 `ethiopia-followup`,
then PR #2235 `agw-framework-small`). `git merge-tree --write-tree` of this
head with it is clean; the files both sides change are
`lsms_library/country.py`, `lsms_library/data_info.yml` and the Mali and
Guinea-Bissau `CONTENTS.org`. Not merged here, and nothing was run on that
combination. `git merge-tree` of the head against every `sweep/*` branch
on GitHub (2026-12-22, about 10:20):

| branch | head | files shared with this lane | conflicts |
|---|---|---|---|
| `agw-ehcvm-malawi` | `17fc3692f` | 9 | none |
| `agw-participation-note` | `afeef9060` | 11 | **3**: `lsms_library/feature.py`, `tests/test_feature_attrs_carriers.py`, `tests/test_gh1136_roster_derived_attrs.py` |
| `agw-uganda` | `e2eea5d07` | 1 | none |
| `crop-disposition` | `6b8caa711` | 9 | none |
| `crop-kg` | `8d40ea702` | 8 | none |
| `framework-small-fu` | `1c0216013` | 4 | none |
| `missing-code-decisions` | `b143e16f0` | 11 | none |
| `tanzania-nps-plots` | `dfcf0b048` | 1 | none |

- **`agw-participation-note` (GH #2211) adds the `farm_participation`
  carrier.** It appends to the end of `feature._ATTRS_CARRIERS`, extends
  the literals in `tests/test_feature_attrs_carriers.py`, and lists its key
  in the gh1136 test's `NOT_CARRIED`, all at the anchors this lane uses
  (the third file conflicts because of this lane's `NOT_CARRIED` entry for
  CI 2). Resolution: **keep both entries in all three files.** This lane
  looks its carrier up by name, so `consumption_harmonised` and
  `farm_participation` can go in either order; the registry tests' list
  literals and index assertions must then follow the order chosen.
- **#2235 adds no carrier.** Its diff does not touch `feature.py`; the
  round-1 note was wrong to list it, and the review was right. It is now
  merged into `development`, as is `ethiopia-followup` (#2244); both are
  dropped from the table.
- Two branches carrying a carrier remain on the shared mirror only, not
  on GitHub: `sweep/framework-20261220` (`e87340a2c`, `valuation`) and
  `sweep/framework-small-20261221` (`ce831b4be`, `labels_collisions`).
  Each conflicts with this lane in `feature.py` and
  `tests/test_feature_attrs_carriers.py`, resolved the same way.

Ledger: `.coder/ledger/sweep-agw-consumption-20261221.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft comment for #2212 (do not close: stage 2 remains)

Stage 1 is on `sweep/agw-consumption-20261221` and follows the 2026-12-21
rulings S1-S6. `consumption` now serves the producer's aggregates long:
the 16 EHCVM `ehcvm_welfare` files and EthiopiaRHS. EthiopiaRHS's values
are unchanged, and its `cons` is now labelled nominal, which it is.
`consumption(harmonised=True)` serves one annual household total in local
currency. It serves 110,792 of 112,149 households. The other 1,357 are EthiopiaRHS 2009, which states no recall period. Every wired wave joins one-to-one to `sample()`. Stage 2 (Ethiopia ESS, Malawi, Nigeria W1-W5,
Tanzania, Uganda) is inventoried in the ledger and not built. S4 is
recorded for it: Nigeria W1-W3 visits are separate `t`, and W1-W2 `totcons`
is per capita. The EHCVM price basis remains open, ruling S1 (d): the
Burkina Faso *rapport général* and the Basic Information Document, read on
2026-12-22, do not state it.

### Draft comment for #2166 (recommend keeping open until stage 2)

Rules 1, 2 and 4 are implemented, and rule 3 is measured, in
`lsms_library/consumption.py`. Each has a mutant-killing test. On the 18
files wired in stage 1 (16 EHCVM, 2 EthiopiaRHS):
- rule 1 drops nothing (no exact repeats);
- rule 2 refuses nothing (no duplicate household keys);
- rule 4 does not fire.
Rule 3: 0 households are unmatched against `sample()` in any of the 17 wired waves. Half of it is reported at read time: an aggregate with no `sample()` household is served with `v` NA, which Site I reports. The other half, a `sample()` household with no aggregate, is reported by no call; the CONTENTS entries count it. Rule 1's count is a build-time warning that the cache does not keep, so a stage-2 file with repeats needs the count stamped before it is wired. Stage 2's files are where these rules have work to do. The
Malawi IHS4 and Nigeria visit files are listed in the ledger's inventory.
I suggest closing this issue when stage 2 lands.

# Stage 2 as built (2026-12-24)

Lane `sweep/consumption-stage2-20261224`, base `b6fdf86d2`.  `gitnexus` was not
available; call sites were swept with `rg`.

**Reused, unchanged:** the index, the columns, `melt_aggregates`, `harmonise`, the
three framework registry entries, `Country._serve_consumption`.  **Changed in
`consumption.py`:** `COMPONENTS` gains `food away from home`, `education`,
`utilities`, `rent`, `durables`; `melt_aggregates` always writes `HouseholdSize`
(Malawi 2010-11 has none).  **No new basis, period or price word.**

Per wave: a `consumption:` block in `data_info.yml`, a `consumption` hook in the
wave's `mapping.py` (Tanzania 2008-15: a script, because two files make one wave),
and `_CONSUMPTION` / `_CONSUMPTION_EVIDENCE`.  Which series, scales and counts:
each country's `CONTENTS.org` entry of 2026-12-24.

## Settled by the data, against or without a label

| claim | check |
|---|---|
| Malawi 2016-17 `rexpagg` is the household's (label: per capita) | `rexpagg = rexpaggpc x hhsize`; `poor` is `rexpaggpc` below the line |
| Uganda 2019-20 `nrrexp30` carries a regional food index (label: nominal) | food part over reported food peaks at one ratio in each of 8 region by urban/rural groups; 57% of 633 households without own produce within 0.1% of it, none within 0.1% of 1 |
| Nigeria W1-W3 `totcons` is per person and yearly | kerosene and firewood columns x `hhsize` = 30-day spending x 365/30 for 98-100% of households, six files |
| Ethiopia's year is 52 weeks | the most common ratio of `food_cons_ann` to 7-day purchases is exactly 52 |
| Tanzania: Extended and 2019-20 `expm` leave out clothing, rent, durables | the other ten columns add up to `expm` exactly |
| Ethiopia 2018-19 leaves out house rent | regression coefficient of the reported rent 0.035, other items 0.8 to 2.0 |

## Design points

- **Rent and durables are components, not columns.**  The index has the level for
  it, and the names suit the EHCVM producers' "Loyer impute" and "Valeur usage BD".
- **Stage 1 already mixed definitions** (EHCVM `dtot` includes imputed rent and the
  use value of durables; EthiopiaRHS 2004 does not), so the harmonised total does
  not claim one.  The guide states the definition per country and wave.  New here:
  Tanzania 2014-15 has both within one wave, by sample.
- **#2166's repeat count is a registry entry**, `Uganda::consumption::exact-repeat-dropped`
  (`rows: 0`, the deletion convention), not a new parquet stamp: every read lists
  it and `derivation_inputs` returns the line.  A test ties it to the build's count.
- **Considered, not done:** undoing Uganda's or Malawi 2004-05's deflator; filling
  Malawi 2010-11's size from the roster; one definition for Tanzania 2014-15 by
  subtracting rent, durables and clothing (our construction, not the producer's).

## Measured (cold unless said)

- Other tables of the five countries, base `b6fdf86d2` against the branch: 28, 27, 24,
  26 and 31 (Ethiopia, Malawi, Nigeria, Tanzania, Uganda) equal, order included.
- `consumption`: Ethiopia 136,583 rows, Malawi 212,575, Nigeria 42,946, Tanzania 53,337,
  Uganda 18,573.  Harmonised: 25,349, 48,654, 33,255, 10,233, 0.
- Cold, warm, per wave, and `LSMS_BUILD_BACKEND=make` (empty and filled root): equal.
  Under make, a Tanzania round without an aggregate used to return the whole table;
  fixed with `Logical Table Waves`.
- `sample()` holds every household served.  58 households of Tanzania 2014-15 have `v` NA,
  as in `sample()`.
- Hashes: 357 of 582 tables and 1,307 of 2,452 waves moved (5 and 35 keys are new), 0 of 51 `build_transforms_fingerprint`,
  1 of 38 `framework_imports_fingerprint` (EthiopiaRHS).  The component names alone: 216,
  518, 0, 1.
- Mutants: 9; 8 caught at once, the ninth (`durables` dropped from the component list)
  after a check was added to `test_stage2_totals_conventions`.

## Stage 2 release review, 2026-12-25

The independent review compared the 25 input files against the five added
countries at `b5a25be42`. All 464,014 native amounts agreed. All 117,491
harmonised amounts agreed within relative tolerance 1e-14. These are
household-series rows and household-visit estimates respectively. The
country notes separate the file counts from households in `sample()`.

- **S4 and S5.** Keep Nigeria W1–W3 annual amounts by visit and the
  planned omission of Uganda from the harmonised total. The item sum in
  Nigeria is exact. Its units are supported separately by a cross-file
  check conditional on positive reports for kerosene and firewood.
  The Uganda 2019–20 interpretation also relies on multiple files. The
  producer's [label](https://microdata.worldbank.org/index.php/catalog/3902/data-dictionary/F114)
  says nominal. The eight region and residence modes range from 0.8580
  to 1.1082. Of 633 households reporting zero value for own-produced food,
  362 match their group's mode within 0.1% and 544 within 5%. The latter
  figure falls to 1,409 of 3,053 among all positive totals and food amounts.
  This suggests spatial adjustment. The exact formula is unknown. The
  `regional-price-fit` and `annualisation-check` records are confined to
  these fields. Neither qualifies as an exact `derived-from-data` identity.
  If the price code were missing, S1(b) would admit all 3,074 Ugandan
  2019–20 totals. The native call keeps the twelve reported zero amounts.
- **GH #2166.** One 2013–14 line repeats on all 26 source fields. The
  Uganda hook measures the number of repeated keys only after the melt
  has rejected disagreements in the projected fields. A wave-wide
  `WaveRepeatsDropped` count passes through both parquet tiers. The
  country method consumes it after wave selection and before
  harmonisation and reports `dropped_rows` alongside `rows` in the
  derivation record. This follows the existing zero-survivor convention.
  A second interpreter with access to survey files blocked returned
  1, 0 and 1 for all waves, 2019–20 alone and 2013–14 alone on both
  calls. The 23 cover households in 2019–20 without aggregate records
  still have no established explanation.
- **Coverage and evidence.** The reader tests now independently require
  the selected components and detect overlapping evidence for a field.
  The twelve Malawi 2024–25 groups disagree with the total by over 0.01%
  in 405 cases. The food amount has its own deflator identity. All 815
  panel refresh interviews have a total. The gap of 2,334 is 1,948
  retained panel households and 386 other cross-sectional households.
