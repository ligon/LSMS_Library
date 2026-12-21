# Prior-Art Ledger — AgWelfare consumption aggregates (issue 2212, with 2166)

Lane: `sweep/agw-consumption-20261221`, base `8034b77db`.  Owner: Sue (AgW
consumption owner).

**Search tier used:** ripgrep + git floor.  The `gitnexus` MCP server failed to
connect in this session (CONNECTION_CLOSED); per CLAUDE.md the substitutes are
`rg` call-site sweeps and `git diff --stat`, and this ledger says so.

**Status (2026-12-21): STOPPED at the design, before any code.**  The design
below is settled where the ruling settles it.  §6 lists six questions
(S1-S6) the ruling does not settle; three of them (S1, S3, S6) change what
stage 1 builds or registers, and S5 blocks the EthiopiaRHS migration, so per
the brief nothing is built until they are answered.  All
measurements quoted here are cold reads through `get_dataframe` in a private
data root (`/local/job43595150/data/agwc-inv1`, node n0228, commit `8034b77db`);
scripts in `/global/scratch/users/ligon/tmp/sue-compute/scripts-agwcons/`,
logs in `.../out/agwc-logs/` (`inv1b.log`, `inv2.log`, `inv2b.log`,
`docs2.log`, and the `pcexp` sweep run as step `agwc-pcx`).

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

Read only in part, and to be read in full before the build:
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
### Phase 3 -- verification

Not reached: nothing was built.
