# Prior-Art Ledger — sweep-framework-small-20261221 (#2016, #2031, #2184, #1964, #1085, #1064, #2093)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` (= `AGENTS.md`),
> `lsms_library/data_info.yml` and the touched countries' `_/CONTENTS.org`.
> Branch `sweep/framework-small-20261221`, base GitHub development
> `5b50bfdea`. Owner: Sue (framework-small owner). Measurements ran on Slurm
> job 43588411 (n0226.savio3, shared with the agwu/agwp lanes), each step in
> its own clone and PRIVATE data root (`/local/job43588411/data/<step>`);
> scripts are in `/global/scratch/users/ligon/tmp/sue-compute/scripts-fws/`,
> outputs in `.../out/fws-*`. Nothing was pushed or written to GitHub.

> **Two PRs, one ledger.** PR A (#2235: #2016, #2031, #2184) is the branch
> `sweep/agw-framework-small-20261221`; PR B (#1964, #1085, #1064, #2093) is
> stacked on it as `sweep/framework-small-20261221`. This file is committed
> on PR A's branch for the round-2 review (finding 6) and merged into PR B, so
> it describes both. The #1964, #1085, #1064 and #2093 sections, the PR B
> body and the appendix are PR B's and name commits that are not on PR A's
> branch. PR A's round 2 is §7, and its PR body is "Draft PR body A" in §6.

**Search tier used:** ripgrep + git floor. The GitNexus MCP server failed to
connect in this session, so the substitutes named in `CLAUDE.md` were used:
`rg` sweeps of each edited symbol, `git diff --stat`, hash probes and the
test suite.

## §1 Task, restated

Seven items, in the brief's priority order (the first three are for
AgWelfare):

1. **#2016.** `ll.Metrology.capeau_dercon` trained and validated on purchased
   rows whose amount was estimated from OTHER households. By ruling
   (2026-12-21) the #2147 purchase-gap donor rule governs its default
   evidence too: a purchase whose `Derivation` key is in
   `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` neither trains the fit nor
   gets a validation ratio; `eligible=` overrides; the manifest counts.
2. **#2031.** Three cold/warm dtype splits, typed at the source by ruling:
   (i) `household_roster.MonthsSpent` declared canonical `float`,
   `optional: true`; (ii) Malawi's nine Module H native answers that are
   text in two waves and numbers in two served in one form by the producer;
   (iii) the `interview_date` `visit` level cast losslessly to `int64` in
   `_finalize_result`.
3. **#2184** (added by the coordinator). Nigeria serves the
   `people_last7days` work flags as float 0/1 and every other country as
   Boolean, so `Feature('people_last7days')()` held an object column that
   Arrow refuses. Typed canonically.
4. **#1964.** `labels=` on `crop_production` / `plot_inputs` was ignored
   because those tables spell `j` as `crop` (`Index Info > level_aliases`).
   By ruling: relabel the alias through `_relabel_j`'s existing contract;
   Contract B for a country without the column.
5. **#1085.** `ll.countries()` listed an entry symlinked out of
   `countries_root()` that `Country()` then refused as path traversal. By
   ruling (a): omit it, with one predicate shared with `Country()`.
6. **#1064.** `permissions()` counted the in-tree `countries/.dvc/s3_creds`
   as S3 read access, a file no read opens. By ruling: drop that READER rung;
   keep the in-tree WRITER rungs as the acquisition exception.
7. **#2093.** `ll.coverage()` raised `FileNotFoundError` from a wheel. By
   ruling: ship a versioned snapshot as wheel package data.

## §2 Existing machinery (this task's area)

| symbol | path (base) | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `transformations._purchase_gap_donors`, `PURCHASE_GAP_NON_DONOR_CLASSES` | `transformations.py` | the #2147 donor rule: registry classes, multi-key rows, empty-country keys | `test_gh2147_*` | reuse, called not copied (#2016) |
| `metrology._fit_food.fit_food` | `metrology/_fit_food.py` | builds `admit`, `evaluation`, manifest | `test_metrology*` | extend (`_provenance`) |
| `_enforce_canonical_dtypes` | `country.py:~12960` | casts declared canonical column types after the country's own; swallows `ValueError`/`TypeError` | yes | reuse by declaration (#2031 i, #2184) |
| `_load_canonical_dtypes` | `country.py:12880` | `{table: {name: type}}` from `data_info.yml` | yes | reuse (#2031 iii) |
| `_finalize_result` | `country.py:~5890` | read-path finaliser; in `_build_registry._EXCLUDED_CALLABLES` | yes | one call added (#2031 iii) |
| `malawi._seed_acquisition_block` | `Malawi/_/malawi.py` | builds the native Module H acquisition columns of `plot_inputs` | `test_gh1190_*` | extend (#2031 ii) |
| `Country._relabel_j` | `country.py:5385` | #787 label contract: rename map, pass-through and ambiguity audits, `LabelUnavailableError` | `test_food_labels.py`, `test_gh787_*` | extend (`level=`) |
| `feature._level_aliases` | `feature.py` | declared `level_aliases` per table | yes | reuse (#1964) |
| `catalog._is_country_entry` | `catalog.py:23` | the listing predicate (#915) | `test_catalog.py` | extend (#1085) |
| `data_access._check_remote_access` | `data_access.py:880` | `permissions()` rungs | `test_data_access.py` | edit (#1064) |
| `data_access._resolve_write_credentialpath` | `data_access.py:1960` | the push credential; in-tree writer rung | yes | unchanged, documented (#1064) |
| `coverage_matrix.default_snapshot_path`, `coverage` | `coverage_matrix.py:192` | env, then cwd, then beside-package journal | `test_coverage_matrix.py` | extend (`_read_snapshot_path`, #2093) |

## §3 Definitions & conventions in force

- Read-path code costs no hash when it lives in `_finalize_result` or another
  `_EXCLUDED_CALLABLES` member; the canonical `data_info.yml` is not a build
  input; a country module (`malawi.py`) is in every hash of its country
  (`CLAUDE.md`, "Derived Values", cache cost).
- `labels=` contract and Contract B: `CLAUDE.md` "Label pass-through (GH
  #787)" and `.claude/skills/add-feature/food-acquired/aggregate-labels/`.
- `countries_root()` read-only invariant and its one acquisition exception:
  `CLAUDE.md`, "`countries_root()` is READ-ONLY at runtime".
- The `visit` level is declared `int` on `interview_date` and `food_acquired`;
  NaN is not a violation (`data_info.yml`, `visit` note).
- Malawi Module H cache caveat: `Malawi/_/CONTENTS.org`, "Cache caveat for
  native Module H answers" (30,237 cells float fresh / string cached).
- Mali roster scalar types: `Mali/_/CONTENTS.org`, "Roster cache scalar types
  and presence-proxy caveat"; 2018-19 `MonthsSpent` is the binary Oui/Non
  eligibility proxy (12/0), not months.
- Nigeria `people_last7days`: `Nigeria/_/data_scheme.yml` declares the four
  flags `float` (0/1); no country-target Make rule (`CONTENTS.org`).

**Country idiosyncrasies found and named** (CONTENTS.org read before each
edit): Malawi — native H answers are text in 2010-11/2013-14 and numbers in
2016-17/2019-20 (`ag_h39b` 2019-20 already text, `.` on 3,527 rows); Mali —
the roster mixes EAC-I and EHCVM, `MonthsSpent` object cold (str 2014-15,
float 2017-18, int 2018-19, none 2021-22) and string warm; Nigeria — the flags
are float by the country's own declaration; Niger — the 15,014 2018-19
purchases computed from `s07bq07a` and the 12,227 revalued at other
households' local median (#1708) are exactly the #2147 non-donors.

## §4 Invariants & assumptions

- A dtype ruling must not blank a label: `pd.to_numeric` on `MonthsSpent` was
  censused first (0 non-numeric values in 14 countries) — the brief's STOP
  condition did not fire.
- `_enforce_canonical_dtypes` swallows cast failures, so every canonical
  declaration added here is asserted on the SERVED dtype by a test, not
  assumed.
- `_cast_declared_int_levels` touches only a nullable-integer level declared
  `int` with no NA; the only such levels in the schema are `visit`
  (`interview_date`, `food_acquired`); `shocks` `Rank`/`Year`/`Month`/`Onset`
  and roster `Generation`/`Distance` are columns.
- Feature's canonical alignment can collapse a key that a relabel makes
  repeat (Site 1, loud); the Country frame never collapses on a relabel.
- `_check_write_access` (the push gate) reads `permissions()`, and write is
  reported only beside read.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| non-donor purchase mask | reuse `_purchase_gap_donors` | the ruling names the #2147 rule; copying it would drift |
| MonthsSpent / flag dtypes | reuse `_enforce_canonical_dtypes` by declaration | "type at the source"; 0 hashes |
| visit dtype | new `_cast_declared_int_levels` (read path) | `_enforce_canonical_dtypes` casts columns, not levels; the `food_acquired` note forbids a coercing level cast, so it is lossless-only |
| Malawi H form | extend the producer | the ruling puts the type at the source; text is the form that loses nothing |
| crop relabel | extend `_relabel_j` with `level=` | ruling: "through `_relabel_j`'s existing contract" |
| containment predicate | new `catalog._resolves_within`, used by both sides | ruling: one predicate shared with `Country()` |
| snapshot in the wheel | staged ignored copy + explicit include + post-build check | a symlink cannot place the file (poetry-core resolves it to the target's path) |

## §6 Maintainer decisions, and open questions for the human

### Rulings in force (2026-12-21, as given in the lane brief)

| issue | ruling | triage (`backlog-20261218/triage/*.jsonl`) | agrees? |
|---|---|---|---|
| #2016 | #2147 donor rule is the default; `eligible=` overrides; manifest counts | open-valid, recommends (a) | yes |
| #2031 | "type at the source": MonthsSpent canonical float after a census; Malawi H one form, the one that loses nothing; lossless `visit` cast in `_finalize_result` | open-valid, recommends (b), the same option | yes |
| #2184 | canonical typing of the work flags (coordinator, 2026-12-21) | not in the 2026-12-18 triage (filed later); `agw-triage/TRIAGE.org` §2 lines 80-97 | yes |
| #1964 | relabel the declared alias under `_relabel_j`'s contract; Contract B | open-valid, (a) | yes |
| #1085 | (a): omit, one predicate shared with `Country()` | open-valid, (a) | yes |
| #1064 | drop the in-tree reader rung; keep the writer rungs | open-valid, (a) | yes |
| #2093 | ship a versioned snapshot as wheel package data | partial, (a) | yes |

#2031's triage option (b) allowed Malawi Module H as "text both ways, or
numbers with the labels in a separate column". Text was chosen because the
2010-11 and 2013-14 answers are codes such as `N03` and blank text, and
the cached read already served text. The cost, disclosed in Malawi's
`CONTENTS.org` and PR A: a comparison with a number now needs `pd.to_numeric`
on every read, not only cached ones. The triage note says the text form is
#2083's defect. That warning concerns making numbers into text by default
(option a) and does not apply to columns whose source answers are text.

### Rulings on the four stop-questions (maintainer, 2026-12-21, via the coordinator)

| question | ruling | code |
|---|---|---|
| Q1 #1964, two crops on one key | **SUM the additive columns** where a crop relabel makes two rows share a key, on the relabel / Feature read path, with a registered `Derivation` key and `derivation_inputs` returning the pre-sum rows; a disagreeing non-additive column must be reported, and stop and ask if one exists | follow-up below |
| Q2 #2093, precedence | **keep** explicit > env > cwd journal > beside-package journal > packaged copy | none |
| Q3 #2016, fit IDs of CI/GB/Togo | **accept** the fit-ID change | none |
| Q4 #1064, push gate | **accept**: a clone with only in-tree credentials cannot push; a WB key or a user-config `s3_creds` restores it (stated in the PR B body) | none |

PR A is open as #2235 (head `c0f859afe`, under independent review); its
commits are not moved.

### Q1 follow-up: STOPPED on the ruling's own stop condition (2026-12-21)

The ruling says a non-additive column that disagrees inside a summed group
must not be summed or chosen silently, and to stop and ask if such a case
exists. It exists in the ruled case itself, so nothing was implemented.
Census on the warm root `fws-base-b` at `482d5bc3e`, read-only:
`scripts-fws/coll1964.py` (`labels='Aggregate'`, full rows) and
`coll1964b.py` (every text label column), outputs `out/fws-coll1964*/`.
A group is the Country index plus `u` where `u` is a column (the key
`Feature` builds). Every group comes from distinct source crops sharing one
label; no table repeats a key without `labels=`.

| cell | groups | only additive columns differ | a non-additive column differs | identical rows |
|---|---|---|---|---|
| Nigeria `plot_inputs`, `Aggregate` (`crop`) | 2 | 1 (2015Q3 hh 80086, groundnut seed 2 + 4 Tiya) | 1: 2010Q3 hh 40089, maize seed, `Purchased` False / True (`Quantity` 6 + 6, `Quantity_purchased` NA + 6, `u` `other specify` on both) | 0 |
| Uganda `plot_inputs`, `Aggregate` (`j`) | 69 (Avocado / Pawpaw / Pineapple -> Other Fruits; Eggplant / Pumpkins -> Other Veg.; all seed) | 2 (`Quantity`, `Value_purchased`) | 1: 2010-11 hh 2081000106, `Purchased` True / False, `Improved` False / NA | 66, all with null quantities (a sum leaves NA) |
| Uganda `crop_production`, `Aggregate` (`j`) | 2 (2018-19, Avocado + Pawpaw) | 0 | 2: `Unit_sold` (Sack 100 kg / Basket 20 kg), `KgFactor` (120 / 20) | 0 |
| EthiopiaRHS `crop_production`, `Aggregate` (`j`) | 2,965 (Barley, Wheat, Maize, Sorghum) | 2,840 (`Quantity`, `Area_ha`) | 0 | 125 with values (a sum doubles what Feature's de-dup serves) |
| Mali `plot_inputs`, `2014-15` / `2018-19` / `2021-22` | 3,026 / 2,722 / 2,723 | 669 / 622 / 623 | 2,278 / 2,024 / 2,024 (`Input_native`, `Unit_purchased`, `Purchased`, gift columns, `Improved`) | 71 / 68 / 68 |
| Mali `crop_production`, the same three | 827 / 775 / 796 | 297 / 278 / 286 | 301 / 280 / 286 (`Unit_sold`, `KgFactor`, months, `intercropped`, ...) | 56 / 51 / 54 |

Uganda's 3 rows collapsed at base are this mechanism: the 3 non-identical
`plot_inputs` groups, relabelled by the pre-existing `j` branch, not by #1964's.
No other country and label column collides.

The "only additive columns differ" counts above use a provisional,
hand-written additive set (`coll1964b.py` `ADD`: for `plot_inputs`
`Quantity`, `Quantity_purchased`, `Value_purchased`, `Cost`,
`Quantity_received_as_gift`, `Acquisition_quantity`, `Acquisition_value`),
not a declared one. They move with the answer to question 1.

Questions (proposal or consequence in brackets):
1. **Which columns are additive, and where is that declared?** The ruling
   says to name them from `lsms_library/data_info.yml`, but its
   `Columns: plot_inputs` block declares only `Derivation` and
   `Value_purchased` (`monetary: true`); `Quantity` and `Quantity_purchased`
   are not declared there at all, and no entry carries an additive flag.
   [Add an `additive: true` field to the `plot_inputs` entries the sum may
   touch, starting with `Quantity`, `Quantity_purchased`, `Value_purchased`.
   `data_info.yml` is a shared file and is read by fingerprinted code, so
   that edit gets its own hash probe before anything else lands.]
2. **Flags.** May `Purchased` and `Improved` be reduced with logical OR,
   NA-skipping, on a summed group? [Yes: "some of this input was purchased"
   stays true of the sum, and `Quantity_purchased` sums with it. Without it
   Nigeria's 2010Q3 group cannot be summed, and Nigeria stays dropped under
   `LSMS_GRAIN_STRICT=1`.]
3. **Units, in two separate cases.**
   a. *Unit columns that disagree* (`Unit_purchased`, `Unit_sold`,
      `KgFactor`): only in Mali's per-wave columns and Uganda
      `crop_production`, never in Nigeria. [Leave such a group unsummed,
      count it in an attrs report; Feature's collapse stays loud for it.]
   b. *A shared placeholder `u`* (`other specify`, `Unknown`): this is the
      Nigeria 2010Q3 case. Choose:
      - sum within an identical `u` label: Nigeria is kept under strict
        (if 2 is yes). Precedent: core's `food_acquired` additive sum in
        `_normalize_dataframe_index` sums duplicate `(t, v, i, j, u, s)`
        groups with no sentinel check, `u='Unknown'` included;
      - refuse: Nigeria stays dropped under strict, so constraint 5 cannot
        be met. Precedent: `food_quantities(units='units')` drops
        `u='Unknown'` rows rather than summing them into a pseudo-unit
        (GH #1068, ruling 2026-11-12).
      The pair itself: both rows record `Quantity` 6 in `other specify`,
      and one also records 6 purchased. It may be one seed lot entered
      under two crop codes (`Maize` and `Maize (unshelled, on the cob)`),
      in which case the sum serves 12 where the household used 6. The
      groundnut pair (2 + 4 Tiya, shelled and unshelled) is not open to
      that reading.
4. **Identical rows.** A group whose rows are identical and carry values is
   de-duplicated silently by `Feature` today, serving the value once; a sum
   doubles it. None in Nigeria or Uganda `plot_inputs`; Mali `plot_inputs`
   has 71 / 68 / 68 under its per-wave columns. Only the relabel can tell
   two distinct source crops from a true duplicate (inside
   `_collapse_duplicate_index` the rows look the same), which also fixes
   the placement on the relabel path. [Sum them, since the source rows are
   distinct crops, and report the count; or leave identical groups to the
   de-dup.] And do Uganda's 66 all-NA groups (a sum leaves NA) get the
   `relabel-sum` key? [No: nothing is constructed; collapse them to one row
   without a key.]
5. **Scope.** [`plot_inputs` only, as ruled ("additive input columns"), on
   both spellings of the crop level and for every label column, which
   brings in Mali's per-wave columns. `crop_production` (Uganda,
   EthiopiaRHS, Mali above) stays as it is pending its own ruling: summing
   `Area_ha` across crops double-counts intercropped land.]
6. **Other non-additive columns** (`Input_native`, `input_code_native` and
   the rest): [leave unsummed and count, as in 3a.]

What this census is and is not: a warm read (`fws-base-b`) of two tables at
`482d5bc3e`, not the cold measurement constraint 5 asks for. Nigeria's 2
destroyed rows and Uganda's 3 reconcile with the earlier `Feature` loss
counts (`d1964`); Mali's and EthiopiaRHS's groups were not cross-checked
against a `Feature` run.

### Q1 answers (maintainer, 2026-12-21) and the column classification

The maintainer answered the five questions: (1) sum only when every
non-additive column of the group agrees, otherwise leave today's behaviour;
(2) sum only rows with the identical unit label, placeholders included;
(3) rows from distinct source crops are distinct records, so identical rows
sum too (replaced by the ruling in the next subsection), an all-NA group
stays NA (`min_count=1`), and the `Derivation` key goes only where two or
more non-NA values were summed; (4) scope is
`plot_inputs` AND `crop_production`, additive columns declared
`additive: true` in `lsms_library/data_info.yml`, areas, prices, unit
factors, `Unit_sold` and every flag non-additive; (5) placement and
provenance as before. The `crop_production` columns had to be listed and
classified before building, stopping if any was not obvious.

Served columns, every country, no `labels=` (warm `fws-base-b`,
`scripts-fws/cols1964.py`, `out/fws-cols1964/cols1964.json`).
`crop_production`, 31 columns:

| class | columns |
|---|---|
| additive (summed, `min_count=1`) | `Quantity`, `Quantity_kg`, `Quantity_sold`, `Quantity_sold_kg`, `Value_sold`, `Value_harvested` (Nigeria: the household's valuation of the row's harvest), `Value_seed`, `Value_given`, `Value_lost` (GhanaLSS: market-replacement values of the harvest kept for seed, given away, lost) |
| key | `u` where it is a column (Mali, Nigeria, Tanzania); an index level elsewhere |
| reconciled by union | `Derivation` |
| must agree, served once | `Area_ha`, `cycle_area_native` (areas); `KgFactor`, `KgFactor_raw`, `KgFactor_sold` (unit factors); `Unit_sold`; `Condition_sold`, `condition_native`, `condition_sold_native`, `crop_variety`, `LossCause`, `harvest_status` (categories); `intercropped`, `perennial` (flags); `planting_month`, `harvest_month`, `harvest_start_month`, `months_harvested` (timing; Mali's `Quantity` is per-month harvest times `months_harvested`); `Y01` (Burkina 2014 crop-line ordinal), `Y07` (its completion code) |

No classification is unclear, so the build went ahead. Two kinds of
must-agree column veto any group by construction: an identifier of the
source line (`Y01`; in `plot_inputs` Malawi's `Source_row`, `Native_crop`,
`crop_code`, and the EHCVM `s16b*` / `grappe` / `menage` answers) and a
native-label column (`Input_native`, `input_code_native`). None is exempted;
the groups they veto are counted below.

`plot_inputs`: additive as ruled, `Quantity`, `Quantity_purchased`,
`Value_purchased`; key `u` (a column in Ethiopia, GhanaLSS, Mali, Nigeria,
Uganda); `Derivation` by union; every other column must agree. Columns that
hold quantities or values but are not on the ruled list are therefore
must-agree, which errs toward leaving a group unsummed: `Quantity_received_as_gift`
(9 countries), `Acquisition_quantity` and `Acquisition_value` (Malawi), `Cost`
(GhanaLSS).

EthiopiaRHS's `crop_production` key has no `plot_id`: two crops whose
`Area_ha` agree may be separate fields, served as one area with a summed
`Quantity`. The ruling covers this, and those groups are counted below.

### Identical groups: held, then ruled (maintainer, 2026-12-21)

A reviewer noted that an exact match on every column is the strongest sign of
a double entry, and the identical-rows answer (Q1 answer 3, "sum them too")
went back to the maintainer. While it was open the code carried one switch
(summed vs served once and counted). The ruling replaced answer 3:

- A group whose rows agree in every column (every additive and every
  non-additive column; NA equal to NA) is a double entry: served once, the
  first row unchanged, nothing summed, stamped `::<table>::relabel-dedup`.
  `Derivation` is provenance, not a recorded value: it is not compared, and
  the rows' keys are unioned.
- Rows that differ only in additive columns are still summed (rule 1), with
  `::<table>::relabel-sum` where some column summed two or more recorded
  values.
- Rows that differ in a non-additive column keep the loud collapse.
- The groups served once are counted and listed (source crops, key) per
  country, table and wave in `attrs['labels_collisions']`, which rides
  through `Feature()` as a new `_ATTRS_CARRIERS` entry; they are recorded in
  the `CONTENTS.org` of each country that has them; the full pair list is
  below, so the ruling can be revisited.

Built as ruled (`f5a3c8d0f`): `lsms_library/_relabel_sum.py`, called from
both relabel branches of `_finish_legacy_result` (the `crop` alias and `j`)
on `crop_production` and `plot_inputs` only. Four framework entries in
`lsms_library/derivations.yml` (`relabel-sum` and `relabel-dedup` for each
table), `basis: modelling-choice`; each `inputs` callable returns the rows
before the merge, per country, label column and wave, from the latest call.
The derivations attach unlists the four entries from every frame on which no
row carries one (the #2147 pattern), so a default frame lists none.

The whole served row is compared, `Derivation` excepted: Mali's
`crop_production` compares 17 columns, its `plot_inputs` 12, Uganda's
`plot_inputs` 6, EthiopiaRHS's `crop_production` 2 (`Quantity`, `Area_ha`).
The source crops of every group served once, and their classification, are
in the appendix at the end of this ledger.

### The questions as asked

1. **#1964 — two crops on one key.** Relabelling renames without summing
   (`reaggregate=False`, #787's contract for every non-derived table). On
   Nigeria `plot_inputs`, 2 keys hold two crops that share an Aggregate label
   (seed of `Maize` and `Maize (unshelled, on the cob)`, hh 40089 2010Q3; the
   two groundnut forms, hh 80086 2015Q3). The Country frame keeps all 4 rows.
   `Feature` promotes Nigeria's `u` into the index, finds the key repeated and
   collapses it: 2 rows destroyed with `GrainCollapseWarning`, and Nigeria
   dropped under `LSMS_GRAIN_STRICT=1`. Uganda's `plot_inputs` already does
   this at base (3 rows). Leave as is (loud), SUM the additive input columns
   on such keys, or refuse the relabel? Blocks nothing shipped.
2. **#2093 — precedence.** `ll.coverage()` now reads explicit > env >
   cwd journal > beside-package journal > packaged copy. The issue notes that
   a cwd checkout may be a different revision from the imported library; on
   a wheel install such a checkout still outranks the version-matched
   packaged copy. Keep (the cwd rung predates this change and
   `save_snapshot` writes through it), or put the packaged copy above the
   cwd rung when the package is not a checkout?
3. **#2016 — fit IDs of countries with withheld purchases.** Cote d'Ivoire,
   Guinea-Bissau and Togo hold purchases with a withheld (blank) amount,
   which are non-donors. Their prices, conversions, observations and check
   ratios do not move, but the manifest gains the `provenance` record and
   their held-out withheld rows move `held_out` -> `unknown` (3,125, 669,
   785), so their fit IDs change. Accept, or write the record only when the
   rule removes a row the estimator could have used?
4. **#1064 — the push gate.** A clone holding the in-tree `s3_creds` and
   `s3_write_creds` but no user-config `s3_creds` now reports `None`, so
   `can_write()` and `_check_write_access` refuse a push that its writer
   credential would have made. A valid WB key (whose unlock writes the user
   file) or copying the reader file to `~/.config/lsms_library/s3_creds`
   restores it. Accept, or report write on writer credentials alone?

No item stopped on its STOP condition: the MonthsSpent census found nothing
`pd.to_numeric` would blank, and for Malawi the lossless form was clear
(text, the form the cached read already served).

---

### Measurements

All base-vs-head comparisons ran in private roots; "warm" means a second read
from the same root.

**#2016** (`fws-fit-base` at `5b50bfdea`, `fws-fit-head` at `4eb1cf2ea`; warm
roots; one household in five held out; `scripts-fws/fit2016.py`,
`fitcmp.py`):

| fit | observations | ratios | prices / conversions | fit ID |
|---|---|---|---|---|
| Niger 2018-19, default market | 23,973 -> 21,557 | 4,382 -> 3,834 | 2.2% of 10,914 prices change | moves |
| Niger 2018-19, `market='country'` | 23,973 -> 21,557 | 5,845 -> 5,242 | 15% of 80 prices change | moves |
| Niger all waves, `market='country'` | 190,519 -> 186,258 | 47,845 -> 46,764 | 2.6% of 456 prices change | moves |
| Burkina Faso, Mali, Senegal, Uganda (all, country) | equal | equal | frame-equal | same |
| Cote d'Ivoire, Guinea-Bissau, Togo (all, country) | equal | equal | frame-equal except the `fit_id` column | moves (§6 Q3) |

*Round 1 only.* Round 2 (§7) also keeps Site Q's flagged purchases out, which
moves Niger all waves, Mali, Burkina Faso and Uganda further; Niger 2018-19,
Cote d'Ivoire, Guinea-Bissau, Senegal and Togo do not move.

Niger 2018-19 census: 108,333 rows, 89,819 purchased, 15,014 non-donor (all
`computed-last-purchase-quantity`, 12,227 also `flagged-purchase-local-median`),
9,355 of them with positive quantity and amount; 12,006 removed from the
eligible set, 3,002 held-out ones lose their check. Evaluation moves in
2018-19: `in_fit -> unknown` 2,416, `held_out -> unknown` 3,002.

**#2031 / #2184** (base census `fws-census-base` at `5b50bfdea`; head
`fws-h31` = `4eb1cf2ea` + the change, cold then warm; comparison `fws-bvh1`,
`scripts-fws/bvh.py`):

- MonthsSpent in 14 countries, 0 non-numeric values. Base dtypes: Benin and
  Togo int64, Guinea-Bissau Int64, India and Serbia int8, Serbia and
  Montenegro float32, Burkina Faso, Cote d'Ivoire, Kazakhstan, Liberia,
  Niger, Senegal and Uganda float64; Mali object cold (2014-15 str 36,825,
  2017-18 float 94,070, 2018-19 int 46,014) and string warm. Head: Float64
  in all 14, cold and warm.
- `visit`: Int64 cold, int64 warm at base in 10 countries (Albania, Benin,
  Burkina Faso, Cote d'Ivoire, GhanaLSS, Guinea-Bissau, Malawi, Niger,
  Senegal, Togo); int64 on both reads at head.
- Malawi `plot_inputs`: the nine H columns object cold / string warm at
  base; head cold == base WARM exactly (strict frame equality).
- People flags: Nigeria Float64 (farm_work 92,087 zeros, 37,489 ones, 241 NA)
  at base, boolean at head; every other country boolean on both. Base
  `Feature('people_last7days')` (850,934 rows) raised `ArrowInvalid` ("Could
  not convert 0.0 with type float: tried to convert to boolean"); head
  serializes cold and warm, flags `bool` per country in the stack.
- Head cold == head warm, strict, for all 65 compared cells. Base vs head:
  49 cells strict-equal; the other 16 move in dtype only (no value, key or
  missing cell): 14 roster `MonthsSpent`, Nigeria's flags, the Feature
  flag stack, plus `visit` and Malawi H against base cold.
- The 65 cells include every derived reader of the retyped columns that
  serves rows: `household_characteristics` for all 14 MonthsSpent countries
  (it filters on `MonthsSpent` through `roster_to_characteristics`), and
  `food_acquired` (whose `visit` level is also declared `int`) for eight
  countries: the seven EHCVM countries compared and Uganda. All are
  strict-equal base vs head against both base reads, Mali's 24,786
  household-wave rows included. No
  framework code reads the work flags (`rg`: the only `working_age` outside
  the country producers is `transformations.dependency_ratio`'s age-band
  parameter), so nothing does arithmetic on Nigeria's former floats.
- **#2083's writer cast** (`5e56d7b2f`, `sweep/framework-20261220`, not yet in
  development) makes `to_parquet` store an all-number object column as
  `Int64` / `float64`. It acts at WRITE time and on columns only; this
  lane's changes act at READ time (`_enforce_canonical_dtypes`,
  `_cast_declared_int_levels`) or in Malawi's producer. Composition: Mali
  `MonthsSpent` is numeric in that branch's parquet, and the canonical
  declaration serves it `Float64` either way (that commit measured the
  same `Float64`, cold and warm). The `visit` level is an index level, which
  the writer cast leaves alone. Malawi's nine H columns hold text by the
  time they reach `to_parquet`, so they stay text. merge-tree: both PR tips
  are clean against `sweep/framework-20261220`. One documentation overlap:
  that branch's Mali `CONTENTS.org` entry calls `MonthsSpent` "undeclared";
  after both merge it is declared.

**#1964** (`fws-m1964-{base,head}` on the warm `fws-base-b` root, base
`4eb1cf2ea` — its label code is `5b50bfdea`'s; `scripts-fws/meas1964.py`,
`d1964.py`): labels='Aggregate'.

| country, table | base | head |
|---|---|---|
| Nigeria crop_production | served unrelabelled | 25,587 of 66,090 rows relabelled; 77 -> 73 values; 5 crops / 7 rows pass through |
| Nigeria plot_inputs | served unrelabelled | 23,681 of 96,620 relabelled; 1 value (`(not crop-specific)`, 34,641 rows) passes; 2 keys repeat (4 rows) |
| Malawi crop_production / plot_inputs | unrelabelled | 78,762 / 79,112 relabelled; 23 of 48 / 15 of 32 values pass through (104,750 / 213,250 rows) |
| Benin, Burkina Faso, Cote d'Ivoire, Guinea-Bissau, Mali, Niger, Senegal, Togo; Tanzania plot_inputs | unrelabelled | `LabelUnavailableError` (no Aggregate column) |
| Ethiopia, GhanaSPS, Tanzania crop_production; Ethiopia plot_inputs | raise | raise (unchanged) |
| EthiopiaRHS, GhanaLSS, Uganda (level `j`) | relabel | identical |

Feature, `LSMS_GRAIN_STRICT=1`: crop_production 720,024 rows (12 countries
kept, ten of them served unrelabelled: the eight EHCVM countries, Malawi and
Nigeria) -> 456,668 (GhanaLSS, Malawi, Nigeria, Uganda); plot_inputs
1,049,132 (11 kept; Uganda and Cote d'Ivoire already dropped by the strict
collapse at base) -> 313,089 (GhanaLSS, Malawi; Nigeria now dropped by the
strict collapse, §6 Q1). The measurement script is `scripts-fws/meas1964.py`
(run by `m1964step.sh`); it was overwritten in place by the mutant list
`m1964.py` and restored verbatim from the session transcript. Without strict: Nigeria plot_inputs 96,618 rows
(2 destroyed, `GrainCollapseWarning`), Uganda 149,209 (3 destroyed, as at
base). Default calls (no `labels=`) identical at both levels. Values of every
frame that served at both: equal.

**#1964 merge, cold** (steps `fws-mc-base` at `67a0e994b` and `fws-mc-head`
at `f5a3c8d0f`, each in its own empty private root; `scripts-fws/meas1964c.py`
via `meas1964cstep.sh`, compared by `cmp1964.py` in step `fws-cmp1964b`;
`out/fws-cmp1964b/cmp.json`). The base is the parent of the code commit: the
crop relabel of `8a0e4a9e6` and the `additive: true` declarations, without
the merge. Every country declaring either table, the default frame and every
text label column of its food label table: 30 default frames and 112 label
frames per arm.

- Default frames (no `labels=`): **30 of 30 frame-equal** base vs head
  (`assert_frame_equal`, exact, and row hash). The 101 label frames in which
  no key repeats are hash-equal too.
- Controls, 19 cells (`food_acquired` default and `Aggregate`,
  `plot_features`, `plot_labor`, `household_roster` for Nigeria, Uganda,
  Mali, EthiopiaRHS where declared): all hash-equal.
- The 11 label frames where a key repeats, with three checks each, all true:
  base rows minus head rows equals the record's `rows_merged`; the rows on
  keys that do not repeat at base are frame-equal; each summed group's
  additive columns equal the base rows' sum (`min_count=1`), and each group
  served once equals its base first row.

| country, table, label column | groups | served once | summed (stamped) | rows saved | left (rows) | left because |
|---|---|---|---|---|---|---|
| EthiopiaRHS `crop_production`, `Aggregate` | 2,965 | 125 | 510 (478) | 692 | 2,330 (5,138) | `Area_ha` 2,330 |
| Mali `crop_production`, `2014-15` | 827 | 229 | 297 (297) | 592 | 301 (658) | `harvest_month` 126, `Unit_sold` 95, `planting_month` 53, ... |
| Mali `crop_production`, `2018-19` | 775 | 217 | 278 (278) | 553 | 280 (591) | the same columns |
| Mali `crop_production`, `2021-22` | 796 | 224 | 286 (286) | 573 | 286 (614) | the same columns |
| Uganda `crop_production`, `Aggregate Label` | 2 | 0 | 0 | 0 | 2 (4) | `Unit_sold` 2, `KgFactor` 2 |
| Mali `plot_inputs`, `2014-15` | 3,026 | 79 | 669 (648) | 784 | 2,278 (5,904) | `Input_native` / `input_code_native` 2,235, `Purchased` 774, `Unit_purchased` 767, ... |
| Mali `plot_inputs`, `2018-19` | 2,722 | 76 | 622 (601) | 727 | 2,024 (4,760) | `Input_native` / `input_code_native` 1,984, ... |
| Mali `plot_inputs`, `2021-22` | 2,723 | 76 | 623 (602) | 728 | 2,024 (4,760) | the same columns |
| Nigeria `plot_inputs`, `Aggregate Label` | 2 | 0 | 1 (1) | 1 | 1 (2) | `Purchased` 1 (2010Q3 hh 40089) |
| Uganda `plot_inputs`, `Aggregate Label` | 69 | 66 | 2 (2) | 68 | 1 (2) | `Purchased` 1, `Improved` 1 (2010-11 hh 2081000106) |

No group is made of rows of one source crop. Nigeria `crop_production`
(`Aggregate Label`) repeats no key. Per wave:

| country, table, label column | wave: served once / summed (stamped) / rows saved / left (rows) |
|---|---|
| EthiopiaRHS crop, `Aggregate` | 1994a 19 / 79 (63) / 105 / 467 (1,045); 1994b 13 / 138 (138) / 169 / 0; 1995 38 / 43 (34) / 89 / 474 (1,064); 1997 21 / 110 (103) / 147 / 403 (898); 2004 17 / 97 (97) / 117 / 371 (775); 2009 17 / 43 (43) / 65 / 615 (1,356) |
| Mali crop, `2014-15` | 2014-15 27 / 82 / 123 / 141 (314); 2017-18 30 / 24 / 57 / 88 (184); 2018-19 36 / 113 / 164 / 37 (84); 2021-22 136 / 78 / 248 / 35 (76) |
| Mali crop, `2018-19` | 2014-15 22 / 70 / 100 / 134 (283); 2017-18 29 / 21 / 52 / 77 (157); 2018-19 35 / 108 / 157 / 37 (83); 2021-22 131 / 79 / 244 / 32 (68) |
| Mali crop, `2021-22` | 2014-15 23 / 74 / 107 / 139 (300); 2017-18 29 / 21 / 52 / 77 (159); 2018-19 38 / 112 / 166 / 36 (82); 2021-22 134 / 79 / 248 / 34 (73) |
| Mali inputs, `2014-15` | 2014-15 66 / 369 (348) / 467 / 21 (42); 2017-18 13 / 300 / 317 / 22 (46); 2018-19 0 / 0 / 0 / 963 (2,524); 2021-22 0 / 0 / 0 / 1,272 (3,292) |
| Mali inputs, `2018-19` | 2014-15 64 / 351 (330) / 441 / 21 (42); 2017-18 12 / 271 / 286 / 19 (40); 2018-19 0 / 0 / 0 / 844 (2,002); 2021-22 0 / 0 / 0 / 1,140 (2,676) |
| Mali inputs, `2021-22` | 2014-15 64 / 352 (331) / 442 / 21 (42); 2017-18 12 / 271 / 286 / 19 (40); 2018-19 0 / 0 / 0 / 844 (2,002); 2021-22 0 / 0 / 0 / 1,140 (2,676) |
| Nigeria inputs, `Aggregate Label` | 2010Q3 0 / 0 / 0 / 1 (2); 2015Q3 0 / 1 (1) / 1 / 0 |
| Uganda inputs, `Aggregate Label` | 2009-10 14 / 0 / 14 / 0; 2010-11 25 / 0 / 25 / 1 (2); 2011-12 12 / 1 (1) / 13 / 0; 2013-14 4 / 1 (1) / 5 / 0; 2015-16 6 / 0 / 6 / 0; 2018-19 4 / 0 / 4 / 0; 2019-20 1 / 0 / 1 / 0 |
| Uganda crop, `Aggregate Label` | 2018-19 0 / 0 / 0 / 2 (4) |

**Mali's large counts are an artifact of its label table.** Its
`harmonize_food` columns `2014-15`, `2018-19`, `2021-22` hold `x` / `---`
(the label occurs in that wave or not). `labels=` accepts any text column, so
`crop_production(labels='2014-15')` serves 50,116 of 50,752 rows with crop
`x` and `plot_inputs` 41,754 of 294,636 (most of the rest is `(not
crop-specific)`); that relabel predates the merge (`8a0e4a9e6`). The merge
then treats every crop of a plot as one key. The counts measure the marker,
not a grouping of crops. Recorded in Mali's `CONTENTS.org`; residual below.

**Feature, `LSMS_GRAIN_STRICT=1`, single country, every repeating cell; and
the all-country `Aggregate` and default calls**, base vs head:

| call | base | head |
|---|---|---|
| Nigeria `plot_inputs`, `Aggregate Label` | dropped | dropped (40089 left) |
| Nigeria `crop_production`, `Aggregate` (in the all-country call) | kept, 66,090 | kept, 66,090 (no key repeats) |
| Uganda `plot_inputs`, `Aggregate Label` | dropped | dropped (2081000106 left) |
| Mali, both tables, each of the three columns | dropped | dropped |
| EthiopiaRHS `crop_production`, `Aggregate` | kept, 17,523 rows, 6,465 on a repeated index | kept, 16,831 rows, 5,138 on a repeated index, record carried |
| Uganda `crop_production`, `Aggregate Label` | kept, 156,351, 4 on a repeated index | the same, record carried |
| all countries, `crop_production`, `Aggregate` | 456,668 (GhanaLSS, Malawi, Nigeria, Uganda) | identical |
| all countries, `plot_inputs`, `Aggregate` | 313,089 (GhanaLSS, Malawi) | identical |
| all countries, default, both tables | 860,461 / 1,378,936 | identical |

So under strict only `crop_production` keeps Nigeria, before and after.
"Left groups keep today's loud collapse" holds where `Feature` must align the
index (Nigeria's and Mali's `u` column is promoted, then collapsed). It does
not hold for EthiopiaRHS and Uganda `crop_production`, whose index needs no
alignment: their left groups are served on a repeated index with no warning,
as before (residual below). EthiopiaRHS is not in the all-country
`crop_production` result at base or head. The cause is its index, not the
merge or the lever: step `fws-drop1964` (`e31df5b0f`, cold, not strict) ran
`Feature('crop_production')(['EthiopiaRHS', 'Nigeria', 'Uganda'])` with and
without `labels='Aggregate'`, and both warn "excluded 1 country frame(s)
['EthiopiaRHS'] with a divergent index shape ... (kept the canonical index
declared in data_info.yml)": its `Country` index is `(i, t, v, j, u)`, with
no `plot_id`, `condition`, `season` or `production_obs`. So its left groups
reach a user on a repeated index only through a single-country `Feature` or
`Country` call.

**#1085**: the shipped tree has 49 entries, all resolving inside the root;
`ll.countries()` unchanged.

**#2093** (`fws-whl2-{base,head}`, `scripts-fws/wheel2093.sh`, poetry-core
2.5.0 + dynamic versioning, real `poetry build`): head wheel and sdist carry
`lsms_library/coverage_snapshot.csv`, 280,109 bytes, equal to the journal
(sha256 prefix `9ec0d50329c2a000`); wheel from sdist carries it; no `.coder/`
in the wheel; `pip --target` install into an empty cwd: import identity
asserted, `packaged_snapshot_path()` is a file, `_read_snapshot_path()` is
it, `ll.coverage()` -> 2,768 x 7, 38 countries (the journal's own tiers:
`sane` 1,708, `absent` 529, `undeclared` 470, `correctly-empty` 18, six
other tiers 43). Base: no snapshot,
`FileNotFoundError`. The first design (a symlink) put
`.coder/coverage/latest.csv` at the wheel ROOT and nothing in the package:
poetry-core's `BuildIncludeFile` resolves the link. Nothing published.

### Hash probe (`scripts-ugr/hashprobe.py` / `hashcmp.py`)

| change | table | wave | btf | fwimp | positive control (`df_data_grabber` no-op) |
|---|---|---|---|---|---|
| #2016 (`fws-h2016`, base `5b50bfdea`) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #2031 + #2184 (`fws-h2031` vs `h2016`) | 26/559 (Malawi) | 156/2,345 (Malawi) | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #1085 + #1064 + #1964 + #2093 (`fws-hrh` vs `fws-hrb` at `c0f859afe`, the working-tree patch) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #2184 alone (`fws-hp5449` at `5449b1770` vs `fws-hpc0f8` at `c0f859afe`) | 0/559 | 0/2,345 | 0/45 | 0/38 | (control below) |
| PR B at its committed tips (`fws-hpc0f8` at `c0f859afe` vs `fws-hp333c` at `333ca5def`, including the `5c785ed4b` move) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 (no-op at `333ca5def`) |
| #1964 `additive: true` declarations (`fws-hpdi` at `67a0e994b` vs `fws-hp333c`) | 0/559 | 0/2,345 | 0/45 | 0/38 | (as above) |
| #1964 merge (`fws-hp1964` at `f5a3c8d0f` vs `fws-hpdi`) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 (no-op at `f5a3c8d0f`) |
| a no-op inside `_relabel_sum.sum_relabel_collisions` (at `f5a3c8d0f`) | 0/559 | 0/2,345 | 0/45 | 0/38 | |

Malawi moves because `malawi.py` is a country module; the `data_info.yml`
declarations and `_cast_declared_int_levels` move nothing (a no-op inside the
cast moved nothing either). #2184 is a `data_info.yml` declaration, a
Nigeria `CONTENTS.org` entry (not a build input) and a test: 0, measured.
The last two rows are measured on the published commits, not inferred.

### Tests and mutants

| item | tests | result | mutants (all killed) |
|---|---|---|---|
| #2016 | `test_gh2016_metrology_provenance.py` + metrology files | 227 passed | M2016a-e |
| #2031, #2184 | `test_gh2031_{visit_level_dtype,malawi_h_text,monthsspent_dtype}.py`, `test_gh2184_work_flag_dtype.py`, `test_gh1190_*`, roster/interview_date/schema files | 709 passed, 7 skipped (`fws-t31j`, warm head root); the four new files verbose: 33 passed, 0 skipped (all 7 ISA served-dtype cases ran) | M2031i-no-monthsspent-decl, -monthsspent-int, M2031ii-no-text-cast, -text-loses-blanks, M2031iii-no-cast-call, -cast-despite-na, -cast-any-level, M2184-no-farm-work-decl, -flags-float |
| #1964 | `test_gh1964_crop_labels.py` + label files | 202 passed | M1964-no-alias-branch, -alias-reaggregates, -alias-lookup-broken, -rename-on-j |
| #1964 merge | `test_gh1964_relabel_sum.py` (new, 23 tests; 25 from `959effcce`), `test_gh1964_crop_labels.py`, `test_feature_attrs_carriers.py` (the carrier list pinned), `test_derivations.py` | 113 passed (`fws-t1964v5`); 242 passed on the tree merged with GitHub development `d84f5ee6d` (`fws-tmerge`, adds `test_gh2032_common_grain_pairing.py`, `test_gh1499_numeric_additive.py`) | 19: no_agree, no_distinct, na_agrees, u_not_key, key_without_two, no_min_count, area_summed, identical_never, identical_ignores_additive, derivation_compared, dedup_stamped_as_sum, union_drops_existing, no_table_gate, dedup_inputs_unfiled, dedup_groups_unlisted, alias_unwired, j_unwired, no_unlisting, no_carrier (`scripts-fws/mut1964.py`, `mut1964b.py`) |
| #1964 record is plain JSON (`959effcce`) | two tests: the record through `json.dumps` with no `default=` (what pandas does on `to_parquet`) and a parquet round trip, on a group served once whose `u` is missing, a summed and a left group; and the Country and two-country Feature frames written with `to_parquet` | `fws-tjson` at `602d314b4`: both #1964 files, 33 passed | 3: numpy_int_in_record, na_in_listed_key, tuple_source (`scripts-fws/mut1964c.py`), all killed |
| #1085 | `test_catalog.py`, `test_provenance.py`, `test_cli.py`, `test_module_shadowing.py` | 72 passed | M1085-listing-ignores-containment, -constructor-ignores-containment, -predicate-unresolved-root |
| #1064 | `test_data_access.py`, `test_s3_unlock.py`, `test_s3_credential_precedence.py`, `test_gh1001_*` | 83 passed | M1064-intree-reader-restored, -intree-writer-dropped, -empty-user-reader-counts |
| #2093 | `test_gh2093_packaged_coverage_snapshot.py`, `test_coverage_matrix.py` | 91 passed | M2093-no-packaged-rung, -packaged-first, -env-replaced-by-packaged, -no-include, -build-skips-stage |

All runs `--dist=loadfile`, explicit `-n`, BLAS pinned to 1,
`LSMS_BUILD_WORKERS=1`, output to files.

Whole suite, data-free (`-m "not requires_s3"`, `-n 8`, step `fws-full-head`
at `a34e352b5`, every code item applied): **21,088 passed, 43 skipped, 5
xfailed, rc 0**, 24 min 44 s. The commits after it are two AGENTS.md
sentences and the #1964 move, which was retested on its own (202 passed,
four mutants killed; `fws-t1964c`, `fws-mu1964c`).

### Merge-tree (`git merge-tree --write-tree`, head vs each ref)

Clean against GitHub development `8034b77db` and every open `sweep/*` branch
dated 2026-12-19 to 2026-12-21, except `sweep/followups-20261219` and
`sweep/review-followups-20261219`, which conflict with `5b50bfdea` and
`8034b77db` themselves (no PR, stale). The Niger entry first appended at the
end of `Niger/_/CONTENTS.org` (`7f7278166`) collided with
`sweep/missing-code-decisions-20261221`; `5a2640f96` moved it between the two
#1708 sections. `sweep/agw-consumption-20261221` (#2212, published during
this lane) inserts its `consumption` serve between the Mali s05 block and the
`market=` step of `_finish_legacy_result`, exactly where `8a0e4a9e6` had put
the #1964 crop-alias branch; the next commit moves that branch up the same
`if`/`elif` chain, next to the `assets` branch. The move does not change
behaviour: `_j_alias_level` answers only where `j` is not an index level, so
the crop and `j` branches never both match, and no `assets` table declares a
crop alias. The #1964 tests and all four mutants were rerun on it (below).
Both PR tips were checked again after that commit: PR A (`c0f859afe`) and
PR B (HEAD) are clean against `8034b77db` and against 37 of the 39 other
sweep branches dated 2026-12-19 to 2026-12-21. The other two are the stale
2026-12-19 branches named above. `git diff --check
5b50bfdea...HEAD`: clean.

Development has since moved to `386659e7c` (PR #2223,
`sweep/input-partial-20261220`, 13 commits past `8034b77db`). That commit is
not in the local mirror, and this lane may not `git fetch`. `gh api compare`
lists its six files, and one of them is also edited here:
`tests/test_gh1190_selected_farm_carrier.py`. PR #2223 changes the
`nitrogen_kg` test, and this lane changes the native-H oracle. The merged
branch's tip `fc88c5aa4` is local. merge-tree of both PR tips against it:
clean. The merged tree was run on the node (step `fws-t2223m`, the merge
applied to `fc88c5aa4`, warm root) through
`test_gh1190_selected_farm_carrier.py`, `test_partial_input_plots.py`,
`test_1696_dap_catchall_nitrogen.py` and this lane's four dtype test files:
160 passed, 0 skipped.

Again for the #1964 merge (`f5a3c8d0f`), against a bare partial clone of
GitHub (`/local/job43405246/gh-fws.git`, development `d84f5ee6d`, PR #2213
merged): clean; and against #2235's head `c0f859afe` (an ancestor): clean.
Development since `5b50bfdea` adds a `feature.py` record (#2032,
`common_grain_pairing`) but no `_ATTRS_CARRIERS` entry, so the pinned carrier
list holds; the merged tree passes the tests named above.

At `835178ccd` (after the docs commit `62597adc5` and the move below), against
development `d84f5ee6d` (still GitHub's head, read with `gh api`), against
#2235's head `c0f859afe`, and against the 43 other `sweep/*` branches dated
2026-12-19 or later:

- `62597adc5` (the #1964 merge's docs) had added three conflicts, all moved
  away by `835178ccd`, which changes no entry's text:
  `sweep/plot-labor-keys-20261221` rewrites the `# plot_labor:` comment that
  the four relabel entries preceded in `derivations.yml` (they now open the
  file, after its header; the blank line before that comment made git place
  the block against it wherever it sat after `purchase-gap-median`);
  `sweep/crop-disposition-20261221` adds its `crop_disposition` columns at the
  end of `crop_production`'s, where the flag-only columns were (now before
  `Quantity_kg`); `sweep/agw-participation-note-20261221` extends the
  `missing_codes` import beside which `feature.py` imported the record's key
  (now with the other label-record imports).
- Left, and not removable from this side: `sweep/agw-consumption-20261221`,
  `sweep/agw-participation-note-20261221` and `sweep/framework-20261220` each
  append a carrier at the end of `_ATTRS_CARRIERS` and to the pinned lists in
  `tests/test_feature_attrs_carriers.py`, as this branch does; the three
  already conflict with each other there. The resolution keeps every entry,
  in merge order, with the index assertions renumbered.
- Left, in PR A: `sweep/agw-ehcvm-malawi-20261221` (published today) closes
  the exempt-name set in `tests/test_gh1190_selected_farm_carrier.py` on the
  line `5449b1770` (#2031 ii) extends with `'_H_TEXT_ACROSS_WAVES',
  '_as_recorded_text'`. The resolution keeps both: the set closed with the
  #2031 names, then that branch's two `added|=` lines.
- Stale, as before: `sweep/followups-20261219` and
  `sweep/review-followups-20261219` conflict with `5b50bfdea` and with
  development themselves.

`git diff --check 5b50bfdea...HEAD`: clean.

The move was rerun at `835178ccd` (step `fws-t1964v7`, `-n 2 --dist=loadfile`,
cold private root, `-m "not requires_s3" -k "not TestDelivered"`): both #1964
files, `test_feature_attrs_carriers.py`, `test_derivations.py`, the other
test files that name the framework derivations registry
(`test_gh1045_parse_datetime.py`, `test_gh1503_record_caches_do_not_cross_tests.py`,
`test_gh1578_derivation_duplicates.py`, `test_plot_labor_derivations.py`,
`test_purchase_gap_valuation.py`), and `test_schema_consistency.py`,
`test_declared_spellings.py`: 665 passed, 4 skipped, 1 xfailed. Not every
test that reads `data_info.yml`; the full suite below covers those. No reader
of `data_info.yml` orders served columns by declaration order (`rg` over
`lsms_library/`: `feature._load_global_columns`, `diagnostics`, `country`'s
spellings and dtype loaders, `currency`, `_relabel_sum` all key by name;
`Feature.columns` lists `required` columns only, and the flag-only entries
have none). Hashes: not re-probed; `fws-hp1964` measured the added text at 0
of 559 / 2,345 / 45 / 38, and the move reorders that text.

**Full suite.** `fws-full4` at `f5a3c8d0f` (`-n 6 --dist=loadfile`, cold
private root, `-m "not requires_s3"`): 21,110 passed, 43 skipped, 5 xfailed,
**1 failed**, in 46 min: `test_gh1136_roster_derived_attrs.py::
test_two_waves_carry_what_the_roster_carries`, which requires every `Feature`
carrier to be carried by the roster or listed in its `NOT_CARRIED` with a
reason. The new carrier is crop-table only; `53f2be33c` lists it (placed
after `labels_ambiguous`, clear of the two branches that append there).
`fws-full6` reran the whole suite at `53f2be33c` (same form): **21,113
passed, 43 skipped, 5 xfailed, 0 failed**, in 28 min.

Merge-tree rerun at `2457a93ab`: the same result as at `835178ccd` (clean
against development `d84f5ee6d` and `c0f859afe`; the same three carrier-tail
branches, `agw-ehcvm-malawi` against PR A's test, and the two stale branches).
The tree merged with development (`git merge-tree` in the GitHub clone, applied
as `scripts-fws/merge-dev-2457.patch` on `2457a93ab`, step `fws-tmerge2`): both
#1964 files, `test_feature_attrs_carriers.py`, `test_gh1136_roster_derived_attrs.py`,
`test_derivations.py`, `test_gh2032_common_grain_pairing.py`,
`test_gh1499_numeric_additive.py`, and the six test files development changed
that read `data_info.yml`'s `Columns` or the framework registry
(`test_crop_kg_factor.py`, `test_gh2104_food_acquired_price_schema.py`,
`test_gh2124_ethiopia_kg_estimate.py`, `test_gh2194_ethiopia_w2_unit_cf.py`,
`test_purchase_gap_valuation.py`, `test_uganda_crop_condition.py`): 453
passed, 2 skipped. None of development's 40 changed test files enumerates the
carriers. Not the whole suite on the merged tree.

### Phase 3: verification

- `_provenance` (#2016) — OK (§5): calls `_purchase_gap_donors`; no copy.
- `_cast_declared_int_levels` (#2031 iii) — OK (§4): lossless only; `visit` only.
- `malawi._as_recorded_text` (#2031 ii) — OK (§3): the cached form, not a new one.
- `data_info.yml` MonthsSpent and flags — OK (§3, §4): declarations, asserted served.
- `Country._relabel_j(level=)`, `_j_alias_level` (#1964) — OK (§5): contract unchanged.
- `catalog._resolves_within` (#1085) — OK (§5): one predicate, both callers.
- `_check_remote_access` (#1064) — OK (§3): writer rungs kept as the acquisition exception.
- `_read_snapshot_path`, `packaged_snapshot_path` (#2093) — OK (§5): nothing writes the packaged copy.

---

### PR split

Commits on `sweep/framework-small-20261221` (base `5b50bfdea`):

```
4eb1cf2ea  #2016 Metrology donor rule
5449b1770  #2031
c0f859afe  #2184
7f7278166  #2016 Niger CONTENTS entry (appended at end of file)
b789ddbb3  #1085
a48e54d31  #1064
5a2640f96  #2016 move the Niger entry (clean against missing-code-decisions)
8a0e4a9e6  #1964
a34e352b5  #2093
69df23173  #1964 AGENTS.md correction
83b0ed48d  #1964 AGENTS.md correction (Nigeria)
5c785ed4b  #1964 move the crop-alias branch (clean against agw-consumption)
4dd4131a2, e324af37b, 309332472  ledger: rulings, census, classification
67a0e994b  #1964 additive: true declarations (data_info.yml)
f5a3c8d0f  #1964 the relabel merge (sum / serve once / leave)
62597adc5  #1964 CONTENTS (EthiopiaRHS, Mali, Uganda), AGENTS.md, this ledger
835178ccd  #1964 entries moved clear of three other branches' hunks
e31df5b0f  ledger: merge-tree at 835178ccd, the registry-file tests
959effcce  #1964 tests: the record is plain JSON, survives to_parquet
602d314b4  label guide and AGENTS.md: a crop relabel now merges
c36cf119f  EthiopiaRHS's multi-country exclusion, measured (fws-drop1964)
53f2be33c  test_gh1136: labels_collisions is not a roster carrier
6ca667453, (this)  ledger: the full suite, its fix, the rerun at 53f2be33c
```

- **PR A (AgWelfare): `5b50bfdea..c0f859afe`** — #2016, #2031, #2184. Clean
  against development and every open sweep branch.
- **PR B, stacked on A: `c0f859afe..HEAD`** (plus this ledger) — #1085, #1064, #1964,
  #2093, plus the Niger #2016 measurement entry (net effect of `7f7278166` +
  `5a2640f96`, placed where nothing else edits).

### Draft PR body A

Round 2 (after the review of `c0f859afe`). Proposed title: **"Metrology
keeps the #2147 non-donors (estimated amounts, suspect lots, Site Q
quantities) out of its fit and checks; one dtype cold and warm (#2016, #2031,
#2184)"**.

> Resolves #2016, resolves #2031, resolves #2184.
>
> **#2016 — `Metrology.capeau_dercon` applies the #2147 purchase-gap donor
> rule, both halves, by default.** By rulings of 2026-12-21, a purchase the
> purchase-gap rung would refuse as a donor neither trains the fit nor gets a
> validation ratio; it stays in the attached reports with evaluation
> `unknown`. Both halves are called, not copied:
>
> - a `Derivation` key whose class in
>   `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` is
>   `estimated-from-others`, `suspect-lot` or `withheld`. In Niger 2018-19 the
>   suspect lot `computed-last-purchase-quantity` marks 15,014 purchases, a
>   superset of the 12,227 revalued at other households' median (#1708);
> - a `Quantity` that Site Q flags in either tail
>   (`quantity_audit.implausible_quantities`, the predicate the rung calls),
>   judged within each country. A frame without a `Derivation` column can
>   meet only this half.
>
> Training and validation are governed separately. `eligible=` replaces the
> rule for training only. A new switch, `validate_non_donors=False`, admits
> the flagged held-out purchases as validation targets. With
> `eligible=pd.Series(True, index=food.index)` and `validate_non_donors=True`
> the fit and its checks are those of base; only the fit ID differs, because
> the manifest carries the record. `manifest['options']['provenance']` counts
> the flagged purchases by `Derivation` key and by Site Q tail: all of them,
> those kept out of (or admitted to) training, and those kept out of (or
> admitted to) validation. It is written only when the reports hold one.
>
> Measured warm, holding out every fifth household of the sorted distinct
> ids (`np.sort(pd.unique(i))[::5]`):
>
> | fit (`market` default unless stated) | base `5b50bfdea` | round 1 `c0f859afe` | this PR |
> |---|---|---|---|
> | Niger 2018-19: observations / ratios | 23,973 / 4,382 | 21,557 / 3,834 | 21,557 / 3,834 |
> | Niger 2018-19, `market='country'`: ratios | 5,845 | 5,242 | 5,242 |
> | Niger, all waves, `country`: observations / ratios | 190,519 / 47,845 | 186,258 / 46,764 | 186,118 / 46,715 |
> | Mali, all waves, `country`: observations / ratios | 157,634 / 39,228 | 157,634 / 39,228 | 157,618 / 39,221 |
> | Burkina Faso, all waves, `country`: observations | 172,043 | 172,043 | 172,042 |
> | Uganda, all waves, `country`: observations | 121,002 | 121,002 | 120,996 |
> | Cote d'Ivoire / Guinea-Bissau / Togo, `country`: held-out labels | 90,288 / 38,044 / 33,762 | 87,163 / 37,375 / 32,977 | 87,163 / 37,375 / 32,977 |
>
> Niger 2018-19: the class half marks 15,014 purchases and Site Q none; 12,006
> are kept out of training and 3,002 out of validation. Across Niger's waves
> Site Q flags 203 purchases (100 high, 103 low): 140 of them trained the
> round-1 fit and 51 were held-out targets; now none. Mali, the review's
> case: Site Q flags 64 rows, 39 of them purchases (all high); 16 trained the
> round-1 fit and 9 were held-out targets (6 with a check ratio, 7 with
> `market='country'`); now 0 and 0, and the record counts 30 kept out of
> training and 9 out of validation. Burkina Faso (5 flagged purchases) and
> Uganda (10) move by one and six training rows. Against round 1, prices
> move in these four (Niger 33 of 456 rows; Mali 7 of 390; Burkina Faso 1 of
> 250; Uganda 4 of 869; relative tolerance 1e-5); against base, Niger's
> all-waves fit moves 45 of 456 prices and 135 of 2,984 conversions
> (`out/fws-fitcmp3.json`). Cote d'Ivoire, Guinea-Bissau, Senegal and Togo keep base's prices,
> conversions, observations and ratios; their fit ID changes, and in Cote
> d'Ivoire, Guinea-Bissau and Togo the held-out non-donor purchases are
> labelled `unknown`, not `held_out`: 3,125, 669 and 785 rows with this
> holdout. (The review counts 3,049, 618 and 746: its record's
> `excluded_from_validation` under its own holdout, `hh.unique()[::5]` in
> frame order, `evidence/scripts/metro.py:33`.)
> Senegal's one flagged purchase and Togo's two trained nothing at round 1.
> With both switches every one of the ten fits equals base's in prices,
> conversions, ratios and labels; only the fit ID differs.
>
> Read path: 0 hashes (Malawi's 26 tables move for #2031, below).
>
> **#2031 — one dtype, cold and warm.** (i) `household_roster.MonthsSpent` is
> declared `float`, `optional: true`: `Float64` in all 14 countries that
> serve it (Mali was `object` cold, `string` warm; Guinea-Bissau was `Int64`,
> and its test now pins `Float64` and whole months). A census found no value
> `pd.to_numeric` would blank. (ii) Malawi's producer writes the nine Module
> H answers that are text in 2010-11 and 2013-14 and numbers later as text in
> every wave, the form the cached all-waves read already served; a cold read
> now equals base's warm read exactly. A lone late-wave request
> (`plot_inputs(waves=['2019-20'])`) used to get `float64` and now gets text
> too; `pd.to_numeric` recovers every numeric cell. (iii) `_finalize_result`
> casts the `visit` level from `Int64` to `int64` where it holds no NA (10
> countries served `Int64` cold, `int64` warm). Cold == warm for all 65
> compared cells; base vs head moves dtypes only. Hashes: Malawi re-warms (26
> tables, 156 wave tables; `malawi.py` is a country module); nothing else.
>
> **#2184 — the work flags are Boolean everywhere.** `data_info.yml` declares
> `farm_work`, `SOB_work`, `wage_work` and `working_age` `bool`,
> `optional: true`; Nigeria's float 0/1 is now served `boolean` like every
> other country. `Feature('people_last7days')()` (1,810,067 rows, 13
> countries; and the issue's eight-country call, 850,934 rows) raised
> `ArrowInvalid` on `to_parquet` at base and now serializes. Nigeria moves in
> dtype only. 0 hashes.
>
> `household_characteristics` (which filters on `MonthsSpent`) is
> strict-equal base vs head in all 14 MonthsSpent countries. The pre-existing
> oracle in `tests/test_gh1190_selected_farm_carrier.py` changes with (ii):
> those nine columns are expected as their `str()`.
>
> **Merge note, `sweep/agw-ehcvm-malawi-20261221`.** That branch and this PR
> both edit `tests/test_gh1190_selected_farm_carrier.py` at the set closed by
> `...'inputs_ihps_v_draw_ea'}`. Keep both: close the set with the #2031
> names (`'_H_TEXT_ACROSS_WAVES', '_as_recorded_text'`), then add that
> branch's two `added |=` lines, `{'UNKNOWN_CROP', 'crop_source_fingerprint'}`
> and `{'P_CONDITION_NATIVE', 'p_condition_labels', '_native_conditions'}`.
> Whichever merges second applies it.
>
> Tests: `test_gh2016_metrology_provenance.py`, `test_gh2031_*.py` (three),
> `test_gh2184_work_flag_dtype.py`, and the Guinea-Bissau roster pin; mutants
> killed for each item (11 of 11 for round 2). Ledger:
> `.coder/ledger/sweep-framework-small-20261221.md` (§6 rulings, §7 round 2,
> the holdout recipe).
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft PR body B

> Resolves #1964, resolves #1085, resolves #1064. Addresses #2093.
> Stacked on PR A.
>
> **#1964 — `labels=` relabels the `crop` level.** `crop_production` and
> `plot_inputs` spell `j` as `crop` (`Index Info > level_aliases`), so
> `labels=` was silently ignored. It now relabels the declared alias through
> `_relabel_j`'s existing contract (`level=`, no summing): pass-through
> warned, a country without the column raises `LabelUnavailableError` and
> `Feature` drops it. With `labels='Aggregate'`: Nigeria and Malawi relabel;
> the eight EHCVM countries (and Tanzania's `plot_inputs`) have no Aggregate
> column and are now dropped, where they were served Preferred labels.
> Where a label column puts rows of two source crops on one key (the
> index, plus `u` where it is a column), `crop_production` and `plot_inputs`
> now serve them as one, by the maintainer's rulings of 2026-12-21
> (`lsms_library/_relabel_sum.py`): rows that agree in every column are a
> double entry, served once and stamped `::<table>::relabel-dedup`; rows that
> differ only in columns declared `additive: true` in `data_info.yml` are
> summed (`min_count=1`) and stamped `::<table>::relabel-sum` where two or
> more recorded values were added; any other group is left as the relabel
> served it, and meets `Feature`'s collapse. Four registered derivations,
> each with an `inputs` callable returning the rows before the merge;
> `attrs['labels_collisions']` counts and lists the groups per country,
> table and wave and rides through `Feature` (a new `_ATTRS_CARRIERS`
> entry). Measured cold in private roots against the parent commit:
> EthiopiaRHS `Aggregate` 2,965 groups, 125 served once, 510 summed, 2,330
> left (`Area_ha` differs); Uganda `plot_inputs` 69: 66 / 2 / 1; Nigeria
> `plot_inputs` 2: 0 / 1 / 1, so under `LSMS_GRAIN_STRICT=1` Nigeria is kept
> for `crop_production` and still dropped for `plot_inputs` (2010Q3 hh 40089,
> `Purchased` differs). Every frame without `labels=` (30) and every label
> frame with no repeated key (101) is frame-equal to the parent; 19 control
> frames of other tables too. Mali's wave columns (`2014-15`, ...) are
> presence markers (`x` / `---`), so its counts measure the marker, not a crop
> grouping; recorded in Mali's `CONTENTS.org`, and see below.
>
> **#1085 — `countries()` omits an entry symlinked out of the root.**
> `catalog._resolves_within` is the one containment predicate, used by the
> listing and by `Country()`. The shipped tree is unaffected (49 of 49
> entries resolve inside).
>
> **#1064 — the in-tree `s3_creds` is no longer S3 read access.** Read means
> the user-config `s3_creds`, the file `DVCFileSystem` is handed. The in-tree
> `s3_write_creds` rungs stay, documented as the acquisition exception. A
> clone with only in-tree reader + writer files now reports no access, so
> it cannot push (accepted by ruling, 2026-12-21). A valid WB key, whose
> unlock writes the user-config file, or a user-config `s3_creds` restores
> push access.
>
> **#2093 — the wheel ships the coverage snapshot.** A git-ignored copy of
> `.coder/coverage/latest.csv` is staged by `make package-snapshot` (run by
> `make build` and `publish.yml`), included explicitly by `pyproject.toml`,
> and checked after every build by `scripts/check_wheel_snapshot.py`.
> `ll.coverage()` falls back to it after the explicit, environment and
> checkout rungs. Verified with a real `poetry build` and an install into an
> empty directory: 2,768 cells, 38 countries; base raises
> `FileNotFoundError`. Not published. The CI installed-wheel smoke test the
> issue also asks for is a residual.
>
> Also: the Niger `CONTENTS.org` measurement of #2016; AGENTS.md
> corrections found by the #1964 measurement and a sentence on the merge;
> the crop section of `docs/guide/label-selection.md`, which said a relabel
> never sums;
> EthiopiaRHS, Mali and Uganda `CONTENTS.org` entries listing the groups served
> once. 0 hashes for everything in this PR (measured, with a positive
> control).
>
> Not changed here, and asked: `labels=` accepts Mali's presence-marker
> columns; EthiopiaRHS's and Uganda's `crop_production` left groups reach
> `Feature` on a repeated index without a warning, as before. Ledger: `.coder/ledger/sweep-framework-small-20261221.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Residual drafts (not filed)

1. **`labels=` accepts a presence-marker column** (from #1964). Mali's
   `harmonize_food` columns `2014-15`, `2018-19`, `2021-22` hold `x` / `---`.
   `crop_production(labels='2014-15')` serves 50,116 of 50,752 rows as crop
   `x` (`plot_inputs` 41,754 of 294,636), and the #1964 merge then sums or
   dedups different crops under `x`. Options: refuse a column whose targets
   are only such markers (`LabelUnavailableError`, Contract B), or leave it.
   The food tables use the same table; not measured here.
1b. **Left relabel groups served on a repeated index without a warning**
   (from #1964). EthiopiaRHS `crop_production` (`Aggregate`, 2,330 groups,
   5,138 rows; no plot level) and Uganda `crop_production` (2 groups, 4
   rows): `Feature` needs no alignment for these indexes, so nothing
   collapses or reports them, at base or head. The ruling's "keep today's
   loud collapse" assumed a collapse. EthiopiaRHS reaches a user this way
   only alone: beside another country `Feature` excludes it for its index
   shape (step `fws-drop1964`).
2. **Crop Aggregate curation** (from #1964). Malawi's Aggregate column labels
   only 47% of `crop_production` rows and 29% of `plot_inputs` rows (it was
   written for foods; `Maize`, `Beans`, `Cassava` pass through), Malawi
   serves a crop value `49` (an undecoded code), and no EHCVM country has a
   crop Aggregate column. A crop crosswalk would let `labels='Aggregate'`
   serve them.
3. **DVC CLI and the in-tree reader file** (from #1064). The `countries/.dvc/config`
   remote still names `credentialpath`, which the DVC CLI resolves inside
   the config tree when acquisition runs `dvc add` / `dvc push`. Whether
   acquisition still needs the in-tree reader file is not measured here.
4. **Installed-wheel smoke test in CI** (from #2093). `publish.yml` now checks
   the wheel's contents; it does not install the wheel into an empty
   directory and call `ll.coverage()`. The issue's third bullet (an ongoing
   installed-wheel check, and never presenting a declaration-only refresh
   as measured readiness) stays open. Also §6 Q2 (cwd before packaged).
5. **`pip install git+...` builds** (from #2093). A build that does not run
   `make package-snapshot` (a direct `poetry build`, or a VCS install) ships
   no snapshot and nothing checks it; `ll.coverage()` then raises as before.
6. **`visit` where Feature fabricates it** (from #2031). The head census
   ran `Feature('interview_date')` over the countries that carry `visit`:
   595,128 rows, `visit` int64, 0 nulls. For a country without the level,
   `Feature` fabricates it (`fabricate_missing_levels`), and that level's
   dtype in a mixed stack was not measured.

### Draft close comments

- **#2016**: "Resolved by PR A (`4eb1cf2ea`, round 2 `fc15025b2`; the Niger
  `CONTENTS.org` record follows in PR B). `Metrology.capeau_dercon` applies
  both halves of the #2147 donor rule to its default evidence: a non-donor
  `Derivation` class, and a quantity Site Q flags in either tail, per
  country. `eligible=` overrides training; `validate_non_donors=True` admits
  them to validation; the manifest counts the exclusions by key and by tail.
  Niger 2018-19: 15,014 non-donor purchases, observations 23,973 -> 21,557.
  Mali: Site Q flags 39 purchases, 16 of which trained the fit and 9 were
  validated; now none. Cote d'Ivoire, Guinea-Bissau, Senegal and Togo keep
  their prices, conversions and ratios. With both switches every fit equals
  base's. 0 hashes. Sue (framework-small owner)"
- **#2031**: "Resolved by PR A (`5449b1770`). MonthsSpent is canonical
  `Float64` in all 14 countries; Malawi's nine Module H answers are text in
  every wave (cold == base warm); the `visit` level is `int64` on both reads
  in all ten visit countries. Cold == warm for 65 cells; dtype-only moves.
  Malawi re-warms (`malawi.py`). Sue (framework-small owner)"
- **#2184**: "Resolved by PR A (`c0f859afe`). The four flags are canonical
  `bool`; Nigeria's 0/1 is served `boolean`; the 850,934-row ISA stack
  serializes. 0 hashes. Sue (framework-small owner)"
- **#1964**: "Resolved by PR B (`8a0e4a9e6`, placed by `5c785ed4b`; the
  merge `f5a3c8d0f`). `labels=` relabels the `crop` level under the #787
  contract; Contract B for countries without the column. Rows the relabel
  puts on one key are served once (identical), summed (differ only in
  additive columns) or left, by the 2026-12-21 rulings; EthiopiaRHS 125 /
  510 / 2,330, Nigeria `plot_inputs` 0 / 1 / 1. 0 hashes. Follow-ups:
  <residual 1>, <residual 1b>. Sue (framework-small owner)"
- **#1085**: "Resolved by PR B (`b789ddbb3`), ruling (a). One predicate,
  `catalog._resolves_within`, for listing and constructor. Sue
  (framework-small owner)"
- **#1064**: "Resolved by PR B (`a48e54d31`). The in-tree reader rung is gone
  from `permissions()`; the in-tree writer rungs remain as the acquisition
  exception. Sue (framework-small owner)"
- **#2093** (after residual 4 is filed): "Addressed by PR B (`a34e352b5`):
  the wheel ships the snapshot and `ll.coverage()` reads it from an install
  (verified with a real build and an empty-directory install). The CI
  installed-wheel check continues in <residual 4>. Sue (framework-small
  owner)"

## §7 PR A, round 2: the review of #2235 at `c0f859afe`

Review: dispatch `db306bb8`, REQUEST_CHANGES
(`/global/scratch/users/ligon/sucoder-dispatch/db306bb82f894f039762e82ae4dce71d/evidence/review.md`).
The fixes are new commits on `sweep/agw-framework-small-20261221`, on top of
`c0f859afe`; nothing was rebased or amended.

### The rulings, verbatim

Lane brief (`lane-framework-small-20261221.md`), item 1, maintainer ruling of
2026-12-21:

> **#2016 (AgWelfare).** `Metrology.capeau_dercon` should, BY DEFAULT,
> exclude purchase rows whose amount was estimated from other households,
> from both training and purchase-validation checks. This is the #2147 donor
> rule: `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` /
> `PURCHASE_GAP_DONOR_CLASSES`.
>    - Use the existing registry; do not copy it.
>    - `eligible=` can override.
>    - The manifest counts the exclusions.
>    - Measure Niger 2018-19: rows excluded and how the fit moves. Show other
>      countries' fits are unchanged where no flagged rows exist.
>    - Expected 0 cache hashes: confirm with a no-op probe.

Round 2, maintainer rulings of 2026-12-21 on findings 2 and 3, as relayed by
the coordinator:

> 2. **Finding 2: a ruling (2026-12-21).**
>    - The validation exclusion is **independent of `eligible=`**, which is
>      base's division of labour: `eligible=` governs training only.
>    - Estimated, non-donor purchases stay out of validation regardless. Add a
>      separate switch, e.g. `validate_estimated=True`, to admit them; name it
>      as you see fit and say what you chose.
>    - Update the guide and the docstring.
>    - Test the narrowing mask (the reviewer's `narrow.py` case) and the
>      switch.
>    - The record counts both.
> 3. **Finding 3: a ruling.** Carry the Site Q half of the #2147 donor rule.
>    By default, also exclude purchases whose quantity Site Q flags, in either
>    tail (`quantity_audit.implausible_quantities`, the predicate the rung
>    calls), from training AND validation. Count them in the record. Mali: 64
>    flagged; give your measured in-fit and validation counts.

The #2031 rulings (lane brief item 2) and #2184's are in §6.

**The switch is `validate_non_donors=False`.** It is named for the rule, not
for "estimated" amounts: it also admits a purchase whose quantity Site Q
flags, and a flagged quantity is not an estimate. It must be a `bool`
(`TypeError` otherwise), so a mask passed by mistake cannot read as `True`.

### The holdout recipe

Every Niger and Mali number in this ledger, both rounds, holds out every
fifth household of the SORTED distinct ids:

```python
ids = food.index.get_level_values('i').astype(str)
holdout = pd.Series(np.isin(ids, np.sort(pd.unique(ids))[::5]), index=food.index)
```

The guide's example, `households.unique()[::5]`, takes households in frame
order and gives other numbers (the review: Niger 2018-19 observations
24,878 -> 22,509 with it, against 23,973 -> 21,557 here). The guide's example
is not changed: it illustrates the argument, not this measurement.

### Findings and commits

| finding | commit | change |
|---|---|---|
| 1 (high) | `496839388` | `test_gnb_2021_wave.py` pins `Float64` and whole months; docstring; `Guinea-Bissau/_/CONTENTS.org` names the ruling that closes its `Int64` line; AGENTS.md's id_walk limit (3) states the post-#2031 dtypes |
| 2 (ruling) | `fc15025b2` | `eligible=` governs training only; `validate_non_donors=False` governs validation; guide and docstring; the review's narrowing mask is a test |
| 3 (ruling) | `fc15025b2` | Site Q, both tails, judged per country, kept out of training and validation; counted by tail |
| 4 | `fc15025b2` | `unit=None` test: a flagged litre purchase must not make its good's kilogram purchases disagree on a native unit's dimension (kills M2016-r1) |
| 5 | `55d2b3cfc` | Malawi `CONTENTS.org`: a lone late-wave `plot_inputs` read serves the H answers as text too |
| 6 | this commit | this ledger, the rulings above, the holdout recipe |
| nit, `visit` note | `4e47b8a1c` | `data_info.yml`'s `food_acquired` `visit` note |
| nits, guide | `fc15025b2` | "suspect lot" (15,014 ⊇ 12,227); the no-`Derivation` clause |
| nits, body | PR body below | CIV/GNB/Togo labels; title; 1,810,067 rows / 13 countries |
| 8 | PR body below | the resolution for `sweep/agw-ehcvm-malawi-20261221` |

The stale-pin sweep (finding 1) repeated the review's: `grep -rln` over
`tests/` for `MonthsSpent`, the four work flags, the nine Malawi H columns,
`_seed_acquisition_block`, `_H_TEXT`, `malawi1190_source_baseline`, and a
quoted `'visit'` beside `Int64`/`int64`/`dtype`. No other pin names the old
dtypes. The whole suite on the development-merged tree (below) is the
check that does not depend on a grep.

**Why finding 1 slipped.** The test carries `requires_s3`. Round 1's
whole-suite run was data-free (`-m "not requires_s3"`), and its targeted
runs chose files by topic (roster, `interview_date`, schema), not by a grep
for the column. Round 2's whole-suite run has no marker filter.

### What round 2 measures

Warm, in private roots (`fws-base-a` built at `5b50bfdea`), the same frame
and holdout at `c0f859afe` (`fws-fit2-old`) and at `fc15025b2`
(`fws-fit2-new`), `scripts-fws/fit2016r2.py`, comparison
`scripts-fws/fitcmp2.py` (`out/fws-fitcmp2.json`).

Site Q's verdict is per country, both tails, on the whole `food_acquired`
frame the fit receives. "Trained" is evaluation `in_fit`; "targets" are
held-out purchases labelled `held_out`; the record is
`manifest['options']['provenance']`.

| fit | Site Q rows high / low | purchases high / low | round 1: trained / targets | now | record: out of training / out of validation, by tail | prices moved |
|---|---|---|---|---|---|---|
| Niger 2018-19 (both markets) | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 12,006 / 3,002) | none |
| Niger, all waves, `country` | 119 / 110 | 100 / 103 | 140 / 51 | 0 / 0 | 74, 78 / 26, 25 (with the class half: 12,090 / 3,118) | 33 of 456 |
| Mali, all waves, default | 64 / 0 | 39 / 0 | 16 / 9 (6 with a ratio) | 0 / 0 | 30 / 9 | 11 of 70,895 |
| Mali, all waves, `country` | 64 / 0 | 39 / 0 | 16 / 9 (7 with a ratio) | 0 / 0 | 30 / 9 | 7 of 390 |
| Burkina Faso, `country` | 3 / 2 | 3 / 2 | 1 / 1 (0 with a ratio) | 0 / 0 | 2, 2 / 1, 0 | 1 of 250 |
| Uganda, `country` | 12 / 5 | 9 / 1 | 6 / 0 | 0 / 0 | 9, 0 / 0 | 4 of 869 |
| Cote d'Ivoire, `country` | 0 / 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 0 / 3,125) | none |
| Guinea-Bissau, `country` | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 0 / 669) | none |
| Senegal, `country` | 0 / 1 | 0 / 1 | 0 / 0 | 0 / 0 | 0, 1 / 0 | none |
| Togo, `country` | 1 / 1 | 1 / 1 | 0 / 0 | 0 / 0 | 1, 1 / 0 (class half: 0 / 785) | none |

No purchase is in both halves in any of these fits (`siteq_and_class` 0).
`excluded_from_eligible` counts the flagged purchases that would otherwise
have been handed to the estimator: not held out, and a valid, unblocked,
unconflicted report (`admit` in `fit_food`). The estimator itself still
drops a row without a positive amount, quantity and complete key, so
`observations` is the effect on the fit (Mali: 30 counted, 16 had trained).
Cote d'Ivoire's 15,769 withheld purchases have no amount, so none is a
candidate and the count is 0; all 3,125 held out are counted under
validation. Round 1 to round 2 moves only the fits with a flagged purchase
that trained or was a target: Niger all waves, Mali (both markets), Burkina
Faso and Uganda. With `eligible=` everyone and
`validate_non_donors=True`, all ten fits with a base pickle equal base's in
prices, conversions, ratios, evaluation and check status (fit ID aside);
`scripts-fws/fitcmp2.py`, `out/fws-fitcmp2.json`.

### Tests, mutants, hashes

- `fws-a2016t2` (the round-2 patch on `55d2b3cfc`, byte-identical to
  `fc15025b2`'s files): `test_gh2016_metrology_provenance.py`,
  `test_metrology_reader.py`, `test_metrology_provider.py`,
  `test_capeau_dercon.py`, `test_food_iu_ladder.py`, `test_food_iu_api.py`,
  286 passed.
- Mutants (`scripts-fws/mut2016r2.py`), 11 of 11 killed:
  M2016-r1-flagged-vote-on-dimension (the review's), -r2-flagged-held-out-validated,
  -siteq-not-carried, -siteq-high-tail-only, -siteq-pooled-across-countries,
  -siteq-training-only, -validation-recoupled-to-eligible, -switch-ignored,
  -eligible-does-not-replace-training, -validation-count-on-wrong-mask,
  -switch-not-type-checked.
- Hash probe (`fws-hpr2`): `fc15025b2` against base `5b50bfdea`, table 26 of
  559 and wave 156 of 2,345 (all Malawi), `btf` 0 of 45, `fwimp` 0 of 38,
  as in round 1; against `c0f859afe`, 0 / 0 / 0 / 0. No-op controls inside
  `_provenance` and `_implausible_quantity`: 0 / 0 / 0 / 0. Positive control
  (`df_data_grabber`): 559 / 2,315 / 45 / 11.
- Merge-tree of `fc15025b2` with GitHub development `05f3ea86f` (the merge
  of #2239, after #2233 and #2227; still development's head on 2026-12-21
  late evening, read with `gh api` before this commit): clean.
- Whole suite, no marker filter, on `fc15025b2` merged with development
  `05f3ea86f` (step `fws-fullA-dev`, `-n 4 --dist=loadfile`, cold private
  root, 1 h 52 min): 24,720 passed, 3,000 skipped, 8 xfailed, 1 failed. The
  failure is `test_table_structure.py::TestCachePopulation::test_at_least_one_country_has_cached_data`,
  which fails by design when the data root holds no parquet and the run has
  not opted into cold mode (GH #703); it reads no code this PR touches, and
  for the same reason that module's 456 structural `(country, table)`
  checks were skipped. `test_gnb_2021_wave.py` (finding 1) on the same tree,
  `-rA` (step `fws-gnbA2`): 30 passed, none skipped,
  `test_a_two_wave_roster_keeps_2018s_whole_months` among them.
- The round-2 review (`731fa738`, APPROVE on `fd40ed6ab`) built the merge
  with the later development `568143654` and found it clean; #2235 merged
  as `98a72e59d`. Four of its mutants survived (N1, N3, N4, N5: the Site Q
  reference without the produced or the held-out reports, and the record's
  counts). The follow-up branch `sweep/framework-small-fu-20261222` adds
  three tests to `test_gh2016_metrology_provenance.py`, and step `fws-fu1`
  (on `98a72e59d`) kills all four with the review's own strings, and a
  fifth, every held report out of the reference (`scripts-fws/mutfu2016.py`).
  The #2016 file with the Metrology reader and provider files: 72 passed.

### Questions for the maintainer (round 2), answered 2026-12-22

Both were answered on 2026-12-22, and the code stands as built. The answers
as the merged PR #2235's body records them (relayed through the
coordinator; the review brief `review-2235-r2.md` gives the same two):
"One switch, `validate_non_donors`, governs both halves in validation, as
built. A caller's `eligible=` replaces the training rule for both halves,
Site Q included, as built; what it admits is counted in the record." The
questions as asked:

1. **One switch for both halves.** `validate_non_donors=True` admits to
   validation both a purchase whose `Derivation` class is a non-donor and one
   whose quantity Site Q flags. Finding 2's ruling named the first ("estimated,
   non-donor purchases"); finding 3's put Site Q under the same default. Built
   as one switch, because they are the one #2147 donor rule and the rung
   applies them together. Should Site Q have its own?
2. **`eligible=` re-admits Site Q's purchases to training.** A supplied mask
   replaces the rule for training, both halves, as the lane ruling's
   "`eligible=` can override" reads; the record counts what it admits
   (`admitted_by_eligible`, by key and by tail). Finding 3's ruling says
   "from training AND validation" by default and does not say whether the
   mask should override Site Q too. Keep, or always keep Site Q's flagged
   purchases out of training?

---

## Appendix: every #1964 group served once (identical rows), by source crops

For the maintainer's ruling of 2026-12-21 (identical groups are a double
entry), kept so it can be revisited. Cold, `f5a3c8d0f`, from
`out/fws-cmp1964b/cmp.json` (`pairs`, with the per-wave split); the per-group
keys are in `out/fws-mc-head/meas.json` (`record.deduplicated_groups`).
"Compared" is every served column but `Derivation`; `u` is part of the key.
Classification: **no pair is two forms of one crop** (no shelled / unshelled
or on-the-cob pair is identical anywhere; Nigeria's two form pairs differ).
Every pair is different crops in one group: EthiopiaRHS's cereals bucket,
Uganda's `Other Fruits`; in Mali the "group" is the wave column's presence
marker `x`, so any two crops of one plot can meet.

**EthiopiaRHS `crop_production`, `Aggregate`** (125 groups; key `i, t, v, j, u`; compared: `Quantity`, `Area_ha`):

Barley / Wheat 45; Barley / Maize 31; Maize / Sorghum 24; Barley / Sorghum 12; Maize / Wheat 8; Barley / Sorghum / Wheat 3; Barley / Maize / Sorghum 1; Barley / Maize / Wheat 1.

**Mali `crop_production`, `2014-15`** (229 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 27; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 8; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Arachide / Haricots secs / Mil 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Banane douce / Mangue / Noix de cajou 2; Concombre / Gombo / Riz 2; Coton / Mil 2; Goyave / Mangue 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Coton / Mil 1; Arachide / Haricots secs / Mil / Voandzou 1; Arachide / Haricots secs / Sorgho 1; Arachide / Voandzou 1; Aubergine / Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Aubergine / Gombo 1; Aubergine / Haricot vert 1; Aubergine / Oignon 1; Aubergine / Piment 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mandarine / Mangue / Noix de cajou 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Goyave / Mangue 1; Citron / Goyave / Mangue / Noix de cajou / Orange 1; Citron / Mangue 1; Citron / Mangue / Orange 1; Coton / Haricots secs 1; Courge, Courgette / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Gombo / Voandzou 1; Goyave / Jujube / Mangue 1; Goyave / Mangue / Papaye 1; Haricot vert / Maïs 1; Haricots secs / Melon / Mil 1; Igname / Maïs 1; Lime mexicaine / Mangue 1; Mandarine / Noix de cajou 1; Mangue / Orange / Plantain 1; Maïs / Riz 1; Melon / Pastèque 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `crop_production`, `2018-19`** (217 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 28; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 9; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Arachide / Haricots secs / Mil / Oseille 4; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Banane douce / Mangue / Noix de cajou 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Citron / Mangue 2; Concombre / Gombo / Riz 2; Gombo / Oseille 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Haricots secs / Sorgho 1; Arachide / Oseille 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Mangue / Noix de cajou / Orange 1; Citron / Mangue / Orange 1; Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Haricot vert / Maïs 1; Haricots secs / Oseille 1; Igname / Maïs 1; Mangue / Orange / Plantain 1; Maïs / Riz 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Oseille 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `crop_production`, `2021-22`** (224 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 27; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 9; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Arachide / Haricots secs / Mil / Oseille 4; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Banane douce / Mangue / Noix de cajou 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Citron / Mangue 2; Concombre / Gombo / Riz 2; Gombo / Oseille 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Haricots secs / Sorgho 1; Arachide / Oseille 1; Aubergine / Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Aubergine / Gombo 1; Aubergine / Haricot vert 1; Aubergine / Oignon 1; Aubergine / Piment 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Mangue / Noix de cajou / Orange 1; Citron / Mangue / Orange 1; Courge, Courgette / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Haricot vert / Maïs 1; Haricots secs / Melon / Mil 1; Haricots secs / Oseille 1; Igname / Maïs 1; Mangue / Orange / Plantain 1; Mangue / Papaye 1; Maïs / Riz 1; Melon / Pastèque 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Oseille 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `plot_inputs`, `2014-15`** (79 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Fonio / Voandzou 1; Gombo / Sésame 1; Haricots secs / Oseille verte 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1; Oseille verte / Voandzou 1.

**Mali `plot_inputs`, `2018-19`** (76 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Gombo / Sésame 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1.

**Mali `plot_inputs`, `2021-22`** (76 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Gombo / Sésame 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1.

**Uganda `plot_inputs`, `Aggregate Label`** (66 groups; key `i, t, v, plot_id, input, j, season, input_obs, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Value_purchased`, `Improved`):

Avocado / Pawpaw 60; Avocado / Pineapple 5; Pawpaw / Pineapple 1.

Uganda `crop_production` and Nigeria (both tables): no group served once.
