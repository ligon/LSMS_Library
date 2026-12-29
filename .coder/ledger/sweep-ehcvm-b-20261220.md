# Prior-Art Ledger — sweep EHCVM-B 2026-12-20 (#1736, #1958, #1731, #2159)

> Lane EHCVM-B (Togo, Benin, Guinea-Bissau, Senegal; the EHCVM shocks items).
> Branch `sweep/ehcvm-b-20261220`, base `04325397a`.  Brief:
> `/global/scratch/users/ligon/tmp/sue-compute/tasks/lane-ehcvm-b-20261220.md`.

**Search tier used:** ripgrep + git floor.  The `gitnexus` MCP server failed to
connect this session (CLAUDE.md, "GitNexus is OPTIONAL"); call sites were swept
with `rg`, as reported below.

## §1 Task, restated

Four queue items, in order:

1. **#1736** -- Togo and Benin `_/plot_features.py` country concatenators must
   refuse a declared wave with no parquet, and two stale Togo comments be fixed.
2. **#1958** -- the GH #1917 occurrence rule (A3: a `shocks` row is served when
   the occurrence answer is Yes, or any follow-up asked only of experienced
   shocks is recorded) for Togo, Benin, Guinea-Bissau, Senegal and Cote
   d'Ivoire (`Experienced`, `Rank` in 2018 / 2018-19, `Year` / `Month` in
   2021-22).  Cote d'Ivoire: only its `shocks` files.
3. **#1731** -- each 2021-22 option-25 ("Autre stratégie") hook calls
   `ehcvm.derive_coping_autre_rank` and stamps
   `<C>::shocks::code25-rank-inferred`, registered in `_/derivations.yml`.
4. **#2159** -- ruling 3 of #1983: the 14 YAML mappings that serve `Manquant`
   as a value serve NA; `Non-concerné` is kept and recorded.

Stretch (#1598 / #1727 / #1965, `ehcvm.py`): not started; see §6 and the report.

## §1a Reconciliation against development (`04325397a`)

| issue | state on base | evidence | action |
|---|---|---|---|
| #1736 | **resolved** | PR #2172 (merge `422b30193`): `a6acc0933` Togo, `2d329a6ad` Benin; test `tests/test_togo_benin_plot_concatenator_refusal.py`; stale comments fixed in `Togo/2021-22/_/plot_inputs.py` and `Togo/_/categorical_mapping.org` | no code; close comment drafted below |
| #1958 | **resolved except Cote d'Ivoire** | PR #2172: `2840c092d`, `7f0d46bd7`, `d930b2f94`, `000485b3c`; Togo/Benin/GNB/Senegal CONTENTS 2026-12-18 entries | CIV done here (2018-19 in full; 2021-22 provisional, §6 Q1); narrowing draft reissued below |
| #1731 | **resolved except Cote d'Ivoire** | PR #2172 (Togo, Senegal); Benin, GNB, Mali, Niger were already on the shared helper | CIV done here; narrowing draft below |
| #2159 | open | -- | 14 mappings flipped here; the "kept" record is §6 Q2 |

The two narrowing drafts in `.coder/ledger/sweep-ehcvm-shocks-20261218.md`
(end of file) were never posted: #1958 and #1731 carry no comment from
2026-12-18 onward, and #1736 is still OPEN.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `experienced_shocks`, `mark_coping_grid` | `countries/{Niger,…}/_/<c>_shocks.py` | the #1917 rule; body identical across seven countries | `tests/test_gh1917_ehcvm_shocks_occurrence.py`, `tests/test_gh1958_ehcvm_shocks_occurrence.py` | reuse: CIV module is Niger's body byte for byte |
| `shock_events.shock_component`, `any_recorded`, `recorded` | `lsms_library/shock_events.py` | year/month decode, counted out-of-range (GH #1957) | yes | reuse |
| `ehcvm.derive_coping_autre_rank`, `coping_autre_rank_key`, `inputs_coping_autre_rank` | `lsms_library/ehcvm.py:1775` ff. | option-25 position, key, registry inputs | `tests/test_gh1562_coping_build.py` | reuse |
| `ehcvm.coping_set_from_grid` | `lsms_library/ehcvm.py` | 2018-19 coping set | yes | reuse (unchanged) |
| `_formatting_leaf.load_callable` | `lsms_library/_formatting_leaf.py` | load a country-module callable from a wave hook | yes | reuse |
| YAML `mapping:` dict | `local_tools.df_data_grabber` (`f.get(x, x)`) | value relabel; `null` serves NA | precedent `Niger/2014-15` Age (#2073) | reuse |

## §3 Definitions & conventions in force

- THE RULE (#1917): `lsms_library/data_info.yml`, `Experienced` column prose
  (~l.971-1008).  Follow-ups not served count (ruling 2026-12-11, item 4).
- Option 25 beside three ranked strategies: Togo/Niger key the row although the
  option has no slot; Mali does not (prior ledger §6).  CIV follows Togo.
- Missing codes: `docs/guide/missing-codes.md`; tier A generated
  (`_/missing_codes_tier_a.yml`, `role: decode|keep`), tier B curated
  (`_/missing_codes.yml`, decisions decode only).

## §4 Invariants & assumptions

- EHCVM: `i: [grappe, menage]`, `v: grappe` (CLAUDE.md, gotchas).
- CIV 2021-22 ids `E2_<grappe><menage:03d>`, `None` where the file has no
  menage (`CotedIvoire/2021-22/_/mapping.py:i`).
- The rule raises on an unfollowed ("new") row with a blank or repeated key;
  it never drops one silently.
- A country `_/*.py` edit moves every table hash of that country; a wave
  `data_info.yml` / `mapping.py` edit moves that country's hashes too
  (CLAUDE.md, "Derived Values", `binp:` loop).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| CIV occurrence rule | reuse (copy of Niger's body, test-pinned identical) | the identity test is the house pattern; one-module design question is §6 of the prior ledger |
| CIV 2021-22 occurrence vocabulary | YAML `mapping: {1: Oui, 0: Non}` | keeps `OCCURRENCE == {'oui','non'}` like every other EHCVM module; `s14bq02` is unlabelled |
| CIV option 25 | reuse shared helper | #1731 |
| Manquant -> NA | YAML `null` | #2073 precedent |

## §6 Open questions for the human

**Q1. Cote d'Ivoire 2021-22 `shocks`: which row of a damaged key is the household's?**  *(blocks the rest of #1958 for CIV)*

- *Finding.*  Under the A3 rule 2021-22 would serve 15,473 reported shocks
  instead of 7,588 followed-up ones.  The rule refuses: of the 7,885 rows it
  would add, **31 have no complete (i, Shock) key** (no `menage`) and **66
  share a key with another served row** (61 keys among all A3 rows, 135 rows;
  57 of the 61 differ in content, mostly `s14bq03`).  Probe: raw
  `s14b_me_civ2021.dta`, step `ehb-probe-civ`
  (`/global/scratch/users/ligon/tmp/sue-compute/out/ehb-probe-civ/civ_shocks_2021.json`).
  168 households carry the 22-row block two or more times (CONTENTS l.1131).
- *What was done, provisionally.*  The hook keeps base's followed-up filter and
  runs the rule on those rows: they gain `Experienced`, `Year`, `Month`; no row
  is added; the served set is base's.  This is not a ruling; it keeps the
  schema's `Experienced` non-empty in 2021-22 (Site B) without choosing rows.
- *Options.*
  (a) keep the provisional state (cost: 2021-22 incidence stays a false fall
  against 2018-19's 15,762, now wider than before, since 2018-19 gained 1,984);
  (b) drop the 31 key-less rows with a count and collapse repeated blocks by a
  documented rule (e.g. the block whose `vague` agrees with the cover), then
  serve A3 (cost: a rule no document states; one CIV re-warm);
  (c) serve A3 with the repeated keys disambiguated by a block number level
  (cost: index change for one wave of one country).
- *Recommendation.*  (b) with the cover's `vague` as the tie-break, counted and
  registered as a derivation; but it needs the maintainer, since "no document
  says which row is right" (CONTENTS l.1131).

- **RULED (maintainer, 2026-12-20): (b).**  The ruling: drop the 31 key-less rows, counted; where a
  household's block repeats, keep the block whose `vague` agrees with the household's cover; register both
  (a deletion entry at `rows: 0` with an inputs callable, and the tie-break); then serve A3.  Count what the
  tie-break cannot settle; if anything stays undecided, stop and write it up.
- **Outcome: stopped, undecided.**  Raw probes on job 43587494 (steps `ehb-probe-civ-hh`,
  `ehb-probe-civ-keys`; outputs `out/ehb-probe-civ-hh/civ_hh.json`, `out/ehb-probe-civ-keys/civ_keys.json`):
  - The cover `s00_me_civ2021.dta` is clean: 13,693 households, one `vague` each (1 or 2), no blank or
    repeated key.
  - Households (block-definition free: how many of a household's rows carry the cover's `vague`): 168 hold
    the 22-row block 2-9 times.  **Settled 22** (exactly one block, 22 rows, carries the cover's `vague`; the
    other block's `vague` is blank).  **Undecided 146**: 128 where every row carries the cover's `vague`, 2
    where more than one block does, 14 where no row does (blank `vague`), 2 with no cover row.
  - On the rows A3 would serve (`s14bq02 == 1` with a `menage`: 15,404), 61 (household, shock) keys hold 135
    rows.  Settled 4: 1 by the tie-break, 3 because the candidate rows are identical.  **Undecided 57 keys,
    127 rows, 30 households**: every row carries the cover's `vague` and the rows differ, in `s14bq03`
    (the date; 54 keys, and the only difference in 10) and in the effect and coping answers.  42 of the 57
    involve an unfollowed (new) row; 15 are followed-up rows only, which core's audited collapse already
    resolves today by the most complete row.
  - Key-less: 69 reported shocks have no `menage` (31 unfollowed, the ruling's count; 38 followed, which
    core's collapse already deletes as NaN keys).
  - So no code changed: 2021-22 keeps the provisional followed-up rows.  Written up in
    `CotedIvoire/_/CONTENTS.org` (the 2026-12-20 section).

**Q1b. (new, for the maintainer) The 57 keys the `vague` tie-break cannot settle.**

- *Options.*
  (i) Extend core's rule.  Before the occurrence rule, the hook reduces each undecided key to its most
  complete row (`country.most_complete_row`, the selector core's audited collapse already applies to the 15
  followed-only keys).  Then drop the 69 key-less rows.  Both steps are counted and registered (a selection
  entry and a deletion entry), and A3 is served.  Cost: a choice no CIV document states, though it is the
  library's own; a reported shock that shares a key with a followed-up row loses to it.
  (ii) Drop the 57 keys (127 rows), counted and registered as a deletion.  Cost: 15 keys served today are
  lost.
  (iii) Serve A3 only for households with one block or a settled block (13,494 + 22), and keep the 146 others
  on followed-up rows.  Cost: one wave served under two rules.
  (iv) Keep the provisional state.
- *Block level against key level (the ruling is at block level).*  In the 128 households where every row
  carries the cover's `vague`, nothing but file order tells the blocks apart, so option (i), which works at
  the key level, would serve the union of the blocks' reported shocks.  Recounted with the household classes of
  `ehb-probe-civ-hh` (step `ehb-probe-civ-q1b`, `out/ehb-probe-civ-q1b/civ_q1b.json`):

  | households | with a reported shock | rows A3 would serve | colliding | not colliding |
  |---|---|---|---|---|
  | one block (13,494) | 7,745 | 15,053 | 0 | 15,053 |
  | settled: one block carries the cover's `vague` (22) | 13 | 21 | 2 | 19; the ruling drops 3 (none followed up) |
  | every row carries it (128) | 90 | 310 | 127 | 183 |
  | no row carries it (14) | 9 | 16 | 4 | 12 |
  | several blocks carry it, not all (2) | 2 | 3 | 2 | 1 |
  | no cover row (2) | 1 | 1 | 0 | 1 |
  | **undecided, total (146)** | **102** | **330** | **133 (60 keys)** | **197** |

  Of the undecided rows, 169 are followed up (served today) and 161 are not.  The 197 non-colliding rows are
  the union question: under (i) each is served even though it may come from the "wrong" block.
- *Recommendation.*  (i): it is the rule core already applies to this wave's followed-up collisions.  10 of
  the 57 differ only in the date.  If the maintainer reads the ruling as block-level (one block per household),
  (iii) is the faithful form, and the 146 households need a block rule of their own (file order, or the most
  complete block).

**Q2. Where is "Non-concerné is kept" recorded?**  *(#2159's second half)*

- *Finding.*  #2159 asks for "a tier-B `keep` record in the country's
  `_/missing_codes.yml`".  The curated schema has no keep decision (a decision
  decodes), and `missing_codes._load_country` refuses a curated decision on a
  code the generated table already holds ("a labelled code is tier A and lives
  in the generated table, never in the curated one").  The generated tier-A
  tables already hold that record: every `s14q04*` / `s14bq04*` with code 4
  (`skip`), and CIV 2018-19's `.d`, is `role: keep` in Benin, Burkina Faso,
  Cote d'Ivoire, Mali, Niger, Senegal and Togo (Guinea-Bissau's Portuguese
  `Não abrangido` has no generated entry).
- *Options.*  (a) accept the generated `role: keep` as the written record, and
  say so in each CONTENTS (0 hashes); (b) add a curated `keep` role to
  `missing_codes.py` (corpus-wide cold re-warm: `load_decisions` is in every
  build fingerprint; plus one re-warm per country whose file changes).
- *Recommendation.*  (a).  Not done here beyond this note: the lane may touch
  only the Mali/Niger mappings for #2159.
- **RULED (maintainer, 2026-12-20): (a).**  Done: a dated note beside the shocks section of each EHCVM
  country's CONTENTS (Togo, Benin, Senegal, Burkina Faso, Guinea-Bissau new sections; Mali, Niger and Cote
  d'Ivoire inside this lane's 2026-12-20 entries).  Each note names the generated `role: keep` entries.
  Guinea-Bissau's records the gap: `Não abrangido` is not a tier-A phrase, so neither wave has a generated
  entry.  CONTENTS is not a build input (0 hashes, measured below).

**Q4. A fifteenth `Manquant` mapping that #2159's census missed: Niger 2011-12 shocks `9.0: False`.**

- *Finding.*  `Niger/2011-12/_/data_info.yml` reads the English file
  `ecvmachoc_p1_en.dta`, whose `ms11q04a/b/c` carry an UNLABELLED code 9 on 5
  rows each (15 cells), and maps `9.0: False` ("unchanged").  The French file
  `ecvmachoc_p1.dta` labels the same code `manquant` (5 rows each), and the
  generated tier-A table records `ms11q04a/b/c` code 9 as `missing`.  So 15
  cells serve "missing" as False.  The #2155 census matched on the label text
  and so did not see a numeric key.  Probe: step `ehb-probe-ner2011`,
  `/global/scratch/users/ligon/tmp/sue-compute/out/ehb-probe-ner2011/niger2011.json`.
- *Size of the class.*  `rg` over every `*/*/_/data_info.yml` for a numeric
  key mapped to `False` or `Other`: 40 lines in 11 files.  Of these, the
  EHCVM / ECVMA family (Benin, Burkina Faso, Cote d'Ivoire, Guinea-Bissau,
  Mali, Niger, Senegal, Togo) holds exactly these three (Niger 2011-12,
  lines 156, 163, 170).  The other 37 are in pre-EHCVM surveys (Azerbaijan
  1995, China 1995-97, Ethiopia 2011-12, EthiopiaRHS 1994a, GhanaLSS 1991-92
  and 1998-99, Guyana 1992, Kosovo 2000, Pakistan 1991, South Africa 1993),
  where ruling 3 does not reach.  They were not inspected; most are plainly
  a "No" code mapped to `False`.
- *Not changed*: the lane may touch only the 14 named mappings, and the issue
  names 14.  Ruling 3's text ("wherever a mapping serves it as False or
  Other") reads as covering it.
- *Options.*  (a) flip the three `9.0: False` to `9.0: null` (15 cells
  False -> NA; Niger re-warm, already paid by this PR's Niger edits, so no
  extra hash cost if bundled); (b) leave it.
- *Recommendation.*  (a), in this PR, if the maintainer agrees that ruling 3
  covers it.
- **RULED (maintainer, 2026-12-20): (a).**  Done in `2489ac5eb`: the three `9.0: False` -> `9.0: null`.
  Measured below.

**Q3. (carried, not mine to decide)** the `lsms_library/data_info.yml` prose
"Served under THE RULE today (GH1917)" still names only the #1917 countries;
it now omits five (Togo, Benin, Guinea-Bissau, Senegal, and partly Cote
d'Ivoire).  Left: shared file, documentation only.
- **Directed (coordinator, 2026-12-20): update it.**  Done: the sentence now names the thirteen countries,
  with Cote d'Ivoire 2021-22 "on its followed-up rows only".  One hunk, documentation only; hash result
  below.

## Measurements

All cold, each arm in its own private data root on Slurm job 43587494
(`n0150.savio4`), venv image extracted to `/local/job43587494/venv_img` by this
lane (`scripts-ehcvmb/setup_venv.sh`; no `lsms_library` in site-packages, import
identity asserted by `step.sh` on every step).  Base `04325397a`, head
`d32bafd07` (the code commits; later commits change only CONTENTS, tests and
this ledger).  Build: `scripts-ehcvmb/build_all.py` (every table of the country,
`Country(C).<table>()`), compare: `scripts-ehcvmb/compare_tables.py`
(`check_exact=True`).  Outputs under
`/global/scratch/users/ligon/tmp/sue-compute/out/ehb-{base-0432539,head-d32bafd}-<C>/`
and `out/ehb-cmp-{civ,mali,niger}-d32bafd/cmp.json`.

### Cote d'Ivoire `shocks` (#1958, #1731)

| wave | rows base | rows head | kept equal on base columns | added | Experienced | Rank 1/2/3/NA | Year / Month |
|---|---|---|---|---|---|---|---|
| 2018-19 | 13,778 | **15,762** | yes (13,778) | 1,984 | True 15,762 | 8,132 / 3,850 / 1,796 / 1,984 | all NA |
| 2021-22 | 7,528 | 7,528 | yes (7,528) | 0 | True 7,528 | all NA | 2020 238, 2021 4,826, 2022 2,464; Month 1-12 all non-NA |

- 2021-22 date report: 7,588 parsed (wave level, before the collapse), 0
  out of range, 0 before 2018.
- `GrainCollapseWarning` identical base and head: 44 of 7,588 rows on 23
  tuples, plus 38 NaN-key rows; the collapse keeps the same row of every tuple
  (base columns equal on all 7,528).
- `NullReadWarning` (HowCoped0/1 empty in 2018-19) identical, pre-existing.
- `attrs['derivations']`: `CotedIvoire::shocks::code25-rank-inferred` at 0
  rows; no `Derivation` column.
- **Frame-equal** (20): assets, cluster_features, crop_production,
  food_acquired, food_expenditures, food_prices, food_quantities,
  food_security, household_characteristics, household_roster, housing,
  individual_education, interview_date, livestock, people_last7days,
  plot_features, plot_inputs, plot_labor, sample, subjective_well_being.

### Mali and Niger (#2159)

| country / table / wave | rows base = head | cells moved |
|---|---|---|
| Mali shocks 2014-15 | 6,237 | 789 False -> NA (Income 145, Assets 172, Production 121, FoodStock 171, Consumption 180) |
| Niger shocks 2014-15 | 3,781 | 8 False -> NA (Income 3, Assets 3, Production 2) |
| Niger housing 2014-15 | 3,617 | 1 Floor Other -> NA; Roof 0 |
| Niger housing 2011-12 | 3,968 | 0: `ecvmamen_p1.dta` (and `_en`) hold no code 9 and no blank in `ms06q11` / `ms06q12` (probe `ehb-probe-ner2011-housing`, `out/ehb-probe-ner2011-housing/niger2011_housing.json`) |

- 789 + 8 = 797, the #1983 census's count.  No row lost; no row raised under
  the #1917 rule; all other waves of shocks and housing frame-equal; warning
  classes and texts identical.
- **Frame-equal**: Mali (21) assets, cluster_features, community_prices,
  crop_production, food_acquired, food_coping, food_expenditures, food_prices,
  food_quantities, food_security, household_characteristics, household_roster,
  individual_education, interview_date, livestock, people_last7days,
  plot_features, plot_inputs, plot_labor, sample, subjective_well_being (and
  housing, every wave).  Niger (22) assets, cluster_features, community_prices,
  crop_production, cultivation_records, farm_cost_operands, food_acquired,
  food_expenditures, food_prices, food_quantities, food_security,
  household_characteristics, household_roster, individual_education,
  interview_date, livestock, people_last7days, plot_features, plot_inputs,
  plot_labor, sample, subjective_well_being.

### Hash probe (`scripts-ehcvmb/hashprobe.py`, whole corpus)

| | moved / total | by country |
|---|---|---|
| `Country._table_cache_hash` | 70 / 559 | CotedIvoire 21/21, Mali 24/24, Niger 25/25 |
| `Wave._input_hash` | 200 / 2,345 (30 None both sides) | CotedIvoire 126/126, Mali 24/96 (2014-15), Niger 50/100 (2011-12, 2014-15) |
| `build_transforms_fingerprint` | 0 / 45 | -- |
| `framework_imports_fingerprint` | 1 / 38 | CotedIvoire (the new `_/cotedivoire_shocks.py`) |

Positive control (`scripts-ehcvmb/posctl.sh`): a no-op statement appended to
`Togo/_/togo_shocks.py` in a private clone of the head moves Togo 22/22 tables
and 44 wave hashes and nothing else.  Togo, Benin, Guinea-Bissau and Senegal
do not move at head.

### Tests

Run on the node, `-n 4 --dist=loadfile`, BLAS pinned, private data root,
output `out/ehb-tests-d32bafd/pytest.txt`: 15 files
(`test_gh1958_civ_shocks_occurrence`, `test_gh1562_coping_build`,
`test_gh2159_manquant_is_missing`, `test_civ_2021_wave`,
`test_gh1958_ehcvm_shocks_occurrence`, `test_gh1917_ehcvm_shocks_occurrence`,
`test_shocks_extension_food_effects`, `test_gh1561_scoped_stata_missing_map`,
`test_gh1556_ehcvm_shocks_2021`, `test_gh1556_ehcvm_shocks_2018_layout`,
`test_gh1917_shock_dates`, `test_derivations`, `test_schema_consistency`,
`test_housing_canon`, `test_missing_codes`): 991 passed, 1 skipped, 2 failed.
Both failures were stale pins of the CIV change, fixed in `0c5580b94`:
`test_shocks_extension_food_effects[CotedIvoire]` (1,984 added rows) and
`test_gh1561_scoped_stata_missing_map::test_own_yaml_real_wave_mapping_and_private_parquet`
(the invented file lacked `s14q02` / `s14q03`).  Re-run at `0c5580b94`
(step `ehb-tests2-0c5580b94`, `-n 3`, the two fixed files plus
`test_gh1958_civ_shocks_occurrence`): **98 passed**, 0 failed.

### Downstream readers of the #2159 columns (`rg`, GitNexus unavailable)

- `Affected*`: no reader outside the country modules (`rg` over
  `lsms_library/` minus `countries/`: only the `Effected` -> `Affected`
  column-name normaliser in `country.py`).  Inside Mali and Niger the only
  reader is the #1917 rule (`_/mali_shocks.py`, `_/niger_shocks.py`
  `any_recorded`), for which an NA is "not recorded": a row whose only
  follow-up was `Manquant` is still served, because every 2014-15 row
  answered the occurrence question Yes (measured: 0 rows lost, 0 raised).
  The schema declares `Affected*` as nullable booleans already (NA on 407 /
  2 rows per column at base).
- `Roof` / `Floor`: no reader outside the country modules;
  `test_housing_canon` passes; the one Niger 2014-15 row moved keeps its
  `Roof`, so the housing all-null drop removes nothing.

### Mutants (`scripts-ehcvmb/mutants.sh`, step `ehb-mutants-df08b9516`): 9 of 9 killed

| mutant | killed by |
|---|---|
| m1 2018-19 hook skips the rule | `test_2018_19_every_reported_shock_is_a_row` |
| m2 2021-22 option 25 never keyed | `test_2021_22_option_25_beside_a_ranked_strategy_carries_the_key` |
| m3 2021-22 1/0 decode swapped | `test_2021_22_decodes_its_unlabelled_occurrence_answer` |
| m4 2021-22 hook skips the rule | `test_2021_22_serves_the_followed_up_rows_with_their_answer_and_date` |
| m5 CIV rule body drifts from Niger's | `test_the_rule_is_the_ehcvm_rule` |
| m6 a Niger `Manquant` back to False | `test_no_mapping_serves_manquant_as_a_value` |
| m7 Niger 2011-12 `manquant` back to Other | `test_no_mapping_serves_manquant_as_a_value` |
| m8 a Togo `Non-concerné` served NA | `test_non_concerne_is_kept_false_on_the_shock_questions` |
| m9 CIV option 25 unregistered | `test_option_25_is_registered[CotedIvoire]` |

### The measured SHA is the shipped code

Round 1: `git diff --stat d32bafd07..b1caf940d -- lsms_library ':!*CONTENTS.org'`
was empty.  Round 2 changed Niger 2011-12 (`2489ac5eb`, measured: below) and
the `lsms_library/data_info.yml` prose (`1ec403654`, hash-probed: below);
`git diff --stat 2489ac5eb..HEAD -- lsms_library ':!*CONTENTS.org'` is that one
prose file and nothing else.

### Round 2 (rulings of 2026-12-20)

- **Q4, Niger 2011-12** (cold, base `04325397a` against `2489ac5eb`, step
  `ehb-head-2489ac5-Niger`, compare `out/ehb-cmp-niger-2489ac5/cmp.json`):
  `shocks` 2011-12 4,362 rows both sides; 15 cells `False` -> NA, 5 in each of
  `AffectedIncome` (912 -> 907 False, 67 -> 72 NA), `AffectedAssets` (1,833 ->
  1,828; 64 -> 69), `AffectedProduction` (1,484 -> 1,479; 64 -> 69); no row
  lost or added.  2014-15 as in round 1 (8 cells, 1 `Floor`); every other
  wave of `shocks` and `housing` and the other 22 tables frame-equal;
  warnings identical.
- **Hashes.**  Base -> `2489ac5eb`: 70 / 559 tables, 200 / 2,345 waves, 0 / 45,
  1 / 38, exactly round 1's footprint.  `d32bafd07` -> `2489ac5eb`: Niger 25
  tables and the 25 2011-12 wave hashes, nothing else.  `2489ac5eb` ->
  `1ec403654` (the Q2 CONTENTS notes in six countries and the Q3
  `data_info.yml` prose): **0 / 559, 0 / 2,345, 0 / 45, 0 / 38** (steps
  `ehb-hash-2489ac5eb`, `ehb-hash-1ec403654`; the round-1 positive control
  moved Togo).
- **Tests** at `8aa7e1b0c` (step `ehb-tests5-8aa7e1b0c`, `-n 4`, cold private root:
  `test_gh2159_manquant_is_missing`, `test_schema_consistency`, `test_missing_codes`,
  `test_gh1917_ehcvm_shocks_occurrence`, `test_gh1958_ehcvm_shocks_occurrence`,
  `test_gh1958_civ_shocks_occurrence`): **581 passed, 1 skipped**, 0 failed.  **Mutant**
  m10 (one Niger 2011-12 `9.0: null` back to `False`): killed by
  `test_niger_2011_12_unlabelled_code_9_is_missing` (step
  `ehb-mutants2-8aa7e1b0c`).

### #2159 pins

`tests/test_gh2159_manquant_is_missing.py` at `a72b6fbe1` (step
`ehb-tests3-a72b6fbe1`, cold private root): 21 passed, including the two new
`requires_s3` pins (Mali and Niger 2014-15 served False / NA per effect and
rows; Niger 2014-15 housing one `Floor` NA, 23 `Other`, no all-null row).

### Test-pin sweep outside the first fifteen files

`rg` over `tests/` for the base counts (13778, 7528, 6237, 3781, 3617), for
`Manquant`, for the shocks rule modules and for Cote d'Ivoire / Mali / Niger
`shocks` or `housing` found eight more files touching the changed frames.
Run with the three fixed files at `b1caf940d` (step `ehb-tests4-b1caf940d`,
`-n 4`, cold private root): `test_declared_spellings`,
`test_gh1831_housing_wave_contract`, `test_gh1494_mali_eaci_namespace`,
`test_gh1045_parse_datetime`, `test_build_transform_hash`,
`test_gh1288_shocks_leaf_generation`, `test_niger_2014_15_extension_key`,
`test_gnb_2021_wave`, `test_gh2159_manquant_is_missing`,
`test_shocks_extension_food_effects`, `test_gh1561_scoped_stata_missing_map`:
**364 passed, 2 skipped** (Mali / Tanzania `interview_date` not cached in a
private root, by design), 0 failed.

### Integration with the other lanes (`git merge-tree --write-tree`, at `b1caf940d`)

| lane branch | tip | result |
|---|---|---|
| `sweep/ehcvm-a-20261220` | `ff669839c` | clean |
| `sweep/nigeria-niger-20261220` | `459718ebc` | clean (a `Niger/_/CONTENTS.org` conflict at `dabdd6065` was removed by moving this lane's dated entries beside the shocks sections, `df08b9516`) |
| `sweep/labor-gate-20261220` | `2c2604f12` | clean |
| `sweep/uganda-rulings-20261220` | `96a22987a` | clean |
| `sweep/malawi-ethiopia-20261220` | `6ff16aa63` | clean |

Beyond the text: no other lane changes a file that builds Cote d'Ivoire,
Mali or Niger `shocks` or `housing`.  `nigeria-niger` touches Niger
`2014-15/_/plot_labor.py` and Nigeria / Niger `plot_features` routes in
`country.py`; `ehcvm-a` deletes four Cote d'Ivoire 1985-89
`food_expenditures.py` scripts; `labor-gate` makes `derivations.call_inputs`
pass `country=` only to an inputs callable that declares it (this lane's
`inputs_shocks_code25_rank(wave=...)` does not).  So this lane's pins
(15,762 / 7,528 / 6,237 / 3,781 / 3,617) should hold after integration.  The
hashes will not be additive: `ehcvm-a` and `nigeria-niger` also move Cote
d'Ivoire and Niger, so the merged re-warm is still those countries, once.

### Review round 1 of PR #2208 (df9f5cd4, at `cd7ab42e5`), addressed 2026-12-21

The review asked for changes on one blocking finding and five nits.  The fixes are new commits on
`sweep/ehcvm-b-main-20261221`, which starts at `cd7ab42e5`.  The coordinator fast-forwards PR #2208's
GitHub branch to its tip.  The stretch branch merges the tip; nothing is rebased.

| item | done | commit |
|---|---|---|
| F1 (blocking): `tests/test_core_shocks_purchases_stock.py` still mapped code 9 (`Manquant`) to `False` | `9: None`, with a comment naming #2159 | `acd3755a9` |
| nit 2: Côte d'Ivoire 2018-19's coping-grid mark is not pinned (mutant R3 survived) | a `'grid'` case, as the sister waves have: an answered-No shock whose only follow-up is an empty grid is served, `Experienced` False and nothing else | `f712b3c09` |
| nit 3: the 2021-22 follow-up evidence does nothing under the provisional filter | not done: the stretch (G11 Q1b) removes that filter and rewrites the hook's docstring, so a sentence here would be deleted one PR later and would conflict with that rewrite | -- |
| nit 4: a stale "section at the end" pointer in Côte d'Ivoire's CONTENTS | the pointer names the section | `747f4ea8a` |
| nit 5: the shocks skill's "served today" list still names eight countries | left for a follow-up, as directed | -- |
| nit 6: Niger CONTENTS claims tier-A entries for `MS10Q04D` / `E` | corrected: the entries are `MS10Q04A`-`C`, `ms11q04a`-`c` and the housing variables; D and E hold no code 9 | `747f4ea8a` |

Measured at `747f4ea8a`, cold private roots on the compute node (step `ehb-main-tests-747f4ea`,
`-n 2`):
- `tests/test_core_shocks_purchases_stock.py`, S3 cases included: **19 passed** (3 failed at `cd7ab42e5`,
  per the review).
- `tests/test_gh1958_civ_shocks_occurrence.py`, S3 cases included: **14 passed**.
- Mutant R3 (the 2018-19 hook drops `_mark_coping_grid`): **killed**, by the new
  `test_2018_19_a_coping_grid_with_nothing_chosen_makes_a_row` alone (1 failed, 11 passed, without S3).
- Hash probe (step `ehb-hash-747f4ea8a`) against `1ec403654`, which differs from `cd7ab42e5` only in
  docs and a test: 0 / 559 tables, 0 / 2,345 waves, 0 / 45 `build_transforms_fingerprint`, 0 / 38
  `framework_imports_fingerprint`.  The changes are tests and `CONTENTS.org`, which are not build
  inputs.  This run had no positive control of its own; the probe's positive controls are the
  earlier runs above.

## Drafts

### Residual: tests that read `var/shocks.parquet` off disk race a concurrent single-wave build (Tier A)

**Title:** `test_gh1562_coping_build` reads `var/shocks.parquet` off disk while another xdist worker can rewrite it with a single-wave build

> Seen by the review of PR #2208 (2026-12-21), on a cold root with two xdist workers: `tests/test_gh1562_coping_build.py::test_the_served_2018_sets_are_the_grid_positives[Mali]` and `[Niger]` failed once with `KeyError: 'HowCopedSet'`. Each passes alone, on base and on head.
>
> **Cause, as far as it was measured.**
> - The test calls `shocks(waves=[wave])` and then reads `data_root()/<country>/var/shocks.parquet` straight off disk (line 408) for `HowCopedSet`.
> - Other test files in the same root make single-wave requests: `test_gh1917_ehcvm_shocks_occurrence.py:653`, `test_core_shocks_purchases_stock.py:76` and `test_gh2159_manquant_is_missing.py:106`, the last added by PR #2208.
> - A lone cold 2014-15 build writes a `var/shocks.parquet` with no `HowCopedSet` column. The review reproduced that serially, on base and on head.
> - That the two workers overlapped in time is an inference, not a measurement.
>
> **Not a library defect as far as is known.** The library reads the parquet through its coverage manifest (`lsms_cache_waves`) and rebuilds what a request lacks. A test that reads the file directly gets whatever the last writer left.
>
> **Fix (Tier A, test-only).** Either read the served frame, if `HowCopedSet` is served, or give the test its own data root (`monkeypatch.setenv('LSMS_DATA_DIR', tmp_path)`) and build the waves it reads there. Until then, a run under `--dist=loadfile` with more than one worker can flake.

### #1736 close comment

> **Resolved on development by PR #2172** (merge `422b30193`, 2026-12-19): `a6acc0933` (Togo) and `2d329a6ad` (Benin).
>
> `Togo/_/plot_features.py` and `Benin/_/plot_features.py` now take the Burkina/Senegal form. They loop over the country's declared waves, not a hardcoded list. A declared wave whose parquet is absent from `data_root()` raises `FileNotFoundError` naming the wave, and a reader error propagates instead of being read as absence. Pinned by `tests/test_togo_benin_plot_concatenator_refusal.py` (synthetic: the real script under `runpy`, reader and writer stubbed).
>
> Measured on the PR #2172 branch (ledger `.coder/ledger/sweep-ehcvm-shocks-20261218.md`, "plot_features (GH #1736)"):
> - *Healthy inputs*: base's and head's scripts, run on the same wave parquets, wrote frame-equal `var/plot_features.parquet` (`check_exact=True`). Togo 18,739 rows (2018 9,557, 2021-22 9,182); Benin 15,142 (2018-19 7,588, 2021-22 7,554).
> - *2021-22 wave parquet deleted*: base exited 0 and wrote the first wave alone (Togo 9,557 rows, Benin 7,588). Head exits 1 with `FileNotFoundError`.
>
> The ride-along is done too: the `Togo/2021-22/_/plot_inputs.py` docstring and the `Togo/_/categorical_mapping.org` note are corrected, and both are recorded in `Togo/_/CONTENTS.org` ("plot_features refuses a declared wave with no parquet (GH #1736)").
>
> One latent twin, outside this issue's scope: `Guinea-Bissau/_/plot_features.py` keeps the old shape (`WAVES = ['2018-19']`, `except Exception: continue`). With one wave, `assert pieces` already refuses a missing parquet. Wiring a second wave there would reopen #1736, and #1287's caveat names this case.
>
> Closing as resolved. -- Sue

### #1958 narrowing (post after this lane's PR merges; the 2026-12-18 draft was never posted)

> ## Narrowed to Côte d'Ivoire 2021-22's unfollowed shocks — 2026-12-20 (updated after the ruling)
>
> **Done.**
> - PR #2172 (merge `422b30193`): Togo, Benin, Guinea-Bissau and Senegal serve every reported shock under the #1917 rule. Measured cold: Togo 2021-22 2,666 -> 7,229; Benin 2021-22 4,756 -> 10,982; Guinea-Bissau 2018-19 9,487 -> 11,622 and 2021-22 4,417 -> 10,842; Senegal 2018-19 6,131 -> 7,172 and 2021-22 4,182 -> 8,717. Togo 2018 and Benin 2018-19 are unchanged, because every reported shock was already followed up.
> - The EHCVM-B sweep PR (branch `sweep/ehcvm-b-20261220`, commit `f89d73f17`): Côte d'Ivoire 2018-19 serves every reported shock, 13,778 -> 15,762. The 1,984 added are unranked shocks, which were never followed up. The new rule module is `CotedIvoire/_/cotedivoire_shocks.py`, Niger's body byte for byte.
>
> **Remaining: Côte d'Ivoire 2021-22.** Under the rule this wave would serve its 15,473 reported shocks instead of the 7,588 that were followed up. The rule refuses, because the file's keys are damaged. Of the 7,885 rows it would add, 31 have no complete (household, shock) key and 66 share one with another reported shock. See `CotedIvoire/_/CONTENTS.org`, "=shocks=: this file's keys are damaged".
>
> In the meantime the hook serves base's followed-up rows and runs the rule on them. They gain `Experienced` (all True), `Year` and `Month`, and no row is added (7,528 both sides, every base column equal).
>
> **The ruling of 2026-12-20, and why it is not applied yet.**
> - The ruling: drop the key-less rows, counted. Where a household's 22-row block repeats, keep the block whose `vague` agrees with the household's cover. Then serve the rule.
> - Measured on the raw file, the tie-break settles 22 of the 168 repeated-block households. The other 146 are undecided:
>   - in 128, every row carries the cover's own `vague`;
>   - in 14, no row does;
>   - in 2, several blocks do;
>   - 2 have no cover row.
> - On the rows the rule would serve, 57 (household, shock) keys (127 rows, 30 households) still collide after the tie-break, and their rows differ.
> - As the ruling instructed, the work stopped there. The options are in ledger §6 Q1b.
>
> **Also done:** the `lsms_library/data_info.yml` prose "Served under THE RULE today" now names all thirteen countries (documentation only, 0 hashes).
>
> **Still open from this issue:**
> - Côte d'Ivoire 2021-22 (above).
> - The rule body now lives in eight identical modules.
> - `shock_events` accepts years from 1000.
>
> — Sue

### #1731 (closed by the PR's "Resolves #1731"; comment to post on merge)

> **Resolved.** Every EHCVM 2021-22 option-25 hook now calls `ehcvm.derive_coping_autre_rank` and stamps a registered `<C>::shocks::code25-rank-inferred` key:
> - Benin, Guinea-Bissau, Mali and Niger already did.
> - Togo and Senegal moved in PR #2172.
> - Côte d'Ivoire moves in the EHCVM-B sweep PR (`f89d73f17`), registered in `CotedIvoire/_/derivations.yml` with `inputs` from the wave's `mapping.inputs_shocks_code25_rank`.
>
> In Côte d'Ivoire all 15 option-25 rows are alone, so the key is on 0 rows and no position moved. Measured cold: shocks 2021-22 has 7,528 rows both sides, and every pre-existing column is equal.
>
> Convention, stated: beside three ranked strategies, option 25 has no slot. Togo, Niger and now Côte d'Ivoire key that row; Mali's hook does not. No release holds such a row.
>
> — Sue

### #2159 comment (post on merge; the PR says "Addresses #2159")

> ## The fourteen mappings (and a fifteenth) serve NA -- 2026-12-20
>
> In the EHCVM-B sweep PR (`d32bafd07`), the 14 mappings in the table above now serve `Manquant` as `null`: 10 were `False` and 4 were `Other`. A test, `tests/test_gh2159_manquant_is_missing.py`, sweeps every `mapping:` in the corpus and refuses any that serves `manquant`, in any case, as a value.
>
> **Measured cold** (base `04325397a` against `d32bafd07`, private roots):
> - Mali 2014-15 `shocks`: 789 cells move `False` -> NA.
> - Niger 2014-15 `shocks`: 8 cells move `False` -> NA.
> - Together that is the census's 797.
> - Niger 2014-15 `housing`: one `Floor` moves `Other` -> NA.
> - Niger 2011-12 `housing` does not move: the file it reads, `ecvmamen_p1.dta`, holds no code 9 and no blank in `ms06q11` or `ms06q12`, so the mapping has nothing to move.
> - No row is lost, and no row raises under the #1917 rule. Every other table of both countries is frame-equal.
> - Cost: Mali 24/24 and Niger 25/25 table hashes; 0 `build_transforms_fingerprint`.
>
> **Downstream** (the issue's open question): no library code outside the two countries reads `Affected*`, `Roof` or `Floor`. Inside them the only reader is the #1917 membership rule, which reads NA as "not recorded". Every affected row answered the occurrence question Yes, so all of them are still served.
>
> **Ruled 2026-12-20 and done:**
> - **Where "`Non-concerné` is kept" is written down.** The generated tier-A table is the record: code 4 of every `s14q04*` / `s14bq04*` is `skip` with `role: keep` there.
>   - A dated note beside each EHCVM country's shocks section says so.
>   - The curated schema has no keep decision, so nothing curated is written. 0 hashes.
>   - Guinea-Bissau is the gap. Its Portuguese `Não abrangido` is not a tier-A phrase, so neither wave has a generated entry; its note says so.
> - **The fifteenth instance.** Niger 2011-12 `shocks` reads the English file, where code 9 of `ms11q04a/b/c` is unlabelled, and served it as `9.0: False`. The French file labels the same code `manquant`. It now serves NA (`2489ac5eb`):
>   - 15 cells, 4,362 rows both sides, no row lost;
>   - it rides the same Niger re-warm.
>   - A corpus sweep for numeric keys mapped to `False` or `Other` finds no other line in the EHCVM/ECVMA family.
>
> — Sue

## Draft PR body

> Addresses #1958. Resolves #1731. Addresses #2159. Addresses #1736 (already resolved by #2172; see below).
>
> Lane EHCVM-B, sweep 2026-12-20. Base `04325397a`.
>
> **Côte d'Ivoire `shocks`: the #1917 occurrence rule (#1958) and option 25 on the shared function (#1731).**
> - New module `CotedIvoire/_/cotedivoire_shocks.py`. Its rule body is Niger's, byte for byte, and a test pins that.
> - 2018-19 serves every reported shock: 13,778 -> 15,762 rows. The 1,984 added are unranked shocks with no follow-up. Every base row is unchanged; `Experienced` and `Rank` are added.
> - 2021-22 is provisional. The file's keys are damaged: 31 of the rows the rule would add have no key, and 66 repeat one. The hook therefore keeps base's followed-up rows (7,528 both sides) and adds `Experienced`, `Year` and `Month`.
> - The maintainer ruled the key question on 2026-12-20: keep the block whose `vague` agrees with the cover. Measured, that tie-break settles 22 of 168 repeated-block households and leaves 57 colliding keys (127 rows, 30 households) undecided. As the ruling instructs, this stopped and is written up (§6 Q1b); 2021-22 is unchanged by it.
> - Option 25 calls `ehcvm.derive_coping_autre_rank`. It is registered as `CotedIvoire::shocks::code25-rank-inferred`, on 0 rows today.
> - Every other Côte d'Ivoire table is frame-equal (20 tables).
>
> **Mali and Niger: `Manquant` is missing (#2159).**
> - The 14 mappings serve NA: Mali and Niger 2014-15 shocks, 797 cells, and Niger 2014-15 housing, 1 cell.
> - A fifteenth, ruled 2026-12-20, also serves NA: Niger 2011-12 shocks' unlabelled code 9, 15 cells.
> - No row is lost, and every other table is frame-equal.
> - `Non-concerné` is kept (ruled 2026-12-20). Its record is the generated tier-A `role: keep`, and a dated note in each EHCVM country's CONTENTS says so. Guinea-Bissau's `Não abrangido` has no generated entry; its note records the gap.
>
> **`lsms_library/data_info.yml`:** the "Served under THE RULE today" prose names all thirteen countries. Documentation only; 0 hashes, measured.
>
> **#1736** was resolved by #2172 (Togo `a6acc0933`, Benin `2d329a6ad`). There is no code change here; a close comment is drafted in the ledger.
>
> **Cache.**
>
> | | moved |
> |---|---|
> | `Country._table_cache_hash` | 70 / 559: Côte d'Ivoire 21, Mali 24, Niger 25 |
> | `Wave._input_hash` | 200 / 2,345 |
> | `build_transforms_fingerprint` | 0 / 45 |
> | `framework_imports_fingerprint` | 1 / 38 (Côte d'Ivoire) |
>
> The positive control moves Togo only. That means three country re-warms; nothing is corpus-wide. The round-2 commits (the Niger 2011-12 flip, the notes, the prose) add nothing to this footprint: the docs move 0 / 559, 0 / 2,345, 0 / 45, 0 / 38.
>
> **Tests.** All runs were on the compute node, each with a cold private root.
> - The targeted suite at `d32bafd07` (15 files): 991 passed and 1 skipped. The 2 failures were stale Côte d'Ivoire pins, fixed in `0c5580b94`; the re-run gave 98 passed.
> - The new #2159 pins: 21 passed.
> - A sweep for other pins found 11 more files: 364 passed and 2 skipped.
> - Round 2 at `8aa7e1b0c` (6 files): 581 passed, 1 skipped.
> - Ten mutants were run and all ten were killed.
> - Review round 1 (2026-12-21): `test_core_shocks_purchases_stock`'s oracle now serves code 9 as NA, 19 passed with S3, where it had 3 failures. Côte d'Ivoire 2018-19's coping-grid mark is pinned (mutant R3, which survived the review, is killed). The Côte d'Ivoire shocks file has 14 passed with S3. Hashes: 0 moved.
>
> Ledger: `.coder/ledger/sweep-ehcvm-b-20261220.md` (measurements, §6 Q1-Q4, review round 1, comment drafts).
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
