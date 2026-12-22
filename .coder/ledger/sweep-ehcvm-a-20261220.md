# Prior-Art Ledger — sweep EHCVM-A 2026-12-20 (Mali, Burkina Faso, Côte d'Ivoire)

> Per-task ledger for branch `sweep/ehcvm-a-20261220`, base `04325397a`.
> Issues, in queue order: #2009, #2007, #2081, #2083, #2079 (Mali half),
> #1904, #1235, #2035. Inherits `STANDING.md`; cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than copying them.

**Search tier used:** ripgrep + git floor. The `gitnexus` MCP server did not connect this session (`CONNECTION_CLOSED`), so call sites were swept with `rg`/`grep` (substitute named in `CLAUDE.md`).

**Machines.** Edits and commits on n4255; every build, test and import ran on the compute node (Slurm job 43569066, n0168) through `step.sh`, each step in its own private `LSMS_DATA_DIR` under `/local/job43569066/data/<step>`. Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-ehcvma/`; outputs: `/global/scratch/users/ligon/tmp/sue-compute/out/<step>`.

## §1 Task, restated

Eight queued issues for the EHCVM-A countries. Two are wiring and code: Mali EHCVM `plot_labor` for 2018-19 and 2021-22 from the s16a parcel file (#2009), and numeric GPS at Mali's EHCVM `Wave.cluster_features` (#2083). One retires dead config: four legacy Côte d'Ivoire 1985-89 wave `food_expenditures.py` scripts that declare cells nothing can build (#1904). The other five are diagnoses written into the countries' `CONTENTS.org`: Mali EAC-I 2017-18 mutual-aid gate (#2007), Mali EAC-I 2014-15 hours over 168 (#2081), the direct-Wave stale-parquet caveat (#2079, Mali half), Côte d'Ivoire 2018-19 `plot_inputs` quantity 350 (#1235), and the Burkina Faso EMC 2014 metric fractions read by Metrology (#2035, already fixed on development).

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `plot_labor_finalize` | `countries/Mali/_/mali.py:2174` | EAC-I labour finisher: masks `_LABOR_SENTINELS` (99, 999, ...) on the *totals*, drops rows without a positive PersonDays or Wage, sums to `(t,i,plot_id,source)` | via Mali EAC-I builds | **not reused** for EHCVM (see §5) |
| `_labor_source_labels` | `mali.py:2164` | `harmonize_labor_source` Code -> Preferred Label | yes | reuse |
| `ehcvm_household_ids` | `mali.py:1123` | raw EHCVM `i`, 2018-19 bare, 2021-22 `EHCVM21_` (GH #1494) | `test_gh1494_mali_2021_namespace` | reuse |
| `plot_features_for_wave` | `mali.py:171` | s16a plot table; drops the 2021-22 placeholder rows with no field/parcel | `test_gh1696_*` | pattern reused (plot_id spelling, placeholder drop) |
| Burkina `2018-19/_/plot_labor.py` | `countries/Burkina_Faso/2018-19/_/plot_labor.py` | EHCVM template: family = sum of member cells; hired PersonDays = a x b, Wage = sum c | yes | family and Wage reused; hired a x b **not** adopted (§6 Q1) |
| `niger.plot_labor_ehcvm` | `countries/Niger/_/niger.py:1762` | the same EHCVM logic for Niger | yes | — |
| `_wave_leaf_make_digest` | `lsms_library/country.py:450` | digest of a Makefile's operational lines (column-0 comments excluded) | `test_gh1831_*` | reuse |
| `_MALI_CROP_MAKE_DIGEST` | `country.py:13761` | reviewed pin of Mali's Makefile for `crop_production`'s strict-Make route | **no test pinned it** | renewed, test added (#2009) |
| `to_parquet` object guard | `lsms_library/local_tools.py:4495-4516` | stringifies every `object` column before the parquet write | yes (#645) | untouched; Mali cast placed before it (#2083) |
| `Wave._fresh_script_parquet` / `Country._evict_hashless_wave_caches` | `country.py` | legacy grading of hashless script parquets / eviction on the Country rebuild descent | yes | untouched (#2079 is docs) |
| `_food_iu._read_size` `_NAMED_FRACTIONS` | `lsms_library/_food_iu.py` (since `5fb736505`) | exact-size lookup of the four EMC 2014 fraction labels | `test_food_iu_ladder` | already merged (#2035) |

## §3 Definitions & conventions in force

- `plot_labor` index `(t, i, plot_id, source)`, `PersonDays` and `Wage` float, `source` in family/hired/other: `countries/Mali/_/data_scheme.yml` (plot_labor block); canonical block owned by the labour lane in `lsms_library/data_info.yml`.
- Ruling U3 (DECISIONS.org G5): a framework `::plot_labor::member-day-sum` Derivation, stamped country by country at each country's next re-warm. Neither the key nor `Derivation` for `plot_labor` exists on this base; the labour lane adds both, scoped to Tanzania and Uganda.
- EHCVM: `v: grappe`; `i` raw keys per `ehcvm_household_ids`; plot_id `"{s16aq02}_{s16aq03}"` (CLAUDE.md "EHCVM countries"; `mali.py:1141`).
- A failure must not read as absence (CLAUDE.md, GH #1546): the #2083 cast raises on text rather than coercing it to NA.
- `CONTENTS.org` is excluded from every hash (CLAUDE.md "Cache Behavior"); `.yml` siblings that are not `data_scheme.yml` are not build inputs.

## §4 Invariants & assumptions

- **Mali's Makefile is pinned twice** (`Mali/_/CONTENTS.org` "The country =Makefile= is pinned"): the `plot_features` Independent Wave Leaf digest in `data_scheme.yml` (tested by `tests/test_gh1831_mali_plot_leaf_enrollment.py`) and `country._MALI_CROP_MAKE_DIGEST`. Any operational edit must renew both.
- **`_MALI_CROP_MAKE_DIGEST` is in every table's build fingerprint.** Measured at base (`constprobe.py`/`constprobe2.py`, steps `ea-cprobe*`): the constant is folded by `_build_registry._closure_parts` into `build_transforms_fingerprint` of every table, through `Country._aggregate_wave_data` -> `_mali_crop_month_make_ownership`; recomputation is stable and an unused constant is not folded (negative controls). `_ETHIOPIA_CROP_MAKE_DIGEST` is folded the same way. So renewing it is a corpus-wide cold re-warm (§6 Q2).
- The 2021-22 s16a file carries 3,286 placeholder rows with no field or parcel; `(i, plot_id)` is unique once they are dropped (asserted in `ehcvm_plot_labor`).
- Mali tier-A missing codes name no s16a labour variable; decoded and native reads of those columns are identical (checked).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| EHCVM family PersonDays | reuse the Burkina/Niger rule: sum of the per-member day cells, NA if none | unambiguous: each cell is one member's days (16A.33/35/37) |
| EHCVM hired Wage | reuse: sum of `c` over categories and phases | the form asks the total paid to each category |
| EHCVM hired PersonDays | **new: NA** | the unit of `b` is not settled (§6 Q1); serving `b` or `a x b` would pick an answer the maintainer has not given |
| EHCVM finisher | new (`ehcvm_plot_labor`), not `plot_labor_finalize` | the EAC-I finisher blanks plot *totals* equal to 99/999 and drops Wage-0 rows; neither is right for s16a (no labour cell carries a missing code; Wage 0 is an answer) |
| #2083 cast | new, Mali wave `mapping.cluster_features` hooks | the generic fix belongs in `to_parquet` or the decode, both in every fingerprint (residual drafted below) |

## §6 Open questions for the human

**Ruled, @ligon 2026-12-20** (packet `backlog-20261218/packet/DECISIONS.org` §G9). The questions below are kept as asked.

| Q | ruling | where it lands |
|---|--------|----------------|
| Q1 | (a) serve `a x b` for EHCVM hired (Mali, Burkina Faso, Niger) and Mali EAC-I 2017-18, as a REGISTERED derivation naming the conflict with the printed form | Mali serving: this branch, `94b29967e`. Registration: the "plot_labor keys" follow-up after the labour PR merges (needs its `plot_labor` `Derivation` declaration) |
| Q2 | exclude the reviewed Makefile digests from the all-table fingerprint, #2037 pattern | cache lane; rides the pending re-warm. Not on this branch |
| Q3 | OVERRIDE of "serve and document": serve the grid AND key the gate-contradicting rows (rule (c) style) | plot_labor keys follow-up. Recorded in Mali `CONTENTS.org`, `07af24064` |
| Q4 | no change | — |
| Q5 | U3 stamp for Mali (and Burkina, Niger) in the follow-up | plot_labor keys follow-up. Recorded in `07af24064`, `89af09cf1` |
| Q6 | (b) tier B: commit the drafted decision | this branch, `8eb18b391` |

**Q1. The unit of the non-family "Jours" column (EHCVM 16A.39/41/43, Mali, Burkina Faso, Niger) and of the EAC-I "Nbres Pers-Jours" column (Mali 2017-18).** Blocks: Mali EHCVM hired `PersonDays` (served NA by #2009), and whether Burkina Faso 2018-19, Niger 2018-19/2021-22 and Mali EAC-I keep serving `a x b`.
- *What the instruments say.* Mali 2018-19 Excel form, Mali 2021-22 PDF (pp. 78-83) and the EHCVM2 enumerator manual (`Burkina_Faso/2021-22/Documentation/manuelagent_ehcvm2_version_v2.pdf`, PDF pp. 123-124): "le nombre de personnes de chaque catégorie, le nombre de jours total effectué par chaque catégorie et le salaire total versé à chaque catégorie"; the manual adds for 16A.41 "demander globalement le nombre de jours consacrés par chaque catégorie". The Mali EAC-I 2017-18 PP form heads the column "Nbres Pers-Jours" ("Nber Worker-Days") and asks "le nombre de jours total effectué par ces personnes". Read literally, `b` is total person-days and `a x b` counts each person `a` times over.
- *What the data say.* `b < a` (fewer total days than people, impossible for total person-days) on 973 of 2,502 Mali 2018-19 men's preparation cells (39_1), 1,038 of 2,217 (41_1), 2,070 of 3,410 (43_1), 864 of 1,755 in 2021-22 (39_1); similar in Burkina 2018-19 and Niger. Max `b` 60-70 (90 Niger) against max `a` 100-250. Mali EAC-I 2017-18 hired and mutual-aid grids: `b < a` on 35-77% of rows; family grids 3-18%.
- *Pay test* (`wagecheck.py`, steps `ea-wage`; `T = c/b` is the daily wage if `b` is total person-days, `P = c/(a b)` if `b` is days per worker). Within a household and category, comparing each cell with `a > 1` to the household's own `a = 1` cell, `P` is closer than `T` in 52% (Mali 2018-19, n 499), 68% (Mali 2021-22, 210), 48% (Burkina 2018-19, 217), 70% (Niger 2018-19, 537), 78% (Niger 2021-22, 332) and 69% (Mali EAC-I 2017-18 hired, 122). By headcount, Mali 2018-19 men's preparation: `T` rises from 2,000 FCFA at one worker to 10,000 at more than ten; `P` falls from 2,000 to 500. A 10,000 FCFA day is implausible for farm labour, so for large groups the total reading fails; the per-worker reading gives low but possible wages.
- *Reading.* The data contradict the printed definition on a large share of rows and lean toward days per worker, the reading Burkina Faso and Niger already serve (`a x b`). Neither reading fits every row: the wage per worker still falls with group size under `P`.
- *Options.* (a) Serve `a x b` for EHCVM hired in Mali too, as Burkina and Niger do (consistent; overstates rows where `b` was a total). (b) Serve `b` (the printed definition; understates rows where `b` was days each, and is below the head count on 39-61% of Mali's cells). (c) Keep hired `PersonDays` NA and serve `Wage` only (this branch, for Mali). (d) A row rule, e.g. `a x b` where `b < a`, registered as a derivation.
- *Recommendation.* Rule for (a) across Mali, Burkina Faso, Niger and Mali EAC-I, recorded as a registered derivation that names the conflict with the printed form; (c) is the interim here because the form and the data disagree and that call is the maintainer's. Cost of (a) for Mali: a Mali re-warm (it rides this branch's). Cost of keeping (c): Mali EHCVM hired labour has wages but no days, unlike its neighbours.

**Q2. `_MALI_CROP_MAKE_DIGEST` is in every table's build fingerprint, so renewing it (required by #2009's Makefile rule) is a corpus-wide cold re-warm.** Not a stop: `git tag --contains c602eb137` is empty (last tag v0.20.0), so the #2155 corpus re-warm is still pending and this rides it in the same release (DECISIONS.org 0b). Options: (a) accept, as here; (b) exclude the reviewed-digest constants (`_MALI_CROP_MAKE_DIGEST`, `_MALI_CROP_MAKE_SCRIPT_DIGESTS`, `_ETHIOPIA_CROP_MAKE_DIGEST`, `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST`) from the closure in `_build_registry._EXCLUDED_CONSTANTS` (the #1069 family): they gate a route, and the Makefile they pin is already hashed into Mali's input hash. (b) is a one-time corpus re-warm too, and makes every later Mali Makefile edit a Mali-only re-warm. Recommendation: (b), in its own change.

**Q3. #2007: which Mali EAC-I 2017-18 answer is wrong, the mutual-aid gate `s11eq08` or the 11E.09 grid?** The form (Non ► Parcelle suivante) says the grid follows a yes only; 1,510 Non rows carry a positive grid, 63 Oui. Options: (a) keep serving the grid as `other` whatever the gate (current); (b) serve it and add a flag column for gate-contradicting rows (needs `plot_labor` schema from the labour lane); (c) drop on the gate (removes most of the slot's positive entries). Recommendation: (a), and record it in `CONTENTS.org` (done). Also: the 11E.09 payment `s11eq09*3` is not served (`other` rows carry Wage NA); serving it is a separate small change.

**Q4. #2081: report a physical bound on summed weekly hours?** All 19 totals over 168 are explained (two in-range jobs summed). Options: (a) no change (this branch); (b) a reporting-only check beside Site Q's `people_last7days` hours screen (GH #1967) naming people whose summed hours exceed 168, changing no value. Recommendation: (a) now; (b) only if wanted corpus-wide.

**Q5. U3 stamp owed for Mali `plot_labor`.** Mali's EAC-I family rows and the new EHCVM family rows are member-day sums, but the framework key `::plot_labor::member-day-sum` and `Derivation` for `plot_labor` arrive with the labour lane. Recommendation: stamp Mali (and Burkina, Niger) in a follow-up after that lane merges; a framework entry fits better than a country one here, since the rule is the same in every country.

**Q6. #1235: serve Côte d'Ivoire 2018-19 `s16bq03a = 350` as missing?** The instrument does not name 350 (CAPI validation `self>0` only; no default, bound or code; the Excel workbooks print none), so by the tier rules it is not tier A and needs a ruling. The data say it is not a quantity (`civ350.py`, step `ea-civ350`, base): 4,442 of 4,444 in kilograms, including 454 herbicide and 174 pesticide lines; on bought lines in kilograms the amount bought equals the amount used at every decile of the 790 other lines but is a median 0.14 of 350 on the 2,432 350-lines (p10 0.006, p90 0.71) [2026-12-21: 653 and 2,431 with both units in kilograms; 790 and 2,432 filtered the purchase unit only. Corrected in `missing_codes.yml` and `CONTENTS.org` on `sweep/ehcvm-a-followup-20261221` (review F1)]; both vagues, all 19 input codes, all 8 sources, 732 of 858 grappes. Options: (a) serve as recorded (current; drives every Côte d'Ivoire `seed_kg` and `nitrogen_kg` total); (b) tier B: serve `Quantity` NA on those lines and count them, keeping `Quantity_purchased` (the GH #1983 machinery, `LSMS_CODES_STRICT` unaffected); (c) (b) plus serving the bought quantity as a lower bound on use, which would be a registered derivation. Recommendation: (b). Cost: `CotedIvoire/_/missing_codes.yml` is a named build input of `Wave._input_hash`, so one Côte d'Ivoire re-warm. Draft as first written (committed after the ruling in `8eb18b391`, with the evidence regrouped: the unit and purchase findings moved into the `documentation` locator, the mass-point locator gained the vague and grappe spread, and the comment the ruling):

```yaml
# CotedIvoire/_/missing_codes.yml (new file)
decisions:
  # EHCVM 2018-19 input quantity used (GH #1235, ruling <date>).  350 is not
  # labelled and the CAPI form names no default or bound; the evidence is
  # the purchase and unit columns of the same lines.
  - file: 2018-19/Data/Menage/s16b_me_CIV2018.dta
    variable: s16bq03a
    codes: [350]
    meaning: missing
    tier: B
    evidence:
      - kind: documentation
        locator: "CotedIvoire/_/CONTENTS.org, '2026-12-20 -- the instrument and the neighbouring columns (GH #1235)'"
      - kind: mass-point
        locator: "4,444 of 11,259 applied lines (39.5%); Senegal 2018-19 0.5%, Niger 2018-19 0.01%"
      - kind: questionnaire
        locator: "CotedIvoire/2018-19/Documentation/CIV-EHCVM1-QNR-MEN-CAPI-VAGUE1.pdf and -VAGUE2.pdf: s16Bq03a validation self>0 only"
      - kind: issue
        locator: "GH #1235"
```

Checked before committing: `load_decisions` accepts it as written. The `Mislab` label set names only `.a` and `.n`, so on the label read (`plot_inputs.py` reads the file twice, once with `convert_categoricals=True`) the column's categories stay numbers, `_label_texts` finds no text, and the value-label refusal in `decode` cannot fire; no `value_labels:` key is needed. Both reads were exercised by the cold builds in §8 and by a synthetic categorical case in the test.

## §7 Commits, one per issue

| issue | commit | kind |
|-------|--------|------|
| #2035 | `4d3022ef5` | Burkina Faso `CONTENTS.org` only (already fixed on development) |
| #2079 (Mali half) | `d0cb815de` | Mali `CONTENTS.org` only |
| #2081 | `1dc003340` | Mali `CONTENTS.org` only |
| #2007 | `caf638044` | Mali `CONTENTS.org` only |
| #1235 | `ff669839c` + `33a747318` | Côte d'Ivoire `CONTENTS.org`; see the slip below |
| #1904 | `d9290d490` | four scripts deleted, `CONTENTS.org`, `latest.csv`, two tests |
| #2083 | `e413b640a` | two wave `mapping.py` hooks, a test, Mali `CONTENTS.org` |
| #2009 | `ef517f183` + `6ae821211`, `ccfacd046`, `957cb7548`, `f2f233bc9` | Mali wiring, Makefile and both pins, a test, Mali and Burkina `CONTENTS.org`; follow-ups: pay-test wording in the two `CONTENTS.org` entries, the gate counts, and the coverage regrade of the two new cells (`CONTENTS.org` and `latest.csv` only, 0 hashes) |
| #2009, ruling Q1 | `94b29967e` | hired `PersonDays` = Σ `a x b` in `mali.ehcvm_plot_labor`; the test, `data_scheme.yml` comments, the two wave scripts' docstrings, Mali `CONTENTS.org`. No `Derivation` column or registry key (they wait for the labour lane). Makefile untouched, so no pin moves |
| #2007, rulings Q3/Q1/Q5 | `07af24064` | Mali `CONTENTS.org` only (the rulings, and the Q5 note in the #2009 entry) |
| #2009, ruling Q1 | `89af09cf1`, `6f0db2ed4` | Burkina Faso `CONTENTS.org` only: the ruling, then the entry moved off the end of the file (it conflicted with the framework lane's edit of the last paragraph, §11) |
| #2009, ruling Q1 | `53ea9d050` | `latest.csv`: Mali `plot_labor` 2018-19 `sane` 11,560 -> 11,570 |
| #1235, ruling Q6 | `8eb18b391` | new `CotedIvoire/_/missing_codes.yml`, a new test, Côte d'Ivoire `CONTENTS.org` |
| #1235 | `a296fddbe`, `c45ad7b78` | the shipped-decision pin in `test_gh1983_review_fixes.py` (29 -> 30); a line of `AGENTS.md` added and then reverted (outside the brief; offered in the report instead); `requires_s3` on the held-file test; the 2021-22 350s stated by input in `CONTENTS.org` |

**"One commit per issue" is not met for #1235 (five commits), #2007 (two) and #2009 (nine).** The rulings of 2026-12-20 came after the first round, and the rule against rewriting published commits means each ruling is a new commit: one code commit per ruling (`94b29967e` for Q1, `8eb18b391` for Q6), the rest documentation. #2009's documentation follow-ups touch `CONTENTS.org` and `latest.csv` only. The ledger is its own commit.

**Staging slip, corrected forward.** `ff669839c` (issue 1235, meant to be documentation only) also carried the four deletions staged for issue 1904. The post-commit hook had already published it, and a rewrite would need a force push, so `33a747318` restores the four files byte for byte from `caf638044` and `d9290d490` deletes them again under issue 1904. Net: the issue 1235 pair changes `CONTENTS.org` only; issue 1904 carries its own deletions. A squash merge loses nothing.

## §8 Measurements (cold, private roots, base `04325397a` vs head)

Scripts in `scripts-ehcvma/`; outputs in `out/<step>`. `measure.py` builds every table of a country (derived food and roster tables included) in a fresh `Country` per table; `cmpmeas.py` compares base and head frames exactly, per wave slice where they differ, and the warning sets.

**#1904 (Côte d'Ivoire).** `ea-base-civ` vs `ea-civ-p` (`out/ea-cmp-civ.txt`): all 21 tables frame-equal, identical warnings, no errors (food_acquired 602,427; food_expenditures 361,866; food_prices 361,939; food_quantities 581,778; household_characteristics 32,327; ...). `bench/matrix.py --countries CotedIvoire --features food_acquired food_expenditures food_prices food_quantities`: base (`ea-civmx-b`) grades the four `food_expenditures` 1985-89 cells `dropped,declared,,declared for wave but absent from built t-index`, head (`ea-civ-p`) `absent,absent,,source not declared for wave`; the other 20 cells of those four features are identical, and base agrees with the committed snapshot on all 24. `absent_verdicts.csv` has no Côte d'Ivoire `food_expenditures` row, so no verdict changes meaning.

**#2083 (Mali Wave GPS).** `wavecf.py`, base `ea-cf-base` vs head `ea-cf-2083`:

| wave | read | base dtype | numeric values | equal to number | head dtype | equal to number |
|------|------|-----------|----------------|-----------------|------------|-----------------|
| 2018-19 | cold / warm | string | 362,183 | 0 | float64 | 362,183 |
| 2018-19 | bypass | object | 362,183 | 362,183 | float64 | 362,183 |
| 2021-22 | cold / warm | string | 6,119 | 0 | float64 | 6,119 |
| 2021-22 | bypass | object | 6,119 | 6,119 | float64 | 6,119 |

Wave parquet `large_string` -> `double`; cold, warm and bypass frames identical at head; decoded rows (1,365 and 24) stay NA. That an existing text parquet is not served after the change rests on the hash design (`mapping.py` is a build input of `Wave._input_hash`; the probe in §9 shows all 96 Mali wave hashes move), not on a transition run. `Country('Mali').cluster_features()` unchanged (`Float64`; 989 / 953 / 544 / 511 complete pairs by wave). Full Mali `ea-base-ml` vs `ea-ml-2083` (`out/ea-cmp-ml83.txt`): all 23 tables frame-equal, identical warnings.

**#2009 (Mali EHCVM plot_labor).** `pl2009.py`, step `ea-pl-2009` (head state):

| wave | source | rows | households | parcels' PersonDays sum | Wage sum (FCFA) | Wage 0 |
|------|--------|------|------------|-------------------------|-----------------|--------|
| 2014-15 | family / hired / other | 9,617 / 2,830 / 2,396 | 2,248 / 1,203 / 1,028 | 1,086,589 / 108,368 / 218,992 | — / 61,471,679 / — | — / 198 / — |
| 2017-18 | family / hired / other | 24,038 / 6,735 / 6,441 | 6,256 / 3,289 / 2,781 | 6,781,102.5 / 1,088,723.3 / 2,260,796.3 | — / 153,214,140 / — | — / 192 / — |
| 2018-19 | family | 7,003 | 3,057 | 625,376 | — | — |
| 2018-19 | hired | 4,557 | 2,386 | NA | 103,035,575 | 1,610 |
| 2021-22 | family | 6,343 | 2,691 | 568,549 | — | — |
| 2021-22 | hired | 3,495 | 1,965 | NA | 77,741,780 | 1,249 |

- Raw s16a: 7,323 rows (all keyed) and 9,924 (6,638 keyed; the 3,286 unkeyed rows carry no labour). 66 and 93 family day slots, 36 non-family cells.
- The issue's counts: positive family days 3,057 / 2,691 households, reproduced exactly; positive non-family 2,390 / 1,965, of which 2,386 / 1,965 get a hired row. The gap is the 10 parcels in 2018-19 with workers or days but every pay cell blank (0 in 2021-22): nothing to serve while hired days are NA.
- Served totals equal the raw household sums (family days and wages, both waves).
- No family day cell equals 99 / 999 / 9999; 15 and 22 parcel sums do and are served as sums. 0 and 3 family cells are 0.
- Gates against grids (`gate2009.py`, step `ea-gate-2009`): under a "Non" at 16A.32/34/36 (family) or 16A.38/40/42 (non-family) no day, worker or pay cell is filled, in either wave; no hired row has all three non-family gates "Non". Every pay cell of 0 (1,869 / 1,679 / 2,823 by phase in 2018-19; 1,164 / 1,086 / 1,674 in 2021-22) has a worker count or days in its category, so of the hired rows with `Wage` 0 (1,610 and 1,249) none is an empty category. 14 and 7 parcels answer "Oui" to a family gate and report no day (no row).
- Every labour parcel has a `crop_production` record (7,227 and 6,574); 96 and 297 crop parcels have no labour row.
- `plot_labor(waves=[w])` equals the all-wave slice for all four waves. `Feature('plot_labor')(['Mali'])` 73,455 rows, unique index; with Burkina Faso and Niger 143,483 (16,987 / 73,455 / 53,041), unique, Mali's part equal to Mali alone.
- Full Mali `ea-base-ml` vs `ea-ml-2009` (`out/ea-cmp-ml09.txt`): 22 of 23 tables frame-equal (crop_production 50,752 included, so the renewed pin keeps the strict-Make route); `plot_labor` 52,057 -> 73,455, the 2014-15 (14,843) and 2017-18 (37,214) slices frame-equal, 21,398 new rows. The only new warning is `ClusterIdentityWarning` on `plot_labor` (the table now spans the declared 2017-18 -> 2018-19 boundary). No `QuantityImplausibleWarning` on the EHCVM waves (the 8 EAC-I 2017-18 rows are as at base).

- Coverage: `bench/matrix.py --countries Mali --features plot_labor` at `957cb7548` (step `ea-mx-ml`) grades 2018-19 `sane` 11,560 and 2021-22 `sane` 9,838 (`warn: index_levels_match_scheme`, as the EAC-I cells, which are unchanged); `latest.csv` updated in `f2f233bc9`. `absent_verdicts.csv` holds no Mali `plot_labor` row. Under ruling Q1, at `c45ad7b78` (step `ea-mx-final`): 2018-19 `sane` 11,570, the other three as before; `latest.csv` updated in `53ea9d050`. Côte d'Ivoire `plot_inputs` at the same commit grades as committed (2018-19 `sane` 11,259, 2021-22 `sane` 14,648, the four 1985-89 cells `absent`), so the 4,444 NA quantities do not move its tier.

**#2009 under ruling Q1 (`94b29967e`).** `pl2009b.py`, step `ea-q1-pl` (branch head plus the Q1 patch, which equals `94b29967e` except for two docstrings); full Mali step `ea-q1-ml` compared with `ea-ml-2009` (`out/ea-q1-cmp/cmp-ml.txt`):

| wave | hired rows | households | hired PersonDays | median / p90 / max | Wage (FCFA) | sum of `b` where `a` answered | `a x b` / `b` |
|------|-----------|------------|------------------|--------------------|-------------|-------------------------------|---------------|
| 2018-19 | 4,557 -> 4,567 | 2,386 -> 2,390 | NA -> 369,759 | 31 / 186 / 3,270 | 103,035,575 (unchanged) | 66,999 | 5.52 |
| 2021-22 | 3,495 | 1,965 | NA -> 219,333 | 28 / 136 / 2,772 | 77,741,780 (unchanged) | 34,978 | 6.27 |

- Served hired days equal the raw sum of `a x b` over the 12 category cells, to the day, in both waves.
- The 10 new 2018-19 rows are the parcels with workers and days but no pay; they carry `Wage` NA.
- No EHCVM hired row has `PersonDays` 0 or NA (`zero2009.py`, step `ea-zero`): no category cell holds `a = 0` or `b = 0` beside an answered partner (`a = 0` occurs only with `b` blank; the smallest `b` is 1). The issue's 2,390 / 1,965 non-family households are now all served.
- Family rows (7,003 and 6,343), `Wage` on every common row, and the 2014-15 / 2017-18 slices are equal to `ea-ml-2009`. In the full compare, 22 of 23 tables are frame-equal; in `plot_labor` the differing common rows are exactly the 8,052 hired rows (4,557 + 3,495), plus the 10 new.
- Quantity screen (`quantity_reports(country='Mali', table='plot_labor')`): one report, EAC-I 2017-18, the same 8 rows as at base (EAC-I hired 75,020, 50,023, 50,015, 50,000, 30,400; `other` 157,500, 82,152; family 84,901). No EHCVM row is named: the largest, 3,270, is about 18 times the wave's hired p90 (186), against the screen's 100.
- `Feature('plot_labor')(['Mali', 'Burkina_Faso', 'Niger'])`: 143,493 rows (16,987 / 73,465 / 53,041), unique. Hired days per parcel by country and wave: Burkina 2018-19 median 18, p90 100; Mali 2018-19 31 / 186, 2021-22 28 / 136; Niger 2018-19 18 / 90, 2021-22 18 / 75. Mali's EHCVM medians sit above its neighbours' but within a factor of two.

**#1235 under ruling Q6 (`8eb18b391`).** `civ1235.py` and `civ1235b.py`, step `ea-q6-ba` (before and after, cold, each in its own private root); full Côte d'Ivoire step `ea-q6-civ` compared with `ea-civ-p` (`out/ea-q6-cmp/cmp-civ.txt`):

| 2018-19 | before | after |
|---------|--------|-------|
| `plot_inputs` rows | 11,259 | 11,259 |
| `Quantity` NA / == 350 | 2 / 4,444 | 4,446 / 0 |
| `Quantity` sum, all units | 4,035,926 | 2,480,526 |
| `Quantity` median / p90 | 100 / 350 | 7 / 600 |
| `seed_kg` households / kg | 1,122 / 729,913 | 170 / 112,163 |
| `nitrogen_kg` households / kg | 1,764 / 1,781,030 | 825 / 1,603,934 |

- Only the 4,444 `Quantity` cells of 2018-19 change; every other column of `plot_inputs` (purchase, gift, units) has 0 changed cells; the 2021-22 slice and both transforms' 2021-22 frames are equal; the other 20 Côte d'Ivoire tables are frame-equal.
- By input, the 350 lines were: seed 1,765 of 2,024; NPK 693 of 1,341; urea 730 of 1,072; herbicide 454 of 3,626; DAP 291 of 415; pesticide 174 of 1,695; organic manure 146 of 408; phosphate 80 of 102; organic compost 47 of 86; fungicide 35 of 336; other phytosanitary 29 of 154.
- Seed: 936 of 1,173 seed households had every seed line at 350 and lose their `seed_kg` row; 115 had some and keep a partial (lower-bound) total; 122 had none. Nitrogen inputs: 977, 402 and 625 of 2,004.
- Quantity screen: the same 7 `Quantity` rows in 2018-19 before and after; one reference moves (NPK in kg, 1,350 -> 2,100). `Quantity_purchased` and 2021-22 reports identical.
- 2021-22 has 82 lines at 350 of 14,648 (0.6%); not decided.

**#2081, #2007, #1235 (diagnoses).** Numbers in the countries' `CONTENTS.org` entries; scripts `eaci_check.py` (steps `ea-eaci*`), `civ350.py` (`ea-civ350`), `s16a_check.py`, `wagecheck.py` (`ea-wage`).

## §9 Cache-hash result

`hashprobe.py` over every country, base `04325397a` (`out/ea-hash-base`) vs head `ef517f183` (`out/ea-hash-head`), compared with `hashcmp.py`:

| probe | `_table_cache_hash` | `Wave._input_hash` | `build_transforms_fingerprint` | `framework_imports_fingerprint` |
|-------|--------------------|--------------------|--------------------------------|---------------------------------|
| head | **559 of 559** (every country) | 2,315 of 2,345 (30 `None` both sides) | **45 of 45** | 0 of 38 |
| head with `_MALI_CROP_MAKE_DIGEST` set back to base in-process (`hashprobe_patched.py`, `out/ea-hash-headp`) | 45 of 559: Côte d'Ivoire 21, Mali 24 | 180 of 2,345: Côte d'Ivoire 84 (the four 1985-89 waves x 21 tables), Mali 96 (all) | 0 of 45 | 0 of 38 |

Reading: the renewed digest constant (#2009) is the whole corpus-wide movement; it is a positive control in itself (one constant, every `btf`), and restoring it in-process returns every `btf` and every other country to base, which attributes it. Without it, the branch moves exactly Mali (all tables: wave `mapping.py`, `mali.py`, the Makefile, the new wave scripts) and Côte d'Ivoire (all tables: four wave `_/` directories lost a `.py`). Burkina Faso moves nothing (its only change is `CONTENTS.org`), nor do the five documentation-only commits.

**Documentation-only commits, measured:** `hashprobe.py` at `33a747318` (the five `CONTENTS.org` commits plus the restore) against base: 0 of 559 tables, 0 of 2,345 waves, 0 of 45 `btf`, 0 of 38 `fwimp` (`out/ea-hash-docs`). The later commits after `ef517f183` touch `CONTENTS.org`, `latest.csv` and this ledger only, none a build input.

**After the ruling commits:** `hashprobe.py` at `c45ad7b78` (`out/ea-hash-final`) against `8eb18b391`: 0 of 559 tables, 0 of 2,345 waves, 0 of 45 `btf`, 0 of 38 `fwimp`. That interval holds `6f0db2ed4` (Burkina `CONTENTS.org` moved), `a332c730a` (ledger), `a296fddbe` and `c45ad7b78` (a test pin, an `AGENTS.md` line added and reverted, a test marker, Côte d'Ivoire `CONTENTS.org`). `53ea9d050` (`latest.csv`) and the ledger commits after it are not build inputs.

**The rulings' commits, probed one step at a time** (`hashprobe.py` at each commit, `hashcmp.py` against the previous probe):

| from -> to | what changed | tables | waves | `btf` | `fwimp` |
|------------|--------------|--------|-------|-------|---------|
| `ef517f183` (`out/ea-hash-head`) -> `94b29967e` (`out/ea-hash-q1`) | Q1: `mali.py`, `data_scheme.yml`, two wave `plot_labor.py` docstrings (plus the docs commits between, which are `CONTENTS.org` / `latest.csv` / ledger only) | 24 of 559, all Mali | 96 of 2,345, all Mali | 0 of 45 | 0 of 38 |
| `94b29967e` -> `8eb18b391` (`out/ea-hash-q6`) | Q6: `CotedIvoire/_/missing_codes.yml`; between them the docs commits `07af24064` (Mali `CONTENTS.org`) and `89af09cf1` (Burkina `CONTENTS.org`) | 21 of 559, all Côte d'Ivoire | 126 of 2,345: all six Côte d'Ivoire waves x 21 tables | 0 of 45 | 0 of 38 |

So Q1 is a Mali re-warm and Q6 a Côte d'Ivoire re-warm, each inside the corpus-wide one this branch already carries; the documentation commits between the probes moved nothing (no Burkina Faso hash moved, and no Mali hash between `94b29967e` and `8eb18b391`). `6f0db2ed4` is covered by the final probe below. Positive control for both: the movement itself, confined to the country whose build input changed.

Other lanes' countries moved, all through the constant only: Uganda, Tanzania (labour lane), Togo, Benin, Guinea-Bissau, Senegal (EHCVM-B), Malawi, Ethiopia, Nigeria, Niger (their lanes), and every other country. This rides the pending #2155 corpus re-warm (`git tag --contains c602eb137` is empty); §6 Q2 proposes ending the coupling.

## §10 Tests and mutants

| test | result at head | mutants (each caught) |
|------|----------------|-----------------------|
| `tests/test_gh2009_mali_ehcvm_plot_labor.py` (5) | pass (`ea-t-2009`) | hired `a x b` (`ea-tx-2009`); dropping Wage-0 rows; masking 99/999 totals as in EAC-I; keeping the 2021-22 placeholders; old digest pin; plot_labor rule missing 2021-22 |
| the same file under ruling Q1 (5; synthetic parcels now cover a category with workers but no days, a parcel with workers and days but no pay, and a parcel with a worker count only) | pass (`ea-q1-t`) | hired days from `b` alone; from `a` alone; a blank `b` read as 0 days (serves a 0-day row); hired days NA (the pre-ruling code). Each: 1 failure |
| `tests/test_gh1235_civ_input_quantity_code.py` (5: the decision as loaded; synthetic decode of the quantity only; the same through a categorical column, as the label read hands it; the 2021-22 file untouched; the held file, cache-free: 4,444 applied 350s natively, 0 after the read, other cells and the bought and received quantities unchanged) | pass (`ea-q6-t`); with `test_missing_codes.py`, 88 pass together | decision file removed (4 fail); code 351 (4 fail); decision moved to `s16bq09a` (4 fail); decision copied to the 2021-22 file (2 fail) |
| `tests/test_gh1831_mali_plot_leaf_enrollment.py` | pass (`ea-t-2009`) | — |
| `tests/test_gh2083_mali_wave_gps.py` (4) | pass (`ea-t-2083`) | 2018-19 hook removed (2 fail); `errors='coerce'` instead of raising (2 fail) |
| `tests/test_gh1904_civ_legacy_food_expenditures.py` (5) + `test_failure_is_not_absence.py::TestLegacyCanBuild` (6) | 11 pass (`ea-t-1904`) | restoring `1986-87/_/food_expenditures.py` (2 fail); base `test_a_declaring_wave_is_a_route` (1985-86) fails once the scripts are gone, which is why it moved to 2018-19 |

The first `a x b` mutant in `run2009.sh` multiplied NaN-bearing rows and left the served frame unchanged, so it was not a mutant; `mut_axb.py` (a true `a x b` sum) is, and the test catches it.

Touched-area suite at head (`runtests.sh`, step `ea-tests-head`, 123 files: every Mali, Burkina Faso, Côte d'Ivoire and EHCVM test file plus `test_coverage_matrix.py`, `test_docs_coverage_hook.py`, `test_feature_vocabulary.py`, `test_failure_is_not_absence.py`, `test_gh1960_plot_labor_site_q.py`, `test_derivations.py`, `test_schema_consistency.py`, `test_build_transform_hash.py`; `-n 6 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`): **4,013 passed, 1 skipped, 0 failed** (19 min 55 s; measured at `ef517f183`). Second batch at `f2f233bc9` (step `ea-tests2-head`), the corpus-census and Mali-touching files the name filter missed (`test_962_unit_sentinel`, `test_categorical_mapping_resolution`, `test_categorical_key_resolver`, `test_gh1045_parse_datetime`, `test_gh1509_build_time_food_api_dependency`, `test_module_shadowing`, `test_no_build_input_in_contents_org`, `test_windows_portability`, `test_gh1983_review_fixes`, `test_gh1742_warm_wave_shape_receipt`, `test_gh1696_registered_s16a`, `test_gh1696_parcel_country_carrier`, `test_feature_canonical_index`, `test_gh1288_categorical_generation`, the two `test_gh1045_*_crop_month_*`, `test_gh866_stale_country_parquet_not_laundered`, `test_currency*`, `test_community_prices_variety`, `test_food_expenditure_coverage`, `test_gh1487_kg_subset_is_a_slice`, `test_gh1512_followups`, `test_gh1528_sold_condition`, `test_gh1562_coping_build`, `test_gh1710_*`, `test_gh926_packaged_categorical_encoding`, `test_gh1226_s05_shared_variety`, `test_gh1063_roster_order`, `test_gh1462_niger_dry_season`; 31 files): **1,130 passed, 16 skipped, 0 failed** (20 min 13 s). Every skip is cache-gated or environmental: 10 `test_gh866_*` cells "not warm", two `test_gh1045_parse_datetime` (Mali, Tanzania `interview_date` not cached), three `test_feature_canonical_index` ("fewer than three crop_production / plot_labor / plot_inputs caches are warm", so the cross-country `plot_labor` index check did not run here), one `LSMS_EXPECTED_ROOT` unset. The private roots are empty, so cache-gated tests skip rather than fail.

Pins searched: no test pins Mali `plot_labor` at 52,057 rows or at two waves, or Côte d'Ivoire 1985-89 `food_expenditures` other than `test_failure_is_not_absence.py` (changed); `tests/test_gh1287_mali_actual_declarations.py` already lists all four waves.

Scratch merge with the labour lane (step `ea-mlab`: a node clone of `sweep/labor-gate-20261220` at `1d9ab3c07`, `git merge f2f233bc9`, auto-merged `country.py`): `tests/test_plot_labor_derivations.py`, `test_derivations.py`, `test_gh2009_mali_ehcvm_plot_labor.py`, `test_gh1831_mali_plot_leaf_enrollment.py`, `test_mali_plot_labor_source.py`, `test_gh1960_plot_labor_site_q.py`: **100 passed**. So the labour lane's derivation census accepts Mali's unstamped EHCVM family rows (its rule lists only countries that stamp).

**After the rulings.** Targeted batch at `8eb18b391` (step `ea-tests3`, `-n 6 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`; the two ruling tests, `test_missing_codes`, `test_gh1983_*`, `test_gh2083_*`, `test_gh1904_*`, `test_build_transform_hash`, `test_failure_is_not_absence`, the Côte d'Ivoire `plot_inputs` and nitrogen tests, `test_feature_canonical_index`, the Mali `plot_labor` tests and `test_gh1960_plot_labor_site_q`): 1,331 passed, 13 skipped, **1 failed**: `test_gh1983_review_fixes.py::test_every_curated_decision_names_a_file_the_library_can_fetch` pins the corpus's shipped curated decisions at 29, and Côte d'Ivoire's makes 30. Fixed in `a296fddbe` (pin 30; `AGENTS.md` lists Côte d'Ivoire among the tier-B countries). Rerun at `a296fddbe` (step `ea-tests5`, the same files plus `test_docs_coverage_hook`, `test_api_discoverability`, and the Burkina, Mali and Niger missing-code tests): **1,412 passed, 13 skipped, 0 failed** (5 min 54 s). The skips are cache-gated (empty private root), as in the earlier batches.

Scratch merge with the labour lane's current tip (step `ea-mlab2`: node clone of `sweep/labor-gate-20261220` at `82231a046`, `git merge 6f0db2ed4`, auto-merged `country.py`), the same six files as before (`test_plot_labor_derivations`, `test_derivations`, the two Mali `plot_labor` tests, `test_mali_plot_labor_source`, `test_gh1960_plot_labor_site_q`): **100 passed**. So with Mali's hired days now served, the labour lane's derivation census and Site Q tests still accept the merged tree; Mali's `a x b` rows carry no key, as its census expects of an unstamped country.

Broad batches rerun at `c45ad7b78` (the advisor asked for this: the 29 -> 30 pin surfaced only because its file was in the targeted list): `runtests.sh` (step `ea-tests-fin1`, `-n 4`, 123 files) **4,013 passed, 1 skipped, 0 failed** (44 min 42 s); `runtests2.sh` (step `ea-tests-fin2`, `-n 3`, 31 files) **1,130 passed, 16 skipped, 0 failed** (31 min 37 s). Both equal their pre-ruling counts; the skips are the same cache-gated and environmental ones listed above. Batch 2 includes `test_gh1983_review_fixes.py`, which passes with the pin at 30; `test_gh1235_*` is in neither list and ran in `ea-tests5`.

`git diff --check 04325397a...HEAD`: clean at `c45ad7b78`.

## §11 merge-tree

`git merge-tree --write-tree HEAD <tip>` at head `c45ad7b78` (the last code-or-test commit; ledger commits touch only this file), refetched 2026-12-20 after the rulings. Every row below was rerun at `c45ad7b78` with the same tips:

| branch or PR (tip) | result |
|--------------------|--------|
| `sweep/labor-gate-20261220` (`82231a046`, PR #2200 head) | clean |
| `sweep/ehcvm-b-20261220` (`39183f8bc`) | clean |
| `sweep/malawi-ethiopia-20261220` (`0d47d3c40`, PR #2199 head) | clean |
| `sweep/nigeria-niger-20261220` (`66c9e9ff3`, PR #2196 head) | clean |
| `sweep/uganda-rulings-20261220` (`05a4b53b1`) | clean |
| `sweep/framework-20261220` (`f187d123a`) | clean (it conflicted at `8eb18b391`; see below) |
| `sweep/cache-20261220` (`0f9dcd51b`) | clean |
| `sweep/ethiopia-2192-20261220` (`8104131fa`; PR #2198 head per `gh` `ac58b17c6`, also clean) | clean |
| `development` (`ff84c29ad`) | clean |
| `sweep/a5-sale-screen-20261220` (`63c119d88`) | clean (the branch appeared on origin during this round; checked at `c45ad7b78`) |

The framework conflict: its `9c30387b4` (issue 2150) rewrites the last paragraph of `Burkina_Faso/_/CONTENTS.org`, and this branch's #2009 entry was appended right after it. `6f0db2ed4` moves the entry, text unchanged, to before the 2026-12-17 "Two spellings of one sack" section, which no lane touches (EHCVM-B's hunks there are at the 2026-12-13 and 2026-12-17 7B sections, checked by merge-tree with the move in place).

Textual merges only, apart from the labour-lane scratch merges (§10, at `1d9ab3c07` and again at `82231a046`); the others' interplay is untested.

## §12 Draft PR body

> **EHCVM-A sweep 2026-12-20: Mali EHCVM plot_labor and Wave GPS, Côte d'Ivoire input code 350 and legacy scripts, country notes**
>
> - Addresses #2009. Mali EHCVM 2018-19 and 2021-22 `plot_labor` from s16a: family `PersonDays` (sum of the members' day cells), hired `Wage` (sum of the totals paid, never multiplied) and hired `PersonDays` = Σ workers x days (`a x b`), as Burkina Faso and Niger serve, under the maintainer's ruling of 2026-12-20. That ruling conflicts with the printed form ("jours total" per category); the data contradict the form (`b < a` on 39-61% of cells), and the ruling makes `a x b` a registered derivation. The registry key, with the U3 member-day-sum stamp, lands in the "plot_labor keys" follow-up after the labour lane's PR (it needs that PR's `plot_labor` `Derivation` declaration); that follow-up resolves #2009. 21,408 new rows (hired days 369,759 and 219,333; every non-family household of the issue served); the gates agree with the grids; the quantity screen names no EHCVM row; EAC-I rows and every other Mali table unchanged; the two coverage cells regrade `absent` -> `sane`. The Makefile rule change renews `country._MALI_CROP_MAKE_DIGEST`, which is in every table's build fingerprint: a corpus-wide cold re-warm, riding the pending #2155 re-warm (the cache lane is removing that coupling, ruling Q2).
> - Resolves #1235. Côte d'Ivoire 2018-19 `s16bq03a` code 350 (4,444 of 11,259 applied lines) is decoded to missing by a new tier-B `CotedIvoire/_/missing_codes.yml`, under the maintainer's ruling of 2026-12-20. The CAPI form names no such code; the unit and purchase columns of the same lines say it is not a quantity. Lines are kept (`Quantity` NA; purchase and gift columns unchanged). 2018-19 `seed_kg` 729,913 -> 112,163 kg (1,122 -> 170 households), `nitrogen_kg` 1,781,030 -> 1,603,934 kg (1,764 -> 825); 2021-22 and every other table unchanged. A Côte d'Ivoire re-warm.
> - Resolves #2083. Mali EHCVM `Wave.cluster_features` served every GPS number as text on cached reads (362,183 and 6,119 values at base); each wave's `mapping.cluster_features` now casts to `float64` before the write and raises on non-numeric text. `Country` / `Feature` unchanged. The generic `to_parquet` case is split out (residual below).
> - Resolves #1904. The four Côte d'Ivoire 1985-89 wave `food_expenditures.py` scripts (unrunnable, `(j, t, m)`) are deleted; the four coverage cells regrade `dropped` -> `absent`; all 21 Côte d'Ivoire tables frame-equal.
> - Resolves #2081. All 19 Mali EAC-I 2014-15 totals over 168 h are a main job plus an in-range second job; no source value is out of range and no calculation error. Documented in `Mali/_/CONTENTS.org`; nothing capped (ruling Q4: no change).
> - Addresses #2007. The printed form settles the gate's routing (11E.08 "Non ► Parcelle suivante") but not which answer is wrong for the 1,510 contradicting rows. Ruled 2026-12-20: serve the grid and key the contradicting rows. Recorded in `Mali/_/CONTENTS.org`; the keys land in the "plot_labor keys" follow-up.
> - Addresses #2079 (Mali half). `Mali/_/CONTENTS.org` records the direct-Wave stale-parquet caveat; the framework remedy stays open.
> - #2035 was fixed on development by `5fb736505` (PR #2171); this branch adds the Burkina Faso `CONTENTS.org` record only.
>
> Rulings applied: packet `DECISIONS.org` §G9 (Q1 `a x b`, Q3 gate keys, Q5 U3 stamp, Q6 tier B; Q2 to the cache lane; Q4 no change). Ledger: `.coder/ledger/sweep-ehcvm-a-20261220.md`.
>
> Cache cost (measured, `hashprobe.py`): every table hash moves (559 of 559, `build_transforms_fingerprint` 45 of 45), all through the renewed `_MALI_CROP_MAKE_DIGEST`; with that one constant restored in-process only Mali and Côte d'Ivoire move. The two ruling commits, probed one at a time, move only Mali (24 tables, 96 waves) and only Côte d'Ivoire (21 tables, 126 waves). A corpus-wide cold re-warm, to ship with the pending #2155 one.
>
> Follow-up owed after the labour lane's PR merges ("plot_labor keys", one PR): the `a x b` registration for Mali, Burkina Faso, Niger and Mali EAC-I 2017-18; the #2007 gate keys and the Niger/Mali rule (c) gate keys; the U3 member-day-sum stamp for Mali, Burkina Faso and Niger.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

## §13 Draft close comments and residuals

**#2035 (close; already resolved).**
> Fixed on development by `5fb736505` (merged in `6a8ec9b66`, PR #2171, 2026-12-19): `_food_iu._read_size` reads the four EMC 2014 fraction labels as stated sizes, so the 17,333 positive Burkina Faso 2014 reports (5,815 / 4,640 / 1,576 / 5,302 by label) now resolve in the IU modes; measured cold, all named and no spill-over (Metrology lane ledger `sweep-metrology-20261218.md`). The kilogram modes still infer these rows (median 0.375 kg for `Quart-Kg`, 0.46 for `Quart-Litre`); that is the food ladder, not Metrology. Recorded in `Burkina_Faso/_/CONTENTS.org` (2026-12-20). Closing.

**#2009 (comment once the PR merges; close with the "plot_labor keys" follow-up).**
> Served for Mali 2018-19 and 2021-22 (`Country('Mali').plot_labor()`, `Feature('plot_labor')`): family `PersonDays` from 16A.33/35/37, hired `Wage` from 16A.39/41/43 (totals paid, never multiplied) and hired `PersonDays` = Σ workers x days, by the maintainer's ruling of 2026-12-20. The form defines `b` as the total days per category; the data contradict that on 39-61% of the cells, and the ruling serves `a x b` as Burkina Faso and Niger do. Measured cold: family days 625,376 / 568,549 (3,057 / 2,691 households, as in the issue); hired days 369,759 / 219,333 and pay 103,035,575 / 77,741,780 FCFA (2,390 / 1,965 households, as in the issue); single-wave, pooled and three-country calls unique; EAC-I rows unchanged. Still owed, in the "plot_labor keys" follow-up after the labour lane's PR: the registry key naming `a x b`'s conflict with the form, which the ruling makes part of serving `a x b`, and the U3 member-day-sum stamp on the family rows (#2142). Left open for that follow-up, which resolves it.

**#1235 (close, once the PR merges).**
> Ruled 2026-12-20 (tier B). `CotedIvoire/_/missing_codes.yml` decodes `s16bq03a == 350` in the 2018-19 file to missing at the read; the line, its unit and its purchase and gift answers are kept. Evidence in the decision and in `CotedIvoire/_/CONTENTS.org`: 4,442 of the 4,444 in kilograms (herbicide and pesticide included), the quantity bought a median 0.14 of 350 where the other lines' bought equals used, no such code in the CAPI forms. Measured cold, 2018-19: `seed_kg` 729,913 -> 112,163 kg (1,122 -> 170 households; 115 households keep a partial total), `nitrogen_kg` 1,781,030 -> 1,603,934 kg; 2021-22 (82 lines at 350, 0.6%) and every other table unchanged. Closing.

**#2007 (comment once the PR merges; stays open).**
> Ruled 2026-12-20: keep serving the 11E.09 grid as `other` and key the rows the 11E.08 gate contradicts; `Effectif x Pers-Jours` stays, as a registered derivation. Both land in the "plot_labor keys" follow-up after the labour lane's PR. Recorded in `Mali/_/CONTENTS.org`.

**#2083 residual (new issue draft).**
> *Wave-tier `to_parquet` turns an all-number `object` column into text.* `local_tools.to_parquet`'s object guard (`local_tools.py:4495-4516`) stringifies every `object` column so that a genuinely mixed column can be written. A column decoded by the GH #1983 machinery is floats plus NA in `object` dtype, so a YAML-path wave table whose decoded column carries no other text is served as strings on cached Wave reads (Mali EHCVM GPS, #2083, fixed locally by a wave hook). Scope a numeric cast in the guard to columns whose non-null values are all real numbers, or have the decode return a numeric dtype. Both sites are in every build fingerprint: a corpus-wide re-warm. Needs a census of which wave tables carry such a column.

**#2079** stays open on framework work; the PR body says what this branch did.

**Q2** was ruled to the cache lane (exclude the reviewed Makefile digests, #2037 pattern); the issue draft that stood here is withdrawn.
