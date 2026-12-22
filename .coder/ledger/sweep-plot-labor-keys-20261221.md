# Prior-Art Ledger — plot_labor keys for Mali, Burkina Faso and Niger (#2007, #2009, #2142; G8, G9, G10)

> Per-task ledger. Lane `sweep/plot-labor-keys-20261221`, base GitHub
> development `8034b77db`. Owner: Sue (plot_labor keys owner). Rulings:
> `backlog-20261218/packet/DECISIONS.org` §G8 ("Niger labour gate"), §G9 (Q1
> jours unit, Q3 #2007, Q5 U3 stamp for Mali, "plot_labor keys follow-up"),
> §G10 (this PR is on the 0b release hold). Coordinator extensions of
> 2026-12-21, answering this ledger's Q1-Q4 below (§6): register Mali EAC-I
> 2014-15 a x b too (identical form wording); no gate key on Niger 2011-12's one
> contradiction; no gate-zero rows added; key all 1,514 Mali 2017-18
> contradictions. Cites `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`
> and the precedent ledger `.coder/ledger/labor-gate-20261220.md` (PR #2200,
> merge `5b50bfdea`) rather than copying them.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server failed to
connect (CONNECTION_CLOSED); call sites were swept with `rg`.

## §1 Task, restated

`plot_labor` is a script-path table (`materialize: make`) in Mali (EAC-I
2014-15 and 2017-18, EHCVM 2018-19 and 2021-22), Burkina Faso (EHCVM 2018-19
only) and Niger (ECVMA 2011-12 and 2014-15, EHCVM 2018-19 and 2021-22), index
`(t, i, plot_id, source)`. PR #2200 registered three framework derivations for
`plot_labor` in `lsms_library/derivations.yml` (`::plot_labor::member-day-sum`,
`::plot_labor::gate-zero`, `::plot_labor::gate-overruled`), scoped by
`countries:` to Tanzania and Uganda. This PR stamps the three countries, with
no served value moving (superseded by §15: ruling Q2 moves one Niger value,
0 -> 1 day):

1. **a x b (G9 Q1).** EHCVM non-family `PersonDays` is Σ workers x days
   (16A.39/41/43 `a_k` x `b_k`) in all three countries, and Mali EAC-I builds
   every block the same way (2017-18 11E and 7E `a1 x a2`; 2014-15 2B and 2F
   `a x b`, coordinator extension). The printed form says `b` is "le nombre de
   jours total effectué par ces personnes". A new framework entry,
   `::plot_labor::workers-times-days`, names the conflict.
2. **#2007 (G9 Q3).** Mali EAC-I 2017-18 keeps serving the 11E.09 grid; the
   rows whose positive days follow a gate "Non" carry
   `::plot_labor::gate-overruled` (1,510 PP 11E.08 source rows, plus 4 PH).
3. **Rule (c) gate keys (G8)** for Niger (all four waves) and Mali EHCVM.
4. **U3 (#2142, G9 Q5)** `::plot_labor::member-day-sum` on the rows summed from
   per-member or per-category day cells, and a `plot_labor_inputs(wave=None)`
   reader in each country module.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `member_day_sum`, `gate_days`, `derivation_keys`, `plot_labor_inputs` (dispatcher), the three key constants | `lsms_library/labor_days.py` | the #2200 rules | reuse unchanged: Tanzania and Uganda import `derivation_keys` / `gate_days` / `GATE_ZERO` / `GATE_OVERRULED`, and `framework_imports_fingerprint` folds the closure of each imported name (`_build_registry._closure_parts`), so editing them would re-warm both countries |
| new names in `labor_days.py` | same | `WORKERS_TIMES_DAYS`, `workers_times_days`, `line_keys`, `union_line_keys`, `said_no_beside` | new; enter only the importing countries' fingerprints |
| `union_keys`, `union_keys_by_group`, `MULTI_SEP` | `lsms_library/derivations.py` | key union on a sum (GH #871, #905) | reuse |
| `call_inputs` | `lsms_library/derivations.py` | runs `inputs` under `missing_codes.native()`; a `country` parameter gets the country; `waves: all` + defaulted `wave` is called bare | reuse; the new entry is `waves: all` |
| `Country.derivation_inputs` | `lsms_library/country.py` | passes `country=self.name` (`Burkina_Faso`), walks `i` with `state='raw'` | reuse |
| `mali.plot_labor_finalize`, `mali.ehcvm_plot_labor` | `countries/Mali/_/mali.py` | EAC-I collapse; EHCVM builder | extend (a parallel `Derivation` path; numeric code untouched) |
| `niger.plot_labor_ehcvm`, `niger._finish_plot_labor`, the ECVMA `_rows` | `countries/Niger/_/niger.py`, `2011-12` / `2014-15/_/plot_labor.py` | builders | extend likewise |
| Burkina `plot_labor_ehcvm`, `_finish_plot_labor` | `countries/Burkina_Faso/2018-19/_/plot_labor.py` | self-contained clone of Niger's | extend likewise |
| Tanzania `plot_labor_inputs` | `countries/Tanzania/_/tanzania.py` | the reader standard (cells as read under their names, plus cells as summed) | model |

## §3 Definitions in force

- Rule (c): `derivations.yml` `::plot_labor::gate-zero` rule text; ruling A1/U17,
  Q1, Q2, Q5, Q6 (`.coder/ledger/labor-gate-20261220.md`).
- A key is attached only to a row whose `PersonDays` is served (`labor_days.derivation_keys`):
  a key on an NA row would rescue it from `dropna(how='all')`.
- Two keys on a row are joined with `MULTI_SEP` in `union_keys` order.
- `plot_labor.Derivation` is declared once, canonically (`data_info.yml`, `optional: true`); no
  country `data_scheme.yml` names it (`tests/test_derivations.py::test_nothing_in_a_data_scheme_names_a_derivation`).

## §4 Invariants and country idiosyncrasies

Read in full before any edit (CONTENTS, including TODO/WAITING/LOGBOOK):

- **Mali** — two instruments under one country: EAC-I (2014-15, 2017-18) and
  EHCVM (2018-19, 2021-22), with household ids namespaced per instrument
  (`eaci14_i`, `eaci17_i`, `ehcvm_household_ids`; GH #1494) because the id
  spaces collide. #2007: 11E.08 "Non ► Parcelle suivante", yet 1,510 Non rows
  carry a positive 11E.09 grid. Every EAC-I non-family grid asks "le nombre de
  jours total effectué par ces personnes" under an "Effectif | Nbr jours" (2014-15
  2B) / "Effectif | Jours" (2F), "Effectif | Nbres Pers-Jours" (2017-18 11E) or
  "Effectif | Personnes-Jours" (7E) header, and the builders serve the product.
  The EAC-I wave scripts read with labels (the gates come back "Oui" / "Non" /
  "Manquant"); #2007's keys read them a second time as codes.
  `plot_labor_finalize` blanks a summed line equal to an EAC-I code (99, 999,
  ...) a second time, after the component masking: a genuine 99 person-day
  line is served blank (observation, not changed here). `_MALI_CROP_MAKE_DIGEST` pins Mali's Makefile in every
  table's fingerprint: the Makefile is not touched here.
- **Burkina Faso** — `plot_labor` is built for 2018-19 only, by a
  self-contained wave script (no `import niger`; the country module is not
  imported). The form says "jours total"; `b < a` on 811 of 1,801 men's
  preparation cells.
- **Niger** — ECVMA asks post-planting and post-harvest as two passages on two
  files, summed per `(plot, source)`; its gate convention was "the No wins"
  (`days.where(gate != 2, 0)`), unregistered. 2014-15's household key is
  `(GRAPPE, MENAGE, EXTENSION)` (#679), and 405 post-harvest parcel keys repeat
  (912 rows, 273 households), summed by `_finish_plot_labor`. The gates carry a
  labelled code 9 ("missing"), tier-A `role: keep`: not a No. Day cells blank
  99 and 999, the wage 999999 (`_coerce_days`, `_coerce_wage`).
- Missing-value codes: no labour day, worker or wage cell of the three
  countries is decoded by tier A or tier B (only gates, `role: keep`), so the
  inputs, read natively, carry the cells the build summed.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| per-row keys | new `labor_days.line_keys` | `derivation_keys` knows no a x b key, and changing it moves Tanzania and Uganda |
| keys of a summed row | new `labor_days.union_line_keys` | the Tanzania Q5 / Uganda Q6 rule for a gate zero beside recorded days, plus `union_keys` |
| a x b value | builders unchanged; `labor_days.workers_times_days` is the registered function | values frame-equal |
| inputs | one reader per country module, Tanzania's shape | CLAUDE.md Derived Values step 4 |

## §6 Open questions

Q1-Q4 were put to the coordinator on 2026-12-21 and answered the same day
(defaults accepted). The maintainer ruled on Q2, Q3, U3 and the Q1
extension later on 2026-12-21 (relayed by the coordinator):

- **Q2: yes.** Niger's ECVMA follows rule (c): the 2011-12 post-planting
  2A.26a line (a No beside 1 recorded day) is served its 1 day, keyed
  `gate-overruled` beside `member-day-sum`, as Mali 2017-18. The only
  served value this PR changes. Commit after `020461878` (§15).
- **Q3: no gate-zero rows in this PR.** A residual issue proposes one
  decision for EHCVM and ECVMA together (draft in §12).
- **U3: confirmed.** The ECVMA per-category totals are `member-day-sum`.
- **Q1 extension (`ad22dddaf`, Mali EAC-I 2014-15): keep it**; the CONTENTS
  wording stands.

Q1. **Mali EAC-I 2014-15 a x b.** ANSWERED (coordinator extension of G9 Q1):
    register it, in its own revertable commit. The 2014-15 forms say "le nombre
    de jours total effectué par ces personnes" in 2B.07, 2B.09, 2F.06, 2F.08,
    2F.12 and 2F.14.
    **Finding on the premise (2026-12-21, read after the answer):** the
    QUESTIONS are worded identically (2B as 11E, 2F as 7E; P1 and P2
    questionnaires of both waves, `out/plk-docs/`), the HEADINGS are not:
    2014-15 heads the second column "Nbr jours" (2B) / "Jours" (2F), 2017-18
    "Nbres Pers-Jours" (11E) / "Personnes-Jours" (7E); and 2014-15's variable
    labels read "Nombre de jours que les hommes ont travaillé"
    (`scripts-plk/plk_labels.py`). So in 2014-15 only the question conflicts
    with a x b. Registered as answered, with the difference stated in the
    rule and CONTENTS; reported to the coordinator.

Q2. **Niger 2011-12, one mutual-aid line served 0 over a recorded day.**
    RULED 2026-12-21: (b), apply rule (c). Was open: Post-planting 2A.26a ("Gayya ou Bogou") is
    answered No on one parcel whose day cells record 1 day. "The No wins"
    serves 0 there; rule (c) would serve the 1 day with `gate-overruled`.
    G8 says "keys only", so the value is unchanged and the line carries no
    key (neither gate key is true of it). The other 11 Niger ECVMA gate blocks
    hold no No beside a recorded day (table below).
    - (a) Leave it (as built): one unregistered No-wins zero stays.
    - (b) Apply rule (c) to it: 1 row moves by 1 day, keyed gate-overruled;
      no extra re-warm if decided before this PR merges.
    Recommendation (b): one rule for every Niger gate.

Q3. **Gate-zero rows in EHCVM.** RULED 2026-12-21: none in this PR;
    residual issue drafted (§12). Was open: Rule (c) fills 0
    where a No gates blank cells. The EHCVM builders serve no row at all
    there, so on the served rows rule (c) yields no gate key (no No sits
    beside any day, worker or pay cell, in any EHCVM wave). Adding the rows
    would add, per wave:

    | | family: all three phase gates No, cells blank | hired: all three gates No |
    |---|---|---|
    | Mali 2018-19 | 306 | 2,756 |
    | Mali 2021-22 | 288 | 3,143 |
    | Niger 2018-19 | 166 | 3,745 |
    | Niger 2021-22 | 65 | 3,383 |

    One-line answer wanted: **add gate-zero rows, or leave them out.** Left out
    here (G8, "keys only"). Adding them changes served rows (Tanzania's
    analogue, Q5, added 94 family rows) and would re-warm Mali and Niger again
    if decided after this PR merges.

Q4. **#2007 scope.** ANSWERED: key all 1,514 2017-18 contradictions (1,510 PP
    11E.08, plus 7E.06 1, 7E.08 2, 7E.12 1 in PH).

## Raw gate counts (`scripts-plk/plk_count.py`, base `8034b77db`, `out/plk-logs/count.json`)

"No" rows by what the gated cells hold. Positive is judged on the cells as the
builder sums them (Niger: 99/999 blank; Mali EAC-I: persons x days with the
EAC-I codes blank).

Niger ECVMA:

| wave | passage | source | gate | No | No, cells blank | No, positive | No, zeros only |
|---|---|---|---|---|---|---|---|
| 2011-12 | PP | hired | as02aq27a | 5,779 | 5,779 | 0 | 0 |
| 2011-12 | PP | other | as02aq26a | 6,102 | 6,101 | **1** (1 day) | 0 |
| 2011-12 | PH | hired | as02aq35a | 4,965 | 4,965 | 0 | 0 |
| 2011-12 | PH | hired | as02aq43a | 5,687 | 5,687 | 0 | 0 |
| 2011-12 | PH | other | as02aq34a | 5,681 | 5,681 | 0 | 0 |
| 2011-12 | PH | other | as02aq42a | 5,855 | 5,855 | 0 | 0 |
| 2014-15 | PP | hired | AS02AQ24A | 4,517 | 4,517 | 0 | 0 |
| 2014-15 | PP | other | AS02AQ23A | 4,748 | 4,748 | 0 | 0 |
| 2014-15 | PH | hired | AS02AQ35A | 3,682 | 3,682 | 0 | 0 |
| 2014-15 | PH | hired | AS02AQ43A | 4,165 | 4,165 | 0 | 0 |
| 2014-15 | PH | other | AS02AQ34A | 4,463 | 4,463 | 0 | 0 |
| 2014-15 | PH | other | AS02AQ42A | 4,588 | 4,588 | 0 | 0 |

No hired gate's No has a recorded wage. Code 9 occurs on 2 + 1 (2011-12 PP)
and 5 + 4 (2014-15 PP) gates and 1 (2011-12 PH 42A, beside days): not a No.

EHCVM s16a (every wave, every gate): no No beside any family day cell, and no
No beside any non-family worker, day or pay cell.

Mali EAC-I (persons x days positive under a No):

| wave | passage | block | gate | No | No, positive (person-days) |
|---|---|---|---|---|---|
| 2014-15 | PP | 2B family / hired / other | s2bq04 / 06 / 08 | 230 / 7,822 / 8,614 | 0 / 0 / 0 |
| 2014-15 | PH | 2F six blocks | s2fq03, 05, 07, 09, 11, 13 | 461, 8,216, 8,621, 687, 7,817, 7,703 | 0 each |
| 2017-18 | PP | 11E family / hired / other | s11eq04 / 06 / 08 | 193 / 20,772 / 24,040 | 0 / 0 / **1,510** (328,030.2) |
| 2017-18 | PH | 7E 05 / 07 / 09 / 11 / 13 / 15 | s7eq04 / 06 / 08 / 10 / 12 / 14 | 0 / 21,259 / 21,905 / 0 / 19,917 / 18,769 | 0 / **1** (12) / **2** (21) / 0 / **1** (2) / 0 |

## §7 Commits, tests and mutants (appended per item)

| item | commit | data-free tests (node) | served tier (node) |
|---|---|---|---|
| A. member-day-sum, Mali / Burkina / Niger (#2142, G9 Q5) | `3d5a2e4d8` | 113 passed (`plk-tA2`) | 6 passed (`plk-sA2`) |
| B. workers-times-days, EHCVM hired + Mali 2017-18 (#2009, G9 Q1) | `896d4583b` | 116 passed (`plk-tB1`) | 16 passed (`plk-sB1`, incl. gh2009) |
| B'. 7E heading quoted as printed (prose) | `4853a8c72` | -- | -- |
| B2. workers-times-days, Mali 2014-15 (coordinator extension) | `ad22dddaf` | 115 passed (`plk-tB2`, `plk-tB2b` after the prose fix) | 12 passed (`plk-sB2`) |
| C. rule (c) gate keys, Niger + Mali EHCVM (G8, keys only) | `28c0fa0eb` | 120 passed (`plk-tC1`) | 24 passed (`plk-sC1`, incl. gh2009) |
| D. #2007 gate-overruled keys, Mali 2017-18 (G9 Q3) | `df28e3595` | 122 passed (`plk-tD2`) | 23 passed + the gate-label test 2 passed after a fix (`plk-sD1`, `plk-sD3`; 7E.04 / 7E.10 hold no No, so the label test now pins code 2 per file, not per gate) |
| D'. call-site pins for D (a surviving mutant) + one docstring | `f503a0a60` | 26 passed in `test_plot_labor_keys_ehcvm.py` (`plk-mutD`) | -- |
| final, at `d88019be8` | -- | **123 passed** (`plk-tF`) | **24 passed** (`plk-sF`) |

The served tier reproduces, from `derivation_inputs` alone, every served row
carrying each key (both directions, values to 1e-9) and checks every served
row with days in a modelled wave carries exactly the key the inputs give it.
Tests run with `--dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, in
step clones with the patch applied (`scripts-plk/plk_pytest.sh`).

## §8 Cache hashes (`scripts-plk/hashprobe.py`, `hashcmp.py`; corpus-wide, private roots)

Base `8034b77db` against code head `df28e3595`, and the positive control
(head plus one no-op statement in `labor_days.line_keys`) against head:

| | `Country._table_cache_hash` | `Wave._input_hash` | `build_transforms_fingerprint` | `framework_imports_fingerprint` |
|---|---|---|---|---|
| base -> head | **74 of 559**: Burkina Faso 25, Mali 24, Niger 25 (every table of the three) | **271 of 2,345**: Burkina Faso 75, Mali 96, Niger 100 (30 `None` both sides) | **0 of 45** | **2 of 38**: Mali, Niger |
| head -> control | 74 of 559, the same three countries | 221 of 2,345: Burkina Faso 25, Mali 96, Niger 100 | 0 of 45 | 2 of 38: Mali, Niger |

Tanzania and Uganda move in neither: the existing `labor_days` names they
import are untouched, and the new names enter only the closures of the
countries that import them. Burkina's control movement is its 2018-19 wave
script (the only Burkina file importing `labor_days`), so 25 wave hashes, and
its country module does not import `labor_days` (no `fwimp` move); base -> head
moves all its waves because `burkina_faso.py` gained `plot_labor_inputs` (a
`binp:` file of every wave). Cost: one cold re-warm of Mali, Burkina Faso and
Niger, which G10 schedules before the release. Logs:
`out/plk-logs/hash-{base,hD,ctl}.json`.

`f503a0a60` (a test and one docstring in `labor_days.plot_labor_inputs`,
which no country imports) moves nothing against `df28e3595`: 0 of 559, 0 of
2,345, 0 of 45, 0 of 38 (`hash-hE.json`). The commits after it touch only
CONTENTS and this ledger.

## §9 Served frames, base against head (cold, private roots)

`scripts-plk/plk_measure.py` builds every table of the country cold in the
step's own data root and pickles it with its `attrs` and warnings;
`plk_allcmp.py` compares base `8034b77db` (`out/plk-base-{ml,bf,ne}`) with code
head `df28e3595` (`out/plk-hD-{ml,bf,ne}`, steps `plk-hD-*`); `plk_keys.py`
counts the keys (`out/plk-logs/cmpD.log`, `keysD.json`).

| country | tables | frame-equal | `plot_labor` |
|---|---|---|---|
| Mali | 23 | 22 | 73,465 rows both sides; equal once `Derivation` is dropped; `attrs` differ in `derivations` only; warnings equal |
| Burkina Faso | 24 | 23 | 16,987 rows; same |
| Niger | 24 | 23 | 53,041 rows; same |

Every other table of the three countries is frame-equal, `attrs` and warnings
included: Mali `assets`, `cluster_features`, `community_prices`,
`crop_production`, `food_acquired`, `food_coping`, `food_expenditures`,
`food_prices`, `food_quantities`, `food_security`,
`household_characteristics`, `household_roster`, `housing`,
`individual_education`, `interview_date`, `livestock`, `people_last7days`,
`plot_features`, `plot_inputs`, `sample`, `shocks`, `subjective_well_being`;
Burkina Faso the same list plus `months_food_inadequate`; Niger the same
list less `food_coping`, plus
`cultivation_records` and `farm_cost_operands`. No row anywhere carries a key
with `PersonDays` NA.

Served rows by wave, source and key (`+` joins two keys on a row; "unkeyed"
rows have `PersonDays` NA unless stated):

| country | wave | source | key | rows | person-days on those rows |
|---|---|---|---|---|---|
| Mali | 2014-15 | family | WTD | 9,617 | 1,086,589 |
| | | hired | WTD | 2,826 (4 unkeyed, no days) | 108,368 |
| | | other | WTD | 2,396 | 218,992 |
| | 2017-18 | family | WTD | 24,038 | 6,781,102.5 |
| | | hired | WTD | 6,733 | |
| | | hired | GO+WTD | **2** | 139 |
| | | other | WTD | 4,929 | |
| | | other | GO+WTD | **1,512** | 632,874.2 |
| | 2018-19 | family | MDS | 7,003 | 625,376 |
| | | hired | WTD | 4,567 | 369,759 |
| | 2021-22 | family | MDS | 6,343 | 568,549 |
| | | hired | WTD | 3,495 | 219,333 |
| Burkina Faso | 2018-19 | family | MDS | 12,368 | 1,500,898 |
| | | hired | WTD | 4,619 | 234,919 |
| Niger | 2011-12 | family | MDS | 6,521 | 347,345 |
| | | hired | MDS | 1,702 | 23,823 |
| | | hired | GZ | 4,859 | 0 |
| | | other | MDS | 983 | 9,363 |
| | | other | GZ | 5,577 | 0 |
| | | other | unkeyed, **with** days | 1 | 0 (the Q2 No-wins line) |
| | 2014-15 | family | MDS | 5,315 | 382,105 |
| | | hired | MDS | 1,549 | 25,566 |
| | | hired | GZ | 3,761 | 0 |
| | | other | MDS | 783 | 10,273 |
| | | other | GZ | 4,527 | 0 |
| | 2018-19 | family | MDS | 6,518 | 422,499 |
| | | hired | WTD | 2,939 | 127,432 |
| | 2021-22 | family | MDS | 5,662 | 378,912 |
| | | hired | WTD | 2,344 | 79,068 |

MDS `::plot_labor::member-day-sum`, WTD `::plot_labor::workers-times-days`,
GZ `::plot_labor::gate-zero`, GO `::plot_labor::gate-overruled`. Person-days
are the served row's whole sum (Mali EAC-I sums both passages into one row,
so a GO row's 632,874.2 includes post-harvest days; the 1,510 post-planting
11E.08 lines themselves carry 328,030.2). Mali's 1,514 GO rows are exactly
the 1,514 contradicting source lines (1,510 + 4): no two fell into one served
row. GO is 0 in Niger and in Mali EHCVM (the interview skips a grid after a
No); Burkina carries no gate key (not in G8).

`attrs['derivations']` on the served frame (rows per key): Mali WTD 60,115,
MDS 13,346, GO 1,514; Burkina Faso MDS 12,368, WTD 4,619; Niger MDS 29,033,
GZ 18,724, WTD 5,283, GO 0 (listed at 0: Niger is in the entry's
`countries`, no row carries it).

**Observation, not changed here (pre-existing):** `mali.plot_labor_finalize`
blanks a split whose summed person-days equal a value of `_LABOR_SENTINELS`,
after the scripts have already masked the component cells, so a genuine sum
of 99 is served blank: 13 splits in 2014-15 (12 family, 1 other) and 148 in
2017-18 (141 family, 4 other, 3 hired), every one at 99
(`scripts-plk/plk_sent.py`, `out/plk-logs/sent.json`). A blanked split adds
no key, so the keys stay consistent with the served sums.

`ll.derivations()` at `f503a0a60` (`out/plk-logs/regs.log`) lists the four
`plot_labor` entries with `countries`: gate-overruled Mali, Niger, Tanzania,
Uganda; gate-zero Niger, Tanzania, Uganda; member-day-sum Burkina_Faso, Mali,
Niger, Tanzania, Uganda; workers-times-days Burkina_Faso, Mali, Niger.
`derivation_inputs` is exercised by the served tier for every (country, key)
pair, both directions.

## §10 Mutants (`scripts-plk/plk_mutants.py`; one snippet replaced, its tests run, the file restored)

Data-free tier, `out/plk-logs/mutants.json` and `mutants-D.json`; served tier
(`requires_s3`, cold in the step's root), `mutants-S.json`, `-S1b`, `-S4`:

| item | mutant | killed by |
|---|---|---|
| A | `union_line_keys` drops the all-gate-zero rule | 2 tests |
| A | `line_keys` keys unserved lines | 1 |
| A | Burkina family lines unstamped | 1 |
| A | Mali `plot_labor_finalize` drops the keys | 1 |
| A | Niger ECVMA No-wins lines keyed as sums | 1 |
| B | Niger EHCVM hired unstamped | 1 |
| B | `workers_times_days` sums an all-NA line to 0 | 1 |
| B | WTD registered for Tanzania too | 1 |
| B2 | one Mali 2014-15 piece unkeyed | 1 |
| C | Niger ECVMA gate zero dropped | 2 |
| C | `said_no_beside` ignores the amounts | 3 |
| C | Mali EHCVM family gates on the wrong phase grids | 1 |
| C | Niger EHCVM hired gate-overruled unstamped | 1 |
| C | gate-zero unscoped from Niger in `derivations.yml` | 1 |
| D | any No overrules (`said_no_beside` without amounts) | 1 |
| D | 7E.06 / 7E.12 grids swapped at the call site | **survived** the helper test; killed after `f503a0a60` by the call-site test, and in the served tier |
| D | post-planting mutual aid checked against the hired gate | 1 (call-site test) |
| D | Mali 2017-18 gate-overruled unstamped | 1 |
| served | Niger inputs read the post-planting file only | 4 errors (the model cannot be built: `KeyError` on the post-harvest `_summed` columns) |
| served | Niger inputs keep 99 / 999 in `<name>_summed` | 2 failed ("46 member-day-sum rows not served") |
| served | Mali 2017-18 PH grids swapped | 1 failed |
| served | Mali 2017-18 GO unstamped | 1 failed |

23 of 23 killed at `f503a0a60`; one (the call-site swap) only after the
test that commit adds.

## §11 Merge-tree (`git merge-tree --write-tree`, 2026-12-21)

Clean (exit 0, no conflicts) against GitHub development `386659e7c` (fetched
2026-12-21; base `8034b77db` is its ancestor) and against every
`origin/sweep/*` branch not merged into it that touches any file of this
diff: agw-consumption, agw-docs, agw-ehcvm-malawi, agw-nigeria-niger,
agw-uganda, cache-20261220, crop-disposition, crop-kg, ehcvm-b-20261220,
ethiopia-followup, framework-20261220, framework-g123, framework-g13-fix,
framework-small, mali-sex-2168, missing-code-decisions,
tanzania-nps-plots.

Re-run at `d88019be8` (19 refs): clean except `crop-kg-20261221`, which moved
at 16:03 and now conflicts in `AGENTS.md` and `Ethiopia/_/CONTENTS.org`, files
this branch does not touch. It conflicts identically with this branch's base
`8034b77db` and with development `386659e7c`: the conflict is between crop-kg
and development, not this branch. Every file this branch shares with crop-kg
(Burkina Faso, Mali and Niger CONTENTS) auto-merges.

## §12 Draft PR body (NOT posted; the coordinator opens the PR)

Title: plot_labor: registry keys for Mali, Burkina Faso and Niger (release hold G10)

````markdown
**On the release hold (G10).** Registry keys for every `plot_labor` row of
Mali, Burkina Faso and Niger, plus **one served value change**: Niger
2011-12 household `12509`, plot `18_1`, `other` (post-planting mutual aid,
2A.26a) is served the 1 recorded day beside its gate's "No", where it was
served 0 (ruling Q2). Nothing else served moves: every other table of the
three countries is frame-equal, cold, base against head, and `plot_labor`
is equal on every other row once `Derivation` is dropped. Cost: one cold
re-warm of the three countries (74 of 559 table hashes, all theirs).

### Rulings this implements

| ruling | what it says | where |
|---|---|---|
| G9 Q5 / U3 (#2142) | key the per-member day sums; Niger ECVMA's per-category totals count (confirmed 2026-12-21) | `3d5a2e4d8` |
| G9 Q1 (#2009) | register workers x days, naming its conflict with the printed form; Mali EAC-I 2014-15 included (coordinator extension, kept by the maintainer 2026-12-21) | `896d4583b`, `4853a8c72`, `ad22dddaf` |
| G8 | rule (c) gate keys for Niger and Mali EHCVM, keys only | `28c0fa0eb` |
| G9 Q3 (#2007) | Mali 2017-18 keeps serving the grid and keys the 1,514 gate-contradicting lines | `df28e3595`, `f503a0a60` |
| Q2 (2026-12-21) | Niger ECVMA follows rule (c): a recorded day beside a No is served, keyed `gate-overruled` | `7eddbd70c` |
| Q3 (2026-12-21) | no gate-zero rows in this PR; one later decision for EHCVM and ECVMA together (residual issue below) | -- |

### Measured (cold, private roots, base `8034b77db`)

- Mali 22 of 23 tables, Burkina Faso 23 of 24, Niger 23 of 24 frame-equal,
  `attrs` and warnings included. `plot_labor` keeps its rows (73,465 /
  16,987 / 53,041) and its values, except Niger's one row above; `attrs`
  differ in `derivations` only. No key sits on a row with `PersonDays` NA.
- Served rows per key: Mali workers-times-days 60,115, member-day-sum 13,346,
  gate-overruled 1,514 (all 2017-18, each also workers-times-days); Burkina
  member-day-sum 12,368, workers-times-days 4,619; Niger member-day-sum
  29,034, gate-zero 18,724, workers-times-days 5,283, gate-overruled 1.
  Per wave and source: ledger §9 and §15.
- `ll.derivations()` lists the four entries with their countries;
  `derivation_inputs` reproduces every keyed served row in both directions.
- Hashes: `Country._table_cache_hash` 74 of 559 (Burkina Faso 25, Mali 24,
  Niger 25), `Wave._input_hash` 271 of 2,345, `build_transforms_fingerprint`
  0 of 45, `framework_imports_fingerprint` 2 of 38 (Mali, Niger). Tanzania
  and Uganda do not move. A positive control (a no-op in
  `labor_days.line_keys`) moves the same three countries only.
- Tests at head: data-free 125 passed, served 24 passed; the Niger and
  plot_labor test files, both tiers, 534 passed; every test naming these
  entries (82 files) passed before Q2. 29 mutants, all killed.
- Merge-tree clean against GitHub development and the open sweep branches
  that touch these files (ledger §15).

### Observation (pre-existing, not changed)

`mali.plot_labor_finalize` blanks a summed EAC-I line equal to a sentinel:
13 lines in 2014-15 and 148 in 2017-18, every one a genuine sum of 99.

Addresses #2007: the 1,514 contradicting lines are keyed `gate-overruled`,
and `Effectif x Pers-Jours` is registered (workers-times-days). Still open:
whether the contradicting rows are mutual aid at all. #2007's own count
finds 1,045 / 337 / 166 of them also carrying a positive third-column
amount that looks like pay (a field-alignment question).

Addresses #2009: workers x days is registered with its conflict with the
printed form, for Mali, Burkina Faso and Niger EHCVM and both Mali EAC-I
waves, and the EHCVM family rows carry member-day-sum. Still open: nothing
from the rulings. The registry records the conflict; it does not resolve
whether the forms' "jours total" or the data's `b < a` is right.

Addresses #2142: Mali, Burkina Faso and Niger are listed, stamped and have
readers. Still open: the ten other countries with `plot_labor` (Benin,
CotedIvoire, Ethiopia, GhanaLSS, GhanaSPS, Guinea-Bissau, Malawi, Nigeria,
Senegal, Togo), each at its own re-warm; which of them sum day cells is not
established here.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````

### Residual issue draft (ruling Q3; NOT filed)

Title: plot_labor: one rule for a gate "No" over blank cells across EHCVM and ECVMA (gate-zero rows)

````markdown
`plot_labor` treats a labour gate answered "No" over blank day cells in two
ways in the same countries, depending on the instrument. The served
per-parcel means therefore do not measure the same thing across waves.

- **ECVMA (Niger 2011-12, 2014-15)** serves the line as 0 and keys it
  `::plot_labor::gate-zero`. Tanzania and Uganda do the same (rule (c)).
- **EHCVM (Mali, Niger 2018-19 and 2021-22; Burkina Faso 2018-19)** serves no
  row for a parcel whose three phase gates are all "No". The interview skips
  the grid, and the builder emits only rows with days.

Counts (parcel rows: served gate-zero rows in ECVMA; all-No parcels with no
row in EHCVM) and the mean `PersonDays` per served row, with the EHCVM mean
recomputed as if each all-No parcel were served a 0:

| country | wave | instrument | source | rows with recorded days | gate-zero rows served | all-No parcels, no row | mean per served row | mean if all-No parcels served 0 |
|---|---|---|---|---|---|---|---|---|
| Niger | 2011-12 | ECVMA | hired | 1,702 | 4,859 | -- | 3.6 | 3.6 |
| Niger | 2011-12 | ECVMA | mutual aid | 984 | 5,577 | -- | 1.4 | 1.4 |
| Niger | 2014-15 | ECVMA | hired | 1,549 | 3,761 | -- | 4.8 | 4.8 |
| Niger | 2014-15 | ECVMA | mutual aid | 783 | 4,527 | -- | 1.9 | 1.9 |
| Niger | 2018-19 | EHCVM | non-family | 2,939 | 0 | 3,745 | 43.4 | 19.1 |
| Niger | 2018-19 | EHCVM | family | 6,518 | 0 | 166 | 64.8 | 63.2 |
| Niger | 2021-22 | EHCVM | non-family | 2,344 | 0 | 3,383 | 33.7 | 13.8 |
| Niger | 2021-22 | EHCVM | family | 5,662 | 0 | 65 | 66.9 | 66.2 |
| Mali | 2018-19 | EHCVM | non-family | 4,567 | 0 | 2,756 | 81.0 | 50.5 |
| Mali | 2018-19 | EHCVM | family | 7,003 | 0 | 306 | 89.3 | 85.6 |
| Mali | 2021-22 | EHCVM | non-family | 3,495 | 0 | 3,143 | 62.8 | 33.0 |
| Mali | 2021-22 | EHCVM | family | 6,343 | 0 | 288 | 89.6 | 85.7 |
| Burkina Faso | 2018-19 | EHCVM | non-family | 4,619 | 0 | 7,803 | 50.9 | 18.9 |
| Burkina Faso | 2018-19 | EHCVM | family | 12,368 | 0 | 64 | 121.4 | 120.7 |

ECVMA "rows with recorded days" are the rows keyed member-day-sum (the sum
of a row's two passages), and its mean per served row includes the gate
zeros. The EHCVM all-No parcels are rows of `s16a` whose three family gates
(16A.32 / 34 / 36) or three non-family gates (16A.38 / 40 / 42) are all
"No", with blank cells (`scripts-plk/plk_count.py`, base `8034b77db`). Burkina
Faso is not in ruling G8 and carries no gate key today; it is listed here
because one decision would cover it.

**Per-parcel-mean consequence.** A user who averages hired `PersonDays` over
served rows gets "days per parcel asked" in ECVMA and "days per parcel that
used the labour" in EHCVM. In Niger, mean hired days per served row go from
4.8 (2014-15) to 43.4 (2018-19). Most of that jump is the change of
denominator: with the 3,745 all-No parcels served 0, 2018-19 is 19.1. Family
labour barely moves, because few parcels answer "No" to all three family
phases. Sums are unaffected either way: a gate zero adds 0 days.

**One decision, three options:**
- (a) Serve EHCVM gate-zero rows, keyed `::plot_labor::gate-zero`, as ECVMA,
  Tanzania and Uganda do. This adds the rows above (Mali 6,493, Niger 7,359,
  Burkina Faso 7,867 if included), and per-parcel means fall to the last
  column. One re-warm of each country.
- (b) Stop serving ECVMA gate-zero rows, as EHCVM does. This drops Niger's
  18,724 gate-zero rows, makes Niger disagree with Tanzania and Uganda, and
  leaves the gate-zero entry for those two only.
- (c) Leave both. The keys disclose the ECVMA zeros (countable from
  `Derivation`), but the EHCVM absence is visible only in the source file.

Recommendation: (a), rule (c) everywhere. Its cost is one re-warm per
country, best bundled with the next.

-- Sue
````

## §13 Review follow-ups (2026-12-21)

- **Every test that names the shared entries or touched modules**
  (`rg -l 'labor_days|plot_labor|gate-zero|gate-overruled|member-day-sum|workers-times-days|raw_variables|framework_records' tests/`,
  82 files, at `60ea60d27`): data-free 3,054 passed, 15 skipped, 1 xfailed
  (`plk-tG`); served tier on the plot_labor / derivation / Tanzania / Uganda /
  Mali / Niger files among them (11 files: `test_plot_labor_derivation_inputs`,
  `test_plot_labor_derivations`, `test_derivations`,
  `test_gh2142_uganda_2019_family_roster`, `test_gh2003_tanzania_sdd_family_days`,
  `test_uganda_plot_labor_flag`, `test_gh1960_plot_labor_site_q`,
  `test_gh2013_niger_2014_ph_harvest_labor`,
  `test_tanzania_2020_21_plot_labor_script`, `test_gh1287_mali_actual_declarations`,
  `test_niger_five_compiler_declarations`) 14 passed (`plk-sG`).
- **Gate-zero `Wage` in Niger:** all 18,724 Niger gate-zero rows serve `Wage`
  NA (hired 4,859 + 3,761, other 5,577 + 4,527; `plk_gzwage.py`). The entry's
  `columns: [PersonDays, Wage]` is Tanzania's (which fills a blank hired
  Wage with 0); its Niger sentence already says "the hired Wage is never
  filled", so no change.
- **Niger CONTENTS:** the member-day-sum bullet from item A said a No-set 0
  line's row "carries none"; since item C such rows carry the gate zero.
  Corrected (CONTENTS is not hashed).

Disclosures for the report:
- More commits than one per item: the prose fix `4853a8c72`, the call-site
  test `f503a0a60` and the ledger commits, because published commits are
  never amended.
- `test_gate_code_two_is_no` pins code 2 = "Non" per FILE where a gate holds
  no No (Mali 7E.04 / 7E.10 hold none), and still requires every gate that
  holds a 2 to label it "Non".
- Niger ECVMA hired and mutual-aid rows are keyed member-day-sum although
  their cells are per-CATEGORY totals (men, women, children), not member
  cells: this lane's reading of U3 ("summed from per-member or per-category
  day cells"), stated in the entry's rule and Niger CONTENTS.
- Niger is listed under gate-overruled with 0 rows; the one row where rule
  (c) would apply it (Q2) is served 0 with no key. (Superseded by §15: after
  ruling Q2 that row serves 1 day keyed gate-overruled, and Niger has 1
  gate-overruled row.)

## §14 Final state before ruling Q2, and which SHA each measurement is at

(Superseded for Niger by §15: Q2 changed one Niger value at `7eddbd70c`.
Mali and Burkina Faso measurements stand: `7eddbd70c` touches no file of
theirs and no build input of theirs, and their hashes do not move.)

- Cold base-vs-head frames, key counts, the positive control and the 17
  data-free mutants: code head `df28e3595`. Later commits: `f503a0a60` (a test,
  one docstring), `d88019be8` / `60ea60d27` (ledger, Mali CONTENTS),
  `a9b615832` (Niger CONTENTS, ledger), this one (ledger): no build input
  changes.
- Hash probe at `a9b615832` against `df28e3595`: 0 of 559, 0 of 2,345, 0 of
  45, 0 of 38 (`hash-hF.json`); against base the same 74 / 271 / 0 / 2 as §8.
  `.coder/` is not a build input.
- Tests: `d88019be8` 123 data-free + 24 served (the seven lane files);
  `60ea60d27` the 82-file sweep (§13); served-tier mutants at `df28e3595` /
  `f503a0a60`.
- Merge-tree at `a9b615832`, after a fresh fetch: clean against GitHub
  development `cb79949e3` (base `8034b77db` is its ancestor) and every open
  `origin/sweep/*` branch touching these files (18 refs), except
  `crop-kg-20261221`, which conflicts with development itself in `AGENTS.md`
  and Ethiopia CONTENTS (files this branch does not touch).

## §15 Ruling Q2 implemented (`7eddbd70c`, 2026-12-21)

Both Niger ECVMA scripts' `_rows` now read
`days = days.mask(gate.eq(2) & days.isna(), 0)` in place of
`days.where(gate != 2, 0)`: a No fills 0 only where every cell of the line
is blank. `niger.ecvma_labor_line_keys` marks `member-day-sum` on every
served line and `gate-overruled` where a No sits beside a positive cell; a
gate zero still carries `gate-zero` alone. `derivations.yml` (gate-overruled
rule, raw variables, evidence; the gate-zero and member-day-sum rules) and
Niger CONTENTS follow. `derivations.yml` is not a build input: the probe
with a broken copy of it (a YAML colon, fixed before the commit) gave the
same hashes as the committed head.

**Niger, cold, base `8034b77db` against `7eddbd70c`** (`out/plk-hQ2b-ne`,
`out/plk-logs/cmpQ2.log`, `keysQ2.json`): 23 of 24 tables frame-equal,
`attrs` and warnings included (the list in §9). `plot_labor`: 53,041 rows
both sides, same index; `Wage` equal on every row; `PersonDays` differs on
**one row**, household `12509`, 2011-12, `v` 125, plot `18_1`, `other`:
0.0 -> 1.0, keyed `gate-overruled+member-day-sum`. The same row is the only
difference against the pre-Q2 head `df28e3595` (`out/plk-hD-ne`). `attrs`
differ in `derivations` only; warnings equal. No key on a row with
`PersonDays` NA, and no Niger row with days is unkeyed any more.

Niger keys now (changes from §9 in bold): 2011-12 other member-day-sum
**984** rows (983 + the overruled row; 9,364 person-days), gate-overruled
**1** (1 day), gate-zero 5,577; everything else as §9. `attrs['derivations']`:
member-day-sum **29,034**, gate-zero 18,724, workers-times-days 5,283,
gate-overruled **1**.

**Hashes at `7eddbd70c`** (`hash-Q2c.json`): against base, the same 74 of
559 / 271 of 2,345 / 0 of 45 / 2 of 38, the same three countries; against
the pre-Q2 head `a9b615832`, Niger only: 25 of 559 tables, 100 of 2,345
waves, 0 btf, 0 fwimp.

**Tests:** data-free 125 passed (`plk-tQ2b`), served 24 passed (`plk-sQ2b`,
now with Niger gate-overruled rows expected and reproduced from the inputs).
The Niger and plot_labor files of the §13 sweep, both tiers, at `7eddbd70c`
(`test_niger_2014_15_extension_key`, `test_niger_concatenator_refusal`,
`test_niger_five_compiler_declarations`,
`test_niger_producer_compiler_integration`,
`test_gh1944_niger_ecvma_plot_features`, `test_feature_canonical_index`,
`test_gh866_stale_country_parquet_not_laundered`,
`test_gh1960_plot_labor_site_q`, `test_plot_labor_derivations`,
`test_plot_labor_derivation_inputs`): 534 passed, 13 skipped (`plk-tH`).

**Mutants** (`mutants-Q2.json`, `mutants-S5.json`), all killed:

| mutant | killed by |
|---|---|
| 2011-12 `_rows` back to "the No wins" | the rule (c) test (`1_3` served 0, not 6) |
| 2014-15 `_rows` back to "the No wins" | the static both-scripts test |
| overruled line keyed member-day-sum only | the rule (c) test |
| code 9 read as No | the rule (c) test (`1_7` served 0, not blank) |
| gate-overruled on any No | the rule (c) test and the union test |
| served: 2011-12 back to "the No wins" | 2 served tests ("1 member-day-sum rows differ": `12509`, `18_1`, `other`, 0.0 vs 1.0) |

Mutant A5 of §10 ("No-wins lines keyed as sums") targeted code that Q2
removed; it was killed when it ran. 29 mutants in all, all killed.

**Merge-tree** at `7eddbd70c`, in a fresh clone of GitHub
(`/local/job43405246/gh-plk`, development `d84f5ee6d`, which merges #2223,
#2232 and #2213; base `8034b77db` is its ancestor), with the open sweep
branches fetched from GitHub and the mirror: clean against development and
18 of the 19 branches that touch these files. `crop-kg-20261221` conflicts
in `AGENTS.md` and `Ethiopia/_/CONTENTS.org`, files this branch does not
touch, and conflicts the same way with development itself.
