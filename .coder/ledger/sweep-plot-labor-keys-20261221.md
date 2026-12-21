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
no served value moving:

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
| new names in `labor_days.py` | same | `WORKERS_TIMES_DAYS`, `workers_times_days`, `line_keys`, `union_line_keys` | new; enter only the importing countries' fingerprints |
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
  jours total effectué par ces personnes" under an "Effectif | Jours" (2014-15)
  or "Effectif | Personnes-Jours" (2017-18) header, and the builders serve
  Effectif x Jours. `_MALI_CROP_MAKE_DIGEST` pins Mali's Makefile in every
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
(defaults accepted). Q2 and Q3 remain open for the maintainer.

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
    OPEN for the maintainer. Post-planting 2A.26a ("Gayya ou Bogou") is
    answered No on one parcel whose day cells record 1 day. "The No wins"
    serves 0 there; rule (c) would serve the 1 day with `gate-overruled`.
    G8 says "keys only", so the value is unchanged and the line carries no
    key (neither gate key is true of it). The other 11 Niger ECVMA gate blocks
    hold no No beside a recorded day (table below).
    - (a) Leave it (as built): one unregistered No-wins zero stays.
    - (b) Apply rule (c) to it: 1 row moves by 1 day, keyed gate-overruled;
      no extra re-warm if decided before this PR merges.
    Recommendation (b): one rule for every Niger gate.

Q3. **Gate-zero rows in EHCVM.** OPEN for the maintainer. Rule (c) fills 0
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

The served tier reproduces, from `derivation_inputs` alone, every served row
carrying each key (both directions, values to 1e-9) and checks every served
row with days in a modelled wave carries exactly the key the inputs give it.
Tests run with `--dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, in
step clones with the patch applied (`scripts-plk/plk_pytest.sh`).
