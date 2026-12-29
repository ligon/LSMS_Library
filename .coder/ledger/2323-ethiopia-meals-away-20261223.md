# 2323: Ethiopia's meals and drinks away from home (`food_away`)

Branch `sweep/ethiopia-meals-away-20261223`, base development `29b828c5a`; development
`aa96ade8b` merged in once.
Options note first, then what was built. Contract: `docs/guide/food-away.md`.

## 1. What the survey asks

The module is "meals and drinks consumed away from home, last 7 days", eight fixed groups.

| wave | file | question (form page) | who answers |
|---|---|---|---|
| 2011-12 | none | not asked: Section 5B is food-group frequency and food shared with non-members (HH form pp. 23-24; manual PDF pp. 36-38, printed 35-37) | - |
| 2013-14 | `sect5d_hh_w2` | Q6 consumed, Q7 amount (HH form p. 21) | "Person responsible for household purchases" (BID p. 7) |
| 2015-16 | `sect5d_hh_w3` | same (HH form p. 30; manual PDF p. 41, printed 40) | same (BID p. 7); the manual says to read the section "to the household head" (PDF p. 41) |
| 2018-19 | `sect6b4_hh_w4` | same (HH form p. 38) | person responsible for food purchases and preparation (BID PDF p. 8, printed 7) |
| 2021-22 | `sect6b4_hh_w5` | same (form sheet `Sect6B-Food_shared_away`; manual PDF pp. 39-40, printed 38-39), plus Q8 who consumed | person responsible for food purchase and preparation (BID PDF p. 7); the manual says to read the section "to the household head" (PDF p. 39) |

- **Free meals are inside the amount in all four waves.** Q7, same words each time: "How much
  did you or other household members pay, in total in the last 7 days for [MEAL/DRINK]? If free,
  please estimate what it would have cost if you had to pay." One amount per household and
  group; the paid and the estimated part cannot be separated. The W4 and W5 variable labels drop
  the second sentence, so cite the forms.
- Q6 is the household's: "did members of this household consume any of the following meals or
  drinks away from home?" W3 to W5 add "(from resturants, relatives or friends)", spelled so; W2 names no
  source.
- Skip: No goes to the next item. The W3 and W5 manuals tell the enumerator to get an estimate
  "rather than writing in '0'" when food was consumed free; 580 Yes lines hold 0 all the same.
- No nonresponse code is printed or labelled. Amounts 97, 98 and 99 occur 16 times over the four
  files, among neighbours of the same size (98 is seven days at 14). Looked at, not decoded.
- No W2 or W4 enumerator manual is held.
- **The food module may overlap.** Sections 5A and 6A ask, in every wave, to "include food both
  eaten communally in the household and that eaten separately by individual household members".
  No form says that food eaten away is left out of it. So the forms do not
  show that `food_away` and `food_acquired` are disjoint, and nothing adds them here.
- **The producer treats them as separate.** The 2018-19 and 2021-22 consumption files
  (`cons_agg_w4`, `cons_agg_w5`) carry `fafh_cons_ann`, "annual expenditure on food away from
  home", exactly 52 times the household's Q7 total for all 6,770 and 4,959 households, and add
  it to `food_cons_ann` in `total_cons_ann`. The three earlier files have no such variable. This
  weakens the overlap argument against option C and against an opt-in total in section 3.

## 2. How other countries hold it (read, not built)

| country | today | what the instrument records |
|---|---|---|
| Mali, Niger, Burkina Faso (EHCVM section 7A) | unread (`s07a*`) | Mali's labels: per person, plus a household part; seven groups; the amount bought and the value of gifts separately. Niger and Burkina: same file names, labels not read |
| Uganda | inside `food_acquired`, `s = purchased` | an away-from-home amount per grocery item, plus three restaurant items |
| Serbia 2007 | inside `food_acquired`, `u = Value` | four away-from-home codes in the diary |

## 3. Options

| | shape | for | against |
|---|---|---|---|
| **A (built)** | new table `food_away`, `(t, v, i, j)`, columns `Consumed`, `Value`, `Valuation`, `RecallWindow`, `Question`, `Code` | states exactly what was asked; `Valuation` says a value may include free meals; an instrument that separates paid from free adds optional columns later, with no index change | EHCVM's person rows would need a registered sum (or a sibling person table) |
| B | same, with the acquisition source `s` as a level | EHCVM's bought and gift amounts become rows | Ethiopia has no source to put there; needs a new `s` token meaning "either"; adding or removing a level later breaks users |
| C | rows in `food_acquired` with `u = Value`, Serbia's way | one food table | changes `food_expenditures`, which the issue forbids; would call free meals purchases |
| D | rows in `nonfood_expenditures` | no new name | it is food, and the column is `Expenditure`, which this is not |

- **Is the valuation a column?** Yes. It is constant across Ethiopia's four waves, so it earns its
  place in the pooled table: a country whose amount is cash only must not look the same. Closed
  vocabulary with one token today, `paid-or-estimated`; a new token comes with the first
  instrument that needs it.
- **Opt-in.** Calling `food_away()` is the opt-in. `food_expenditures(include_away=True)` was
  considered and not built: it would mix cash with estimated values and, given the overlap above,
  could count food twice.
- **What binds.** The table name, the column name `Value` (not `Expenditure`) and the index
  `(t, v, i, j)` are in the shared schema once released. Changing them afterwards breaks users.
  The maintainer has not ruled on them.

## 4. Decisions inside option A

- Every released line is a row: Yes, No and unanswered (`Consumed` NA). `Value` is NA on a No,
  never 0. A recorded 0 on a Yes is served.
- `j` comes from the item id (`A`-`H`, `1`-`8`), not the text: W2 and W3 text is cut at 16
  characters and is blank for one W3 household.
- 2011-12 does not declare the table, so it has no rows. Suggested, not filed: a `not-asked` line
  in `.coder/coverage/absent_verdicts.csv`.
- W5's Q8 (ids of up to four consumers) is not served, and the amount is not divided among them.
- `food_away` is not in the `Feature Vocabulary` list (three declaring countries needed).
- `attrs['recall']` on every Ethiopia frame describes Section 5A/6A. This table's window is its
  own `RecallWindow` column.

## 5. Reuse

YAML path plus a `df_edit` hook in the country `mapping.py`, the layout of `shocks`
(`ethiopia_shocks.py`). No framework code changes.

## 6. Verification

All builds cold, in private data roots, on one compute node.

| what | at | result |
|---|---|---|
| served against the raw files read with pyreadstat alone (household, item, answer, amount, both ways) | `378874c23` | 175,560 of 175,560 lines equal; 0 unserved |
| households | `a370d043c` | 5,262 / 4,954 / 6,770 / 4,959, all in `sample()` and the roster, 8 lines each, `v` never missing. 25 / 27 / 124 / 40 `sample()` households have no line: the agriculture-only ones |
| every other Ethiopia table, against `aa96ade8b` | `378874c23` | 25 tables and `food_expenditures(basis='total')` frame-equal, attrs aside |
| hashes, whole corpus, against `aa96ade8b` | `11219a5ee` | Ethiopia only: its 26 existing tables and 130 wave tables. 0 of 48 build fingerprints. `food_away` is new |
| 110 test files (Ethiopia, schema, docs, missing codes, crop valuation), the new one included | `378874c23` | 2,981 passed, 11 skipped |
| ten schema, docs, missing-code and derivation files, the new one included | `11219a5ee` | 581 passed, 3 skipped |
| mutants of the hook, the wave blocks and the schema | `a370d043c` | 12 of 12 killed |

`11219a5ee` differs from `378874c23` only in the order of two blocks. `waves=['2011-12']` returns
0 rows with the full index and columns.

## 7. Notes from the review of PR 2313

Done in this branch: the corrected cluster comments and the new factor-table size in CONTENTS,
the 2021-22 permanent-crop window in the registry, `ethiopia.py` and the 2021-22 crop script,
and the borrowed unit names in the shipped-factor entry.

## 8. Corrections after the review of PR 2333

Branch `sweep/food-away-corrections-20261223`, from `f9cfbe577`. Text and tests only. The maintainer
approved the table as built.

- The guide's household total now counts a No as 0. Its code is run by
  `tests/test_gh2323_ethiopia_food_away.py`, on made-up lines and on the served table.
  Its means (57.6 / 57.5 / 83.5 / 183.7) are a little below the review's (57.8 / 57.5 / 85.3 /
  186.6): 236 partly answered households (13 / 0 / 145 / 78) answered only No. The guide sums the
  groups a household answered, which gives them 0; the review left them missing.
- Respondents by wave, the count of 97/98/99 (9, 3, 2 and 2 by wave), the spelling on the forms and
  the producer's consumption files: corrected or added above.
- The tests now pin `RecallWindow` and each wave's household and item keys without data.
- `numeraire=` in 2018-19: `CONTENTS.org`.
- Left alone: the hook's `unknown item id` message would print a household id if a block's `j` named
  the household column. Changing the hook would rebuild Ethiopia's caches. The new test pins `j`, so
  that mistake fails first. Change the message with the next edit to the hook.
