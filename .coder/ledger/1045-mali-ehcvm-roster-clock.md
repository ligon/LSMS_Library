# #1045 Mali EHCVM own roster clocks

## 1. Task

Parse the two existing roster cover clocks by their own already-declared
Mali interview-date grammar, before each existing roster age hook.

## 2. Reuse

Retain the YAML named `dfs` join and scoped internal DATE mechanism
exercised by Niger (see [the Niger ledger](1045-niger-roster-cover-clock.md)).
Reuse the existing `datetime:` spec and Gregorian parser. Do not add a
new public calendar table, script route, Age estimator or date source.
See [STANDING.md](STANDING.md) and section 1b of the
[calendar inventory](1045-calendar-inventory.org).

## 3. Exact two owned inputs

- 2018-19 `household_roster.df_cover.interview_date` maps
  `s00_me_mli2018.dta:s00q23a`, address `0b48cb20d4869a39ab91f12a1be3d9f7`.
- 2021-22 `household_roster.df_temp.interview_date` maps
  `s00_me_mli2021.dta:s00q23a`, address `295d50e85f7355da5cae2def3f811a7a`.

Each wave's own public `Int_t` declaration on that exact cover independently
pins `%Y-%m-%dT%H:%M:%S`, `Manquant`, Gregorian and day resolution. Retain
the same `(v,i)` join and the temporary operand that the hook drops.
This is not a claim about clock incidence in the registered bytes.

## 4. Preserve

Do not alter the #801 producer-truncated 2018 DOB labels `f/Ao/d`, the
2021 full French DOB labels and missing values, or either wave's stated
age, numeric DOB sentinel, own person key and nominal-year fallback.
The earlier 2018 Age doc saying integer DOB months contradicts the
actual owned hook and country notes. Do not copy the Niger sentinel or
add a precision/timezone rule. Civil DOBs are midnight and the estimator
works on whole elapsed days. Preserve existing age types and do not
expose the internal operand.

## 5. Evidence

Exact hosted `881d9bb0` and staged `af275644` generated Stata yielded
byte-identical RED: slash text is unparsed by public DATE but supplied
Wave age 17.35/20.35, public Country 17/20, versus same DOB with declared
sentinel at 18/21. A non-midnight same-release ISO control, a disagreeing
reported age, DOB label/sentinel controls and 2014-15 EAC-I are preserved
by the scoped accepting expectation. No held rows were read.

## 6. Composition boundary

The Mali YAML location commit is not independently deployable. Integrate
with the already-scoped two Wave/build and dependent Country parser
fingerprints, declaration audit, requested-only default Country strict
scope and actual warm receipt tests. No generic roster parser token or
script-receipt requirement. No strict or native parity asserted here.
