# Consumption aggregates (`consumption`)

`consumption()` serves the survey producer's **own** household consumption
aggregates, as the producer shipped them. The library computes no aggregate,
applies no deflator and adds no poverty line (GH #2212, maintainer rulings
S1-S6 of 2026-12-21).

```python
import lsms_library as ll

df = ll.Country('Mali').consumption()                  # native, long
h = ll.Country('Mali').consumption(harmonised=True)    # one annual total per household
pooled = ll.Feature('consumption')(harmonised=True)
```

## Which countries and waves

| country | waves | source |
|---|---|---|
| Benin, Burkina Faso, Guinea-Bissau, Mali, Niger, Senegal | 2018-19, 2021-22 | EHCVM `ehcvm_welfare_*.dta` |
| Togo | 2018, 2021-22 | EHCVM `ehcvm_welfare_*.dta` |
| Cote d'Ivoire | 2021-22 | EHCVM `ehcvm_welfare_*.dta` |
| EthiopiaRHS | 2004, 2009 | the ERHS R6 and R7 consumption files |

The other waves of these countries do not declare the table and serve 0 rows
(Mali 2014-15 ships an EACI aggregate file, not an EHCVM welfare file). Nigeria
waits for stage 2 (ruling S4).

## The table

The index is `(t, v, i, Component, Basis, Variable)` (ruling S3 c). There is
one row per household and per producer series, and `Variable` is the
producer's own variable name. A `Country` frame puts `i, t, v` first; `Feature`
reorders the levels to the canonical order.

| column | what it holds |
|---|---|
| `Consumption` | the producer's amount, as shipped |
| `HouseholdSize` | the producer's household size, from the same file |
| `Period` | `day`, `week`, `month` or `year` (the keys of `recall.PERIOD_DAYS`); NA where the producer does not state it |
| `Prices` | `nominal`, `spatially adjusted`, `temporally adjusted`, `spatially and temporally adjusted` or `real`; NA where the producer does not state it (ruling S6 b) |
| `PriceBase` | the base period the producer names, as written; NA where none is stated |
| `Currency` | ISO 4217 for the wave, added at read time |

`Component` is `total`, `food` or `nonfood`. `Basis` is `household`,
`per capita` or `per adult equivalent`. A country may carry more columns
(EthiopiaRHS: `FoodPriceIndex`, `Poor`), repeated on each of a household's rows.

**An unstated convention is NA, never a guess** (ruling S1 b). `Period`,
`Prices` and `PriceBase` are `optional` in the canonical schema for that
reason, and `Feature` keeps them even when every value a country serves is NA.

**The table is not monetary.** A long frame mixes nominal and deflated rows,
so `numeraire=` does not apply to it; `Currency` states the unit instead.

Each stated convention names its evidence: a variable label, a document, or
an exact identity in the producer's own file (ruling S5:
`derived-from-data`). The records are `consumption.EHCVM_WELFARE_EVIDENCE`
and `EthiopiaRHS/_/ethiopiarhs.py:_CONSUMPTION_EVIDENCE`, and a test requires
an entry for every stated convention. A `Basis` may rest on an `inequality`
(EthiopiaRHS `food6`, `food7`: the food amount is at most the household
total on every household), which is weaker and is labelled as such.

### The EHCVM welfare files

Three rows per household: `dtot` `(total, household)`, `dali`
`(food, household)` and `dnal` `(nonfood, household)`, each `Period` `year`,
with `HouseholdSize` from `hhsize`. `dtot = dali + dnal` holds to a relative
error under 6e-8 on every row. `Prices` and `PriceBase` are NA: see "Open
questions". The per-capita `pcexp` is not served (ruling S2 a). A cold build
serves 109,424 households and 328,272 rows over the 15 waves.

## The reader rules (GH #2166)

1. **An exact repeat** of a household's series row is dropped, with a
   `ConsumptionRepeatWarning`. The warning fires when the table is built; the
   count is not stamped into the cache, so a warm read does not repeat it.
   No wired wave has a repeat today.
2. **Two different values** for one household and series raise
   `ConsumptionKeyError`.
3. **A household in one table and not the other.** An aggregate whose
   household `sample()` does not hold is served with `v` NA, which Site I
   reports (`NullIndexKeyWarning`). A `sample()` household with no aggregate
   is reported by no call; the country's `CONTENTS.org` counts them (0 in every
   wired wave).
4. **A many-to-many join** to `sample()` raises `ConsumptionJoinError`.

Each error subclasses `Exception`, so a refusal is never read as a failed
build.

## `harmonised=True`: one annual household total

`consumption(harmonised=True)` chooses one row per household from the
producer's own total series and serves it as an annual household total in
the wave's local currency, with `Basis` `household` and `Period` `year`. Per
household, the first rung with an eligible row wins:

| rung | row | served as | key added |
|---|---|---|---|
| 0 | `(total, household)`, `Period` `year` | is | |
| 1 | `(total, household)`, another stated `Period` | times 365.25 / days in the period | `::consumption::annualised` |
| 2 | `(total, per capita)`, a stated `Period`, `HouseholdSize` > 0 | times `HouseholdSize`, annualised as in rung 1 | `::consumption::per-capita-to-household` |

- Only a row whose `Prices` is `nominal` or not stated is eligible (ruling
  S1 b). No deflator is applied or removed, and an unstated `Prices` stays
  NA on the served row.
- Within the winning rung a `nominal` row is preferred to one whose `Prices`
  is not stated. A `nominal` row in a later rung never displaces an eligible
  row in an earlier one. Two rows still equal raise
  `ConsumptionHarmoniseError`.
- Every served row carries `::consumption::harmonised-total` in
  `Derivation`, plus the keys of the rungs that scaled it
  (`lsms_library/derivations.yml`).
- A household with no eligible row is not served.
  `attrs['consumption_harmonised']` is `{country: {wave: report}}`, counting
  per wave the households served by rung and those not served by reason
  (`period_not_stated`, `household_size_invalid`, `no_eligible_total`).
  `Feature` carries it for the countries it keeps.

Totals of different waves or countries are not comparable in real terms: each
is in its producer's prices and its wave's currency.

`derivation_inputs` returns the native rows behind a key:
`::consumption::harmonised-total` every candidate total row, and
`::consumption::annualised` / `::consumption::per-capita-to-household`
exactly the rows that rung scaled.

```python
c = ll.Country('EthiopiaRHS')
h = c.consumption(harmonised=True)
c.derivation_inputs('::consumption::annualised')    # the 1,368 cons6 rows of 2004
h.attrs['consumption_harmonised']['EthiopiaRHS']['2009']['not_served']
# {'period_not_stated': 1357, 'household_size_invalid': 0, 'no_eligible_total': 0}
```

A cold build serves 110,792 of 112,149 households: every EHCVM household
(`dtot`), every EthiopiaRHS 2004 household (`cons6` times 12), and no
EthiopiaRHS 2009 household, because no held document states the period of
`cons7`.

## Migrating from the old EthiopiaRHS table

EthiopiaRHS's `consumption` used to be wide, one row per household. It is long
now, and every old value is served unchanged:

| old column | now |
|---|---|
| `TotalConsumption` | the row with `Variable` `cons6` (2004) or `cons7` (2009), `(total, household)` |
| `FoodConsumption` | `Variable` `food6` / `food7`, `(food, household)` |
| `RealConsumptionPC` | `Variable` `rconspc6` / `rconspc7`, `(total, per capita)` |
| `HouseholdSize`, `FoodPriceIndex`, `Poor` | columns, repeated on each of the household's rows |

```python
df = ll.Country('EthiopiaRHS').consumption()
wide = df['Consumption'].droplevel(['Component', 'Basis']).unstack('Variable')
```

The old scheme called `cons` "total real consumption". It is the undeflated
amount: `rconspc6 = cons6 / hhsize6 / (fpi6/100)` and
`rconspc7 = cons7 / hhsize / fpi7` hold exactly, so `cons` is now served with
`Prices` `nominal` and `rconspc` with `spatially and temporally adjusted`.

## Open questions

- **The price basis of EHCVM `dtot`** (ruling S1 d, open). The welfare file
  ships a spatial deflator `def_spa` and a temporal deflator `def_temp`, and
  `pcexp = dtot / (hhsize x def_spa)` holds exactly, with no variant using
  `def_temp`. No held document states whether `dtot` is in current prices or
  already carries `def_temp`. On 2026-12-22 the coordinator read the Burkina
  Faso *rapport général* (171 pages) and the Basic Information Document:
  neither states it, and the BID says only that the file includes "a spatial
  deflator, and a temporal deflator". The Senegal, Mali and Niger catalog
  pages list no methodology note. Until a document settles it, `Prices` is NA
  and `dtot` stays eligible for the harmonised total.
- **The period of EthiopiaRHS `cons7`** is not stated in any held document,
  so 2009 serves no harmonised total.
- **The `Basis` of EthiopiaRHS `food6` and `food7`** rests on an inequality,
  not an exact identity.
