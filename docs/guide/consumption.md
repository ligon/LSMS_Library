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
| Ethiopia | all five, 2011-12 to 2021-22 | `cons_agg_w1` to `cons_agg_w5` |
| Malawi | all six, 2004-05 to 2024-25 | the IHS and IHPS consumption aggregate files |
| Niger | 2011-12, 2014-15 | ECVMA `ECVMA2011_Welfare_en`, `ECVMA2014welfare_T1c` |
| Nigeria | 2010-11 to 2015-16 (both visits), 2018-19, 2023-24 | `cons_agg_wave*_visit*`, `totcons_final` |
| Tanzania | 2014-15, 2019-20, 2020-21 | the NPS consumption files |
| Uganda | 2013-14, 2019-20 | `UNPS 2013-14 Consumption Aggregate`, `pov2019_20` |

The other waves of these countries do not declare the table and serve 0 rows
(Mali 2014-15 ships an EACI aggregate file, not an EHCVM welfare file). We hold
no released aggregate for Tanzania 2008-09, 2010-11 and 2012-13, nor for Uganda
2005-06, 2009-10, 2010-11, 2011-12, 2015-16 and 2018-19.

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

`Component` is `total`, `food`, `nonfood`, `food away from home`, `education`,
`utilities`, `rent` or `durables`: the producer's own parts, under one set of
names. Where `food away from home` is a row of its own, `food` is food at home.
The parts served need not add up to the total. `Basis` is `household`,
`per capita` or `per adult equivalent`. A country may carry more columns
(EthiopiaRHS: `FoodPriceIndex`, `Poor`), repeated on each of a household's rows.

**An unstated convention is NA, never a guess** (ruling S1 b). `Period`,
`Prices` and `PriceBase` are `optional` in the canonical schema for that
reason, and `Feature` keeps them even when every value a country serves is NA.

**The table is not monetary.** A long frame mixes nominal and deflated rows,
so `numeraire=` does not apply to it; `Currency` states the unit instead.

Each convention has an evidence record, usually a label, a document or
an exact identity in the producer's file (`derived-from-data`, ruling S5).
An `inequality` can support a household basis. Cross-file checks compare
Nigeria’s visit amounts to reported purchases, estimate Uganda’s regional
price adjustments and test Niger’s visit adjustment and welfare denominator.

See `consumption.EHCVM_WELFARE_EVIDENCE`, the `_CONSUMPTION_EVIDENCE`
records in the EthiopiaRHS country module and the other surveys' wave
modules, and the two sample records in `Tanzania/2008-15/_/consumption.py`.

### The EHCVM welfare files

Three rows per household: `dtot` `(total, household)`, `dali`
`(food, household)` and `dnal` `(nonfood, household)`, each `Period` `year`,
with `HouseholdSize` from `hhsize`. `dtot = dali + dnal` holds to a relative
error under 6e-8 on every row. `Prices` and `PriceBase` are NA: see "Open
questions". The per-capita `pcexp` is not served (ruling S2 a). A cold build
serves 109,424 households and 328,272 rows over the 15 waves.

### Niger ECVMA

Each ECVMA welfare file combines both visits into annual amounts in XOF.
Use the native call for these waves. Four series on 7,476 household-wave
records give 29,904 rows.

| Wave | Welfare file | Households with an aggregate | Households in sample |
|---|---|---:|---:|
| 2011–12 | `ECVMA2011_Welfare_en` | 3,859 | 3,968 |
| 2014–15 | `ECVMA2014welfare_T1c` | 3,617 | 3,617 |

`dtot` is the household total, `dalim` food and `dnali` nonfood.
The sum of the two components rounded to single precision equals
`dtot`. The fourth series, `pcexp`, is a per-person welfare measure
with a further spatial adjustment. All four amounts are served as released.

**Why harmonisation returns no ECVMA rows.** The producer adjusted part
of the second visit’s food spending for price changes. This affects
`dalim`, `dtot` and `pcexp`. For these three series the 2011 `PriceBase`
of “July/September” refers only to that food adjustment (Basic Information
Document §8, PDF pp. 13–14). In 2014 we infer a similar adjustment from
the annual items and leave `PriceBase` blank. In both waves one factor
per zone on second-visit products 701–797 reproduces every household
total at source precision. No price convention is stated for the entire
nonfood series. The library uses the factors only in tests.

**Weights and household size.** For 2011 poverty analysis the producer
specifies `hhweight_poverty` in the welfare file (p. 14). `sample()`
keeps the first-visit cover’s `hhweight`, normalised within wave. The
109 households missing from that year’s welfare file have annual items
but no published aggregate. For 467 households the denominator of `pcexp`
is half a person below the published `hhsize`. `HouseholdSize` retains
that published integer. In 2014 the welfare file supplies the sample
weights and all 254 fractional household sizes are preserved.

**Comparing waves.** The 2014 key includes `EXTENSION`. One split-off
shares its ID text with an unrelated earlier household. Restrict the
comparison to the targets of the reviewed 2014 crosswalk. Of its 3,529
links, 3,431 reach a household with a 2011 welfare record.

```python
ner = ll.Country("Niger")
ecvma = ner.consumption(waves=["2011-12", "2014-15"])
totals = ecvma.xs("dtot", level="Variable")["Consumption"]
by_wave = totals.droplevel(["v", "Component", "Basis"]).unstack("t")
targets = set(ner.updated_ids["2014-15"].values())
paired = by_wave.loc[by_wave.index.isin(targets)].dropna()
assert len(paired) == 3431
```

See `Niger/_/CONTENTS.org` and `tests/test_consumption_data.py` for
the source checks, the 2011 denominator and the six 2014 rescalings
omitted from the table.

### Ethiopia, Malawi, Nigeria, Tanzania and Uganda

| country, wave | total | period | prices | harmonised total |
|---|---|---|---|---|
| Ethiopia, all | `total_cons_ann`, household | year | nominal | yes |
| Ethiopia 2018-19 and 2021-22 | `spat_totcons_aeq`, per adult equivalent | year | food adjusted over space | no |
| Malawi 2010-11, 2016-17, 2019-20, 2024-25 | `expagg`, household | year | nominal | yes |
| Malawi, all | `rexpagg`, household | year | adjusted over space and time | no, the only total in 2004-05 and 2013-14 |
| Nigeria 2010-11 to 2015-16 | `totcons`, per person | year | not stated | yes, times `hhsize` |
| Nigeria 2018-19 | `totcons_pc`, per person | year | nominal | yes, times `hhsize` |
| Nigeria 2018-19, 2023-24 | `totcons_adj`, per person | year | adjusted over space and time | none in 2023-24 |
| Tanzania, all | `expm`, household | year | nominal | yes |
| Tanzania 2014-15 Extended and 2019-20 | `expmR`, household | year | adjusted over space and time | no |
| Uganda, both | `nrrexp30`, household | month | adjusted over space (inferred for 2019-20) | none |
| Uganda, both | `cpexp30`, household | month | constant | none |
| Uganda, both | `welfare`, per adult equivalent | month | constant | none |

**Uganda.** The 2013-14 label mentions regional adjustments. The
[2019-20 dictionary](https://microdata.worldbank.org/index.php/catalog/3902/data-dictionary/F114)
calls `nrrexp30` nominal. Reconstructing spending from the food and nonfood
modules suggests that the food portion was adjusted by region and urban
or rural residence. Among 633 households reporting no value for food
they produced, 362 match their group's most common ratio within 0.1% and
544 within 5%. Among all 3,053 households with positive totals and food
amounts, only 1,409 match within 5%. The producer's calculation is unknown.
We mark the series spatially adjusted on this evidence and leave Uganda
out of harmonised totals. The native call keeps all released amounts.

**Nigeria.** In 2010-11 through 2015-16, each visit has its own annual
per-person estimate. Do not add the two visits. For kerosene and firewood,
multiplying the item by household size matches 30-day spending times
365/30 within 0.1% for over 97.5% of observations positive in both files.
The price basis of the total remains unknown. In 2018-19 and 2023-24, each
household has one annual observation covering both visits, filed under
the post-harvest quarter (`2019Q1`, `2024Q1`). There are two series in
`2019Q1`. Harmonisation multiplies the nominal annual amount by the
released household size. Where size changed between visits this can differ
from averaging the visits' household totals.

**Malawi.** The 2016-17 `rexpagg` label says per capita. The amount equals
the per-person series times household size. In 2010-11 the full-sample
file lacks a household size. A separate panel file includes it for 3,246
overlapping households. We use the full-sample file and leave `HouseholdSize`
missing throughout that wave. Reads including 2010-11 warn
(`NullReadWarning`) and stop under `LSMS_READ_STRICT=1`. In 2024-25 all
815 panel refresh interviews appear once, with a total. Of the 2,334
sample households without a total that year, 1,948 are retained panel
households and 386 are other cross-sectional interviews.

See `tests/test_consumption_stage2.py` and each country's `CONTENTS.org`
for the comparisons and coverage counts.

### What the total includes

The producers do not agree on housing and durables, so **totals of different
countries, and of some waves, are not on one definition**. This holds for the
harmonised total too.

| country, wave | rent, with an estimate for owners | use value of durables |
|---|---|---|
| EHCVM waves | in | in |
| Niger ECVMA | in | in |
| EthiopiaRHS 2004 | not mentioned; food, bought meals and direct consumables only | not mentioned |
| EthiopiaRHS 2009 | not stated | not stated |
| Ethiopia | out | not stated |
| Malawi | in | in |
| Nigeria 2010-11 to 2015-16 | in | not established |
| Nigeria 2018-19 and 2023-24 | in | long-term purchases excluded, no separate use value identified (GHS basic information documents, W4 p. 59 and W5 v2 p. 65) |
| Tanzania 2014-15, Refresh sample | in | in |
| Tanzania 2014-15, Extended sample | out | out |
| Tanzania 2019-20 | out | out |
| Tanzania 2020-21 | in | in |
| Uganda | not stated | not stated |

**Tanzania 2014-15 holds both definitions in one wave.** Its two samples were
released in two files. Refresh households (3,352) have a `rent` and a
`durables` row; Extended households (988) have neither, and their total also
leaves out clothing. Use the presence of component rows even when their
amount is zero. The harmonised total alone cannot distinguish the samples.
The native call allows this split.

```python
df = ll.Country('Tanzania').consumption(waves=['2014-15'])
household = df.index.get_level_values('i')
refresh = household[df.index.get_level_values('Component') == 'durables'].unique()
extended = household.difference(refresh)
```

Of 59 households in `sample()` with a missing cluster for 2014-15, 58 have a
consumption total. They all belong to the Extended sample. With
`LSMS_READ_STRICT=1`, the Tanzania read including this wave raises
`NullIndexKeyError`. The Malawi read including 2010-11 raises
`NullReadError`. In a pooled call `Feature` catches these errors, warns
and omits the affected countries, including their other waves.

## The reader rules (GH #2166)

1. **An exact repeat** of a household's series row is dropped, with a
   `ConsumptionRepeatWarning`. The warning fires when the table is built; the
   warning is not stamped into the cache, so a warm read does not repeat it.
   One wired file has a repeat, one line of Uganda 2013-14. It is registered
   under `key = 'Uganda::consumption::exact-repeat-dropped'`.
   On cold and warm reads, `df.attrs['derivations']['Uganda'][key]` reports
   `dropped_rows` (one source line when the wave is included) and `rows`
   (zero surviving tagged rows). `derivation_inputs(key)` returns the
   dropped line. The low-level wave table repeats `WaveRepeatsDropped`
   on each series row. Read it once per wave.
2. **Two different values** for one household and series raise
   `ConsumptionKeyError`.
3. **A household in one table and not the other.** An aggregate whose
   household `sample()` does not hold is served with `v` NA, which Site I
   reports (`NullIndexKeyWarning`). A `sample()` household with no aggregate
   is reported by no call; the country's `CONTENTS.org` counts them (0 in the
   EHCVM countries and EthiopiaRHS, some in the others).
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
  `Feature` carries it for the countries it keeps. A country with no eligible
  total at all (Uganda) is left out with a "No data" warning; call
  `Country('Uganda').consumption(harmonised=True)` for the report.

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

Across the EHCVM waves and EthiopiaRHS, a cold build serves 110,792 of 112,149
households. These include every EHCVM household (`dtot`) and every
EthiopiaRHS 2004 household (`cons6` times 12). No held document states the
period of `cons7`, so EthiopiaRHS 2009 contributes no harmonised total.
Niger’s two earlier ECVMA waves contribute 7,476 native household records
and zero harmonised totals because of the adjustment to food prices.

In the other five countries it serves every household with a total in Ethiopia
(25,349) and Tanzania (10,233), 48,654 of 63,934 in Malawi, 33,255 of 37,970 in
Nigeria (counted once per quarter), and none of the 6,191 in Uganda. The rest
have only totals the producer adjusted for prices.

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
