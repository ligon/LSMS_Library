# Prior-art ledger: `crop_expenditures` (GH #2395), step 1, the plan

Plan only. No library file is changed on this branch. The design is Sue's comment on GH #2395, approved by the maintainer on 2026-12-24.
Base: GitHub `development` `48d407485`. Every count below is from cold builds of `plot_inputs`, `crop_production`, `sample` and `cluster_features` at that commit, unless it says "source file".
The scripts are in `bench/research/crop_expenditures/`; the name in brackets after a number is the script that prints it.

**Search tier used:** ripgrep and git. GitNexus was not used.

## §1 The task

`Country(c).crop_expenditures()` and `Feature('crop_expenditures')()`: what a household paid for crop inputs, and what the inputs it used were worth, bought or not. Calculated at read time from `plot_inputs`, with `crop_production` for the last price step of seed. `plot_inputs` does not change. First countries: Burkina Faso, Mali, Niger.

Two demands shape it. Its purchase view must be what Metrology fits, with no disguise. And a Metrology fit must be able to replace the default prices or unit sizes without rebuilding the table.

## §2 The table

### Household table (the default call)

Index `(t, v, i, input, j, grade, u)`.

- `j` is the crop, for seed; `(not crop-specific)` otherwise. `Country('Mali').plot_inputs()` spells this level `crop`, and `Feature` renames it. The new table uses `j` from the start, so both routes agree.
- `grade` is `improved`, `not improved` or `as_reported`. It is needed because the design prices improved and saved seed separately. Of the three countries only Mali's EAC-I rounds tell them apart; everywhere else it holds one value.
- `u` is the recorded unit and describes **every** quantity in the row. So a purchase in another unit than the use is a row of its own. Payments and values then both add up over a household, and nothing is converted to make them meet.

| column | meaning |
|---|---|
| `Expenditure` | what was paid, as recorded |
| `Quantity_purchased` | how much was bought, in `u` |
| `Quantity` | how much was used, bought or not, in `u` |
| `Price` | price of one `u` |
| `Value` | `Quantity` x `Price` |
| `Price_source` | which step gave the price: the one per-row carrier |
| `Price_level` | `v`, `District`, `Region`, `country`, or blank for an own price |
| `Price_households` | number of OTHER households behind it; NA where only reports were counted (a fit) |
| `Price_note` | why the row has no value, or what to know: own price set aside, few buyers (manure), payment over quantity used |

`Derivation` is not stamped: `Price_source` already says it (CLAUDE.md: never two carriers on one row). `Price_source` maps to registry keys as `crop_valuation._KEYS` does, and `attrs` lists the ones used.

With `units='iu'`, the five columns `food_acquired` uses (`_food_iu.IU_COLUMNS`) are added. `u` stays.

### Purchase view: `crop_expenditures(view='purchases')`

One row per purchase line that `plot_inputs` serves. Index `(t, v, i, input, j, grade, u, purchase_obs)`, with `u` the unit **bought**. Columns `Expenditure`, `Quantity_purchased`, `Region`, `District`, `pair`. `purchase_obs` is needed only in Niger's ECVMA rounds, where 434 rows (2011-12) and 32 (2014-15) share a key without it.

`pair` says whether payment and quantity can be divided. Only `complete` ever prices anything.

| | complete | no quantity | no payment | payment 0 | no unit | neither | all |
|---|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 7,689 | | | | | | 7,689 |
| Burkina Faso 2021-22 | 5,003 | | | | | | 5,003 |
| Mali 2014-15 | 1,522 | 5 | 16 | 39 | 15 | 449 | 2,046 |
| Mali 2017-18 | 5,053 | 2,789 | | 1 | 7 | 840 | 8,690 |
| Mali 2018-19 | 5,359 | 3 | 3 | | | 1 | 5,366 |
| Mali 2021-22 | 4,790 | 11 | | | | | 4,801 |
| Niger 2011-12 | 0 | | 3,340 | | | 30 | 3,370 |
| Niger 2014-15 | 0 | | 2,869 | | | 3 | 2,872 |
| Niger 2018-19 | 4,557 | | | | | | 4,557 |
| Niger 2021-22 | 3,593 | | | | | | 3,593 |

`counts.py`. Burkina Faso's 12,692 is the trial's number of purchases.

## §3 How the views come from the served rows, by country

| | rows of the household table | use only | use and purchase, one unit | purchase in another unit |
|---|---|---|---|---|
| Burkina Faso 2018-19 / 2021-22 | 23,190 / 12,382 | 15,501 / 7,379 | 7,376 / 4,839 | 313 / 164 |
| Mali 2014-15 / 2017-18 | 10,623 / 32,979 | 9,026 / 25,781 | 578 / 3,189 | 1,019 / 4,009 |
| Mali 2018-19 / 2021-22 | 12,625 / 12,530 | 7,260 / 7,729 | 5,244 / 4,672 | 121 / 129 |
| Niger 2011-12 / 2014-15 | 12,278 / 10,963 | 9,156 / 8,111 | 5 / 0 | 3,117 / 2,852 |
| Niger 2018-19 / 2021-22 | 13,490 / 12,593 | 8,933 / 9,000 | 4,468 / 3,408 | 89 / 185 |

Payments add up to exactly what `plot_inputs` serves in all ten rounds (for example 336,932,360 CFA in Burkina Faso 2018-19).

**Burkina Faso.** `Farm-level` rows are the household's own totals (section 16b): use, purchase and payment on one line, one purchase. The plot rows (16a, GH #1696) are separate answers about the same inputs and carry no purchase. They are never added to the totals. In 2018-19 code 5 is labelled `Charrettée` for use and `Charrette` for purchases (`Burkina_Faso/_/CONTENTS.org`, GH #1740: "Those reported distinctions are not folded"). The 2021-22 payments are the panel households only.

**Mali.** Two shapes in one country.
- 2018-19 and 2021-22 (EHCVM): as Burkina Faso.
- 2014-15 and 2017-18 (EAC-I): use is on the **plot** rows and is summed; `Farm-level` rows hold only the household's purchase, with no use and `u` = `Unknown`. This is declared per round, not guessed. 4,131 and 12,361 table rows add two or more plots.
- 2017-18 seed payments sit on the plot rows, with no quantity bought (2,789 rows).
- `cluster_features` has no `District`, so the ladder goes cluster, region, country.

**Niger.** 2011-12 and 2014-15 (ECVMA): `Farm-level` totals only, a quantity bought, no payment served and no unit for the purchase. 2018-19 and 2021-22 (EHCVM): complete purchases. In 2021-22 the purchase unit is `Charrette Bovine` and the use unit `Charrette bovine` (GH #1751). 23 manure totals of 98 are already NA (GH #2343).

**An input reported on plots but with no household line** (EHCVM rounds): Burkina Faso 170 of 9,389 and 250 of 5,225 household-inputs; Mali 416 of 7,464 and 31 of 5,841; Niger 68 of 3,515 and 9 of 2,306. 262 of Mali's 416 are the plot label `DAP et autres engrais inorganiques`, which the household form splits differently, so serving them could count one bag twice. Plan: leave them out and count them in `attrs`.

## §4 Where the values come from

Rows with a use, by the step that prices them (`sources.py`; crop sales use the survey's own kilograms, see below):

| | rows | own purchase | local median | crop sales | blank | priced |
|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 22,877 | 7,172 | 11,785 | | 3,920 | 82.9% |
| Burkina Faso 2021-22 | 12,218 | 4,790 | 6,612 | | 816 | 93.3% |
| Mali 2014-15 | 9,604 | 525 | 513 | 5,119 | 3,447 | 64.1% |
| Mali 2017-18 | 28,970 | 3,145 | 9,305 | 15,760 | 760 | 97.4% |
| Mali 2018-19 | 12,504 | 4,971 | 7,493 | | 40 | 99.7% |
| Mali 2021-22 | 12,401 | 4,534 | 6,868 | | 999 | 91.9% |
| Niger 2011-12 | 9,161 | | | 5,890 | 3,271 | 64.3% |
| Niger 2014-15 | 8,111 | | | 5,530 | 2,581 | 68.2% |
| Niger 2018-19 | 13,401 | 4,441 | 8,742 | | 218 | 98.4% |
| Niger 2021-22 | 12,408 | 3,405 | 6,684 | 8 | 2,311 | 81.4% |

What is blank, and why:
- Burkina Faso 2018-19: 3,908 are manure counted in `Charrettée` and bought in `Charrette`. Niger 2021-22: 1,680 of 2,311 are the same thing in capitals.
- Mali 2014-15: 2,177 used in a unit nobody bought in; 1,067 nobody bought, mostly pesticides, whose purchases are not served.
- Niger 2011-12 and 2014-15: everything but seed.

**Crop sales, for seed.** Sales are mostly by the sack and seed is used by the kilogram. With stated sizes only, 5,427 Mali 2017-18 rows and 2,867 of 2014-15 stay blank. With the kilograms the survey itself gives for the sale (`Quantity_sold_kg`, `KgFactor_sold`) it is 309 and 162 (`saleskg.py`). Plan: use them, as `crop_valuation` does.

### A few lines carry most of the value

This is the finding that most needs a rule. In Burkina Faso 2018-19 the 142 rows priced by converting a stated size are 0.6% of the rows and **788 of 1,353 million CFA**. Household 3210130 used "1250 Tonne" of NPK and bought 1,250 in another unit: 375 million CFA. In Mali 2018-19 it is 74 rows and 900 of 1,843 million.

The cause is a unit slip between grams, kilograms and tonnes, multiplied by 1,000. The same number is recorded for use and purchase, in units at least ten times apart, on 44 and 14 Burkina rows and 18 and 19 Mali rows.

Two guards fix it (`jump.py`):
1. **A price is never carried between grams, kilograms and tonnes.** Sizes pool only inside a band: under 50 g or ml; up to 200 kg or L; above. A 25 kg sack still prices a kilogram.
2. **Site Q's own rule, read in kilograms**: a use more than 100 times the 90th percentile of the input in the round gets no value. `Quantity` stays as recorded.

| million CFA | all sizes pooled | guard 1 | guards 1 and 2 | ten largest rows, before / after | rows losing a value |
|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 1,353 | 696 | 567 | 57% / 17% | 135 |
| Burkina Faso 2021-22 | 395 | 300 | 300 | 26% / 5% | 15 |
| Mali 2014-15 | 193 | 193 | 188 | 20% / 20% | 210 |
| Mali 2017-18 | 1,109 | 1,036 | 1,036 | 8% / 6% | 183 |
| Mali 2018-19 | 1,843 | 1,595 | 950 | 46% / 8% | 57 |
| Mali 2021-22 | 1,161 | 872 | 622 | 48% / 7% | 39 |
| Niger 2011-12 | 27 | 27 | 27 | 9% / 9% | 0 |
| Niger 2014-15 | 18 | 18 | 18 | 4% / 4% | 254 |
| Niger 2018-19 | 114 | 113 | 113 | 6% / 6% | 7 |
| Niger 2021-22 | 70 | 64 | 64 | 14% / 6% | 6 |

The rows guard 1 costs are mostly seed used in grams (59 of Burkina's 128 in 2018-19; all 208 and 254 in Mali and Niger 2014-15). Carrying a kilogram price down to grams cannot inflate a total, so step 2 should block only the way up (gram to kilogram, kilogram to tonne). I have not run that variant.

The trial could not see this: it scored purchases, not uses, and it reported its step B "as accurate as A".

### Other rules, as I read the design

- An own price more than 10 times off the local median is not used: Burkina Faso 254 and 96 rows, Mali 78, 42, 295, 158, Niger 40, 8. Where there is no local median to check it (Burkina Faso 10 and 34, Mali 9 and 8, Niger 28 and 27) it is used, and noted.
- A purchase more than 10 times off its country median (cells of 5 or more) does not price others, as in the trial: 255 and 80, 146, 196, 255 and 157, 64 and 12 purchases. It hardly matters: 88%, 80% and 98% of local medians are identical without this rule.
- A purchase or a use that Site Q flags neither prices nor is valued (ruling R11's precedent). Purchases: 1 and 2 in Burkina Faso, 4 in Mali 2017-18, 3 and 1 in Niger.
- Suspect or estimated payments and coupon purchases never price anything. None is served in the three countries today.

### First check against the trial

Each Burkina Faso purchase priced from the other households, by the same-unit ladder (`agree.py`); median absolute log error, against the trial's column A without its price screen, which is the like comparison:

| | urea | NPK | herbicide | pesticide | manure | cowpea seed |
|---|---|---|---|---|---|---|
| 2018-19, here / trial | .077 / .079 | .090 / .092 | .129 / .128 | .226 / .231 | .511 / .493 | .288 / .293 |
| 2021-22, here / trial | .125 / .129 | .118 / .119 | .153 / .156 | .336 / .340 | .405 / .416 | .182 / .207 |

Worse here: groundnut seed 2021-22 (.336 / .304), cotton seed 2021-22 (.616 / .589), fungicide 2018-19 (.307 / .295). Better: maize seed 2018-19 (.636 / .675).
Not the trial's design (it hides a fifth of the households at a time), so small differences are expected. The full repeat, through the public call, is step 2.

## §5 The internal lookup

Two plain functions behind one object. Neither knows about Metrology.

```python
price_step(request, evidence) -> Price, Price_source, Price_level, Price_households, Price_note
size_step(request, evidence)  -> size, dimension, size_source, size_links, size_note
```

- `request`: one row per row to price, with `country, t, v, District, Region, i, input, j, grade, u`. The answer has the same rows in the same order.
- `evidence`: the `complete` rows of the purchase view, after the screens and after `holdout=` has removed the named households.
- Default `price_step`: the median of at least 3 OTHER households in the same unit, at cluster, `District` keyed with `Region`, region, country. Default `size_step`: the size the label states (`_food_iu.explicit_unit`).

Kept outside the replaceable part, so they hold under any method: the household's own purchase, the 10-times check, the crop-sale step, the two guards, and the counting.

**Reused, not copied:** `transformations._purchase_gap_rung` (own household left out, 3 others, `PURCHASE_GAP_QUALIFIED_GEO`) if it can take a different item key without a hash cost (not measured), otherwise its rule with a test that the two agree; `PURCHASE_GAP_DONOR_CLASSES`; `Country._valuation_geo`; `crop_valuation.Holdout`, `settle_derivations`, `valuation_inputs`.
**Missing:** `quantity_audit.implausible_quantities` refuses `plot_inputs.Quantity_purchased`. That screen reports, but gives no row mask. I would add a small public one beside it.

## §6 How a Metrology fit plugs in

`crop_expenditures(metrology=fit)` puts an adapter in the place of either step. The adapter turns `request` into the contract's `UNIT_KEY` and calls `fit.conversions(targets)`: `good` = the input, or `Seed: <crop>`; `form` = `grade`; `stage` = `farm_input`; `market` = the place the fit used; `u` as recorded. It reads `native_price` for the price step, or `price_equivalent` for the size step.

**One small real fit** (`fit.py`): Burkina Faso urea, from the purchase view as it stands.

| | 2018-19 | 2021-22 |
|---|---|---|
| purchases = households | 1,832 | 996 |
| units | 1,802 in Kg | 574 in 50 kg sacks, 336 Kg, 54 in 25 kg sacks, 32 other |
| fit_id, by cluster / district / region / country | `2aa9a4ec` / `d94b5da4` / `2c027d45` / `cf46fedd` | `8b1e9450` / `8b236d46` / `b43bd883` / `79140bef` |
| use rows priced, fit / local medians | 2,004 / 2,004 of 2,011 | 1,070 / 1,070 of 1,077 |
| fit price over local median, 5% / 50% / 95% | 0.76 / 1.00 / 1.48 | 0.79 / 0.99 / 1.19 |

For example, a 50 kg sack in cluster 104, 2021-22: the fit says 19,709 CFA from 15 purchases in the region; the local median is 20,000 CFA from 14 other households.

- **No disguise is needed.** The fit is stored under its own role, `('crop_expenditures', 'purchase')`, through the shared solver and the public `Metrology.from_tables`, exactly as `capeau_dercon_sales` does for crop sales. Its prices equal those from the trial's food costume at every place level. `docs/api/metrology.md` already says "Use separate roles for harvests, sales and input purchases".
- **What Metrology would still need** is a public `capeau_dercon_purchases(view)`, about the size of `_fit_sales.py`. That belongs with GH #2210, not here.
- **A size must be refused in two ways.** For manure, 2018-19, `Charrette` comes out at 60 kg from 105 purchases with `factor_anchor_n` = 1: refused by a floor on that count. But for urea `Charrette` comes out at 1.5 kg with 33 anchors and only 7 purchases. So the floor must be on both `factor_anchor_n` and `factor_n`, and I would refuse a fitted size below 10 purchases or 10 anchors. That number is my choice, not a finding.
- **The fit counts reports, not households, and includes the asking household.** `price_n` cannot fill `Price_households`, which stays NA; a fitted price has to be labelled as such.
- **`holdout=` cannot un-train a fit.** With both given, the adapter compares the withheld households with the fit's own reports and refuses if any was used. A fit made without them is accepted.
- **Places.** Today each place level is one fit, so `metrology=` also accepts a list, narrowest first. PR #2312 (read at `360bfbf78`) leaves the contract file unchanged and pools national to village prices in one fit; one fit is then enough, and nothing here changes.

## §7 What `plot_inputs` does not carry

1. **Niger 2011-12 and 2014-15 record what was paid, and `plot_inputs` does not serve it** (source files, `unserved.py`). 2011-12: `as02cq08b`, "valeur totale des intrants achetés, y compris les paiements en nature": 2,666 lines with a payment and a quantity, plus 661 in the dry season; no unit was asked. 2014-15: `AS02CQ08C`, 2,854 lines, **with** the unit in `AS02CQ08B`, equal to the use unit on 2,714. Urea comes to 300 CFA per kg in 2014-15, a plausible price.
2. **Mali 2014-15 records pesticide purchases** (684 with a payment, one line for all products); not served.
3. How many source lines stand behind a purchase. In Mali 2017-18, 193 served rows add up 389 lines, all `Other inorganic` (`raw_checks.py`). They are not single purchases, and nothing marks them.
4. Whether seed was received free, in Mali 2017-18: the survey did not ask.

## §8 Names that clash

| name | today | plan |
|---|---|---|
| `metrology=` | food tables only, and only with `units='iu'`, where it converts quantities and never prices | allowed here without `units`; the guide must say the word covers both |
| `metrology=` on `Feature` | refused: "Pass provider= when constructing Feature" | `provider=` hands the whole query to the fit's `bind()`, which knows food tables only. Allow `metrology=` for this table |
| `holdout=` | `crop_disposition` only, requires `valuation=`, and its messages name that table | same object; the messages take the table's name |
| `valuation=`, `basis=` | food and `crop_disposition` | refused here: values are the default |
| `Expenditure`, `Quantity`, `Price` | `food_acquired` columns | same meaning, so kept |
| `view=` | unused in the library (checked) | new |
| `crop` / `j` | `crop` in most `plot_inputs`, `j` in `Feature` | `j` |

## §9 What it costs in cache hashes

Measured in a scratch checkout, one edit at a time, over 484 country tables, 2,071 wave tables and 48 build fingerprints (`hash_cost.py`):

| edit | hashes moved |
|---|---|
| `data_info.yml`: the index and column entries | 0 |
| new module `crop_expenditures.py` | 0 |
| `country.py`: branch in `Country.__getattr__` | 0 |
| `country.py`: `_check_table_kwargs` | 0 |
| `currency.py`: monetary columns | 0 |
| `derivations.yml`: a framework entry | 0 |
| `country.py` `__dir__` and `feature._DERIVED_SOURCE`: listing the table | 0 |
| **`country.py`: `Country.data_scheme`** | **484, 2,053 and 48: everything** |
| control: one no-op statement in `df_data_grabber` | 484, 2,053 and 48: everything |

(18 wave tables have no hash in any arm.)

So the table is **not** added to `Country.data_scheme`, where the derived food tables are listed. It is listed in `dir()`, `Feature`, and the catalogue instead, for the supported countries only (`_DERIVED_SOURCE` alone would list every country with `plot_inputs`). It can join `data_scheme` at the next planned rebuild of everything.

## §10 Definitions and invariants this rests on

- Derived tables are never registered in a country's `data_scheme.yml` (`STANDING.md` §4).
- Three OTHER households, own household left out, `District` keyed with `Region`: `transformations.py`, GH #2147 rulings.
- A flagged quantity is left blank and counted, never clipped: ruling R11, `quantity_audit.py`.
- `Unknown` and catch-all units price nothing: `crop_valuation._catch_all_units`, `quantity_audit._usable_units`.
- `Value_purchased` is "not a price": divide only where payment and quantity are one purchase (`data_info.yml`, Columns, `plot_inputs`).
- `attrs` records die at `Feature`'s concat unless they are in `feature._ATTRS_CARRIERS`.

## §11 Questions for the maintainer

1. **May `Charrettée` and `Charrette` price each other in Burkina Faso 2018-19, and Niger's `Charrette Bovine` and `Charrette bovine`?** For pricing only; `u` stays as recorded. It is the same code 5 in Burkina's file, and a difference of capitals in Niger. It would price 3,821 and 1,680 more rows and raise the value of manure and compost from 11 to 95 million CFA and from 2 to 25 million. Burkina's manure prices would rest on 105 cart purchases. *I recommend yes.*
2. **May I add the two guards of §4** (no price carried between grams, kilograms and tonnes; no value for a use 100 times the usual)? They take Burkina Faso 2018-19 from 1,353 to 567 million CFA by blanking 135 rows of 18,957. *I recommend yes; without them the totals are not usable.*
3. **Should `plot_inputs` serve the Niger 2011-12 and 2014-15 payments first?** Without them those rounds have no payments, and values for seed only. It is a separate change to Niger's wave scripts, and rebuilds Niger. *I recommend yes for 2014-15 now. 2011-12 has no unit for the purchase, so I would serve its payments and price nothing from them.* Mali's 2014-15 pesticide purchases could follow the same way.
4. **Mali 2017-18 seed: may the payment be divided by the quantity used, for the household itself only?** 2,789 rows. The design allows it "if nothing was received free", and here the survey never asked. The result is often 1.5 to 2.5 times the price of the crop sold (groundnut 500 against 200 CFA per kg, millet 250 against 125), and far below it for cotton (31 against 429). *I recommend yes, with its own label.*
5. **Should inputs and crops named "other" be priced only from the household's own purchase?** `Other inorganic`, `Autre tubercule` and the like mix products, so another household's price may be for something else. (The worst case, one row worth 220 million CFA, is already removed by question 2.) It would blank 972 and 290 rows in Burkina Faso, 72 to 1,922 in Mali and up to 488 in Niger. *I recommend yes, except Mali's `DAP et autres engrais inorganiques`, which I would look at first.*

For Sue rather than the maintainer: the names `view='purchases'`, `grade`, `Price_note`; and leaving out inputs reported only on plots (§3).

## §12 What I could not check

- Whether a `Charrettée` and a `Charrette` are physically the same load. No document says.
- Whether an own price with no local median is right.
- The state of the crop sold. The prototype pools all sales of a crop, while `crop_valuation` separates dry from fresh. Step 2 must use the sales a seed can be compared with.
- The large rows left after the two guards, one by one.
- The branch `sweep/ehcvm-payments-20261223` (`f5391bec7`) changes notes and registry text for these three countries, no served row; I read its diff and did not rebuild on it.
- Metrology on anything but urea and manure.

## §13 Step 2, after the go

Module, registry entries, docs page, `data_info.yml` entries; tests with mutants (own household left out, 3 others, `District` keyed with `Region`, the 10-times check, both guards, `pair`, totals never added to plots, thin sizes refused, holdout refused against a fit that used the household); then the hidden-purchase test through the public call in all three countries, with Burkina Faso scored on the trial's own folds against its column A.

## §14 Draft PR body

> Adds `crop_expenditures`: what a household paid for crop inputs, and what the inputs it used were worth, bought or not. Calculated when asked for; `plot_inputs` and every cached table stay as they are.
>
> - Burkina Faso, Mali and Niger. Payments and values in columns of their own; each value says where its price came from and how many other households stand behind it.
> - `view='purchases'` gives one row per recorded purchase, the evidence for the prices, in the form Metrology fits.
> - `metrology=` replaces the local medians or the unit sizes with a fit. `holdout=` hides households, to score any method on the same payments.
>
> [scores, counts by step and hash cost to be filled at step 2]
>
> Addresses #2395
