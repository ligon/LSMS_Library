# Reviewing reported community prices

Use `suspect_community_prices` to see which reports merit a closer look.
It reads the survey files on request. Calling it needs access to the
original files even if `community_prices()` is cached. It changes no
reported answer, warning rule, price or valuation.

```python
from lsms_library.diagnostics import suspect_community_prices

quotes = suspect_community_prices("Ethiopia", "2021-22", screen="source")
linked = suspect_community_prices("Ethiopia", "2021-22", screen="linked")

print(len(quotes))  # individual quotes
cells = linked.drop_duplicates(["country", "t", "cluster", "j"])
print(cells["reason"].value_counts())  # market-food cells
```

Keep the returned rows private. The source and cluster keys let you check
a report locally. Share aggregate counts only.

## Choose the comparison

| Screen | Surveys | What is compared |
|---|---|---|
| `source` (#2632) | Ethiopia 2018-19 and 2021-22 | Each available kg reading for a survey item code |
| `linked` (#2652) | Ethiopia 2021-22, Malawi 2019-20 and Tanzania 2020-21 | Each linked cluster's median per kg for a reviewed food |

Both screens require a positive payment and amount. Within the requested
wave, each other market contributes one median. The entire target market
is left out. At least ten other markets must remain. An empty result
means that no eligible comparison met the rule. It does not certify the
rest of the data.

**Source.** Use the section 10B enumeration area (EA) as the market.
Build the reference from all eligible kg reports, including small amounts.
Flag an individual reading with `large_kg_low_rate` if the reported
amount is at least 100, the payment differs from 1 and the rate is at
most 1% of the peer median. The payment restriction sets aside a possible
transposition. The comparison includes products outside the public food
table. A match on the harmonized label alone can mix item codes.

**Linked.** Keep only the foods listed below and the stated kg and gram
units. Require both `Region` and `Rural` on the same wave's
`cluster_features()` row. In Tanzania, follow `community_cluster_xwalk()`
from the interview key to the household cluster only for
`match == "cluster"`. This includes matches resolved by the crosswalk's
date rule. A region alone never counts. Take the median within each
variety first, then across varieties in the cluster. Each cluster gets one
vote even when several interviews link to it. Compare with all eligible
clusters for that food in the same wave. The geography fields determine
eligibility and do not define separate pools.

`low_cell_rate` means at most 1% of the peer median. `high_cell_rate` means
at least 100 times that median. Every contributing reading of a flagged
cell is returned. Its own rate can differ from the cell rate. This
reproduces the full screen for these three survey rounds, including
overlaps with earlier reports. The 26 additional cases in #2652 exclude
those overlaps. The four-survey denominator in that report also includes
Nigeria, which this diagnostic does not cover.

## Read the original basis

The result is a DataFrame with ordinary columns. The key for checking
a quote starts with `country`, `t` (wave), `source_file` (relative to the
wave's `Data/`), `v`, `item_code` and `unit_code`. Keep repeated readings.
Use `cluster` for the linked comparison and `v` for the source market.

| Survey | File and source keys | Availability and stated mass | Amount and bill |
|---|---|---|---|
| Ethiopia | `sect10b_com_w4.dta` or `sect10b_com_w5.dta`, `ea_id`, `cs10bq02` | `cs10bq00 == 1`, `cs10bq03` 1 kg or 2 g | `cs10bq04`, `cs10bq05` |
| Malawi | `Cross_Sectional/com_ck.dta` or `Panel/com_ck_19.dta`, `ea_id`, `com_ck00a` | `cka == 1`, `ckd` 1 kg or 18 g | `ckc` as numeric text, `ckb` |
| Tanzania | `cm_sec_f_id.dta`, `interview__key`, `item_id` | Positive village quote, `cm_f061` 1 kg or 2 g | `cm_f062`, `cm_f063` |

Malawi's cross-section `v` has the same `cs-19-` prefix as the sample.
Panel EAs stay bare. Missing or nonnumeric counts supply no mass.
Tanzania keeps the item code as `variety`. Only the village bill enters
the check. Tanzania's served `Price` already equals bill divided by
amount. Ethiopia and Malawi serve the bill beside `Quantity` and
`NumberOfUnits`, respectively.

- `j` gives the item label and `u` the unit. Ethiopia uses the stripped
  source label where the community table has no preferred spelling.
- `reported_amount` keeps the original field, including Malawi's text.
  `amount` is numeric. `payment` is the bill in local currency.
  `mass_kg` is the stated kg amount or the stated grams divided by 1,000.
  `rate_per_kg` is payment divided by that mass.
- `comparison_rate` is the individual rate for the source screen and the
  cell rate for the linked screen. `peer_count` counts other markets.
  `ratio` is `comparison_rate / peer_median`. `screen` and `reason`
  identify the test that selected the row.

## Reproduce the checks

With authorized source access, the following compares two hypotheses
for the Ethiopian kg candidates without editing the frame.

```python
for wave in ("2018-19", "2021-22"):
    q = suspect_community_prices("Ethiopia", wave, screen="source")
    if_grams_kg = q["amount"] / 1000
    if_grams_rate = q["payment"] / if_grams_kg
    agreement = (if_grams_rate / q["peer_median"]).between(0.5, 2)
    print(wave, len(q), q["v"].nunique(), q["item_code"].nunique(), agreement.sum())
```

For the high gram reports in #2652, keep the payment and number fixed
and ask how the rate would compare if the number denoted kg. Count each
cell once. Check for multiple contributors before attributing the cell's
result to one reading.

```python
for country, wave in [("Ethiopia", "2021-22"), ("Malawi", "2019-20"),
                      ("Tanzania", "2020-21")]:
    hits = suspect_community_prices(country, wave, screen="linked")
    key = ["country", "t", "cluster", "j"]
    single = hits.loc[~hits.duplicated(key, keep=False)]
    grams = single.loc[single["u"].eq("Gram") & single["ratio"].ge(100)]
    agreement = (grams["ratio"] / 1000).between(0.5, 2)
    print(country, len(hits.drop_duplicates(key)), len(grams), agreement.sum())
```

### Checkpoints for the reviewed releases

| Ethiopian wave | Positive kg readings | Flagged | EAs | Items | Within a factor of two if grams |
|---|---:|---:|---:|---:|---:|
| 2018-19 | 7,781 | 438 | 33 | 36 | 420 |
| 2021-22 | 7,480 | 88 | 16 | 25 | 79 |

One flagged reading in 2018-19 falls outside the public food subset.
The linked comparison uses a different denominator and a different
grain. Each flagged cell in these releases has one contributing reading.

| Linked comparison | Cells | Flagged | High gram rates | Within a factor of two if kg |
|---|---:|---:|---:|---:|
| Ethiopia 2021-22 | 4,823 | 67 | 2 | 1 |
| Malawi 2019-20 | 3,638 | 16 | 6 | 5 |
| Tanzania 2020-21 | 4,381 | 18 | 8 | 6 |

Of these 101 flags, 63 also meet the Ethiopian source screen, four
match #2634 in Malawi and eight match #2633 in Tanzania, including
three from its secondary group. This leaves 26 additional cases.

Neither exercise establishes a unit error. A separate household check
takes the median of `Expenditure / mass_kg` on purchased `food_acquired()`
rows with positive payment and quantity in the same wave, cluster and
food. A household purchase is unnecessary for either screen. This
comparison can share inputs with a price estimate and is evidence for
source review only.

The household unit definition matters. For Malawi's six high gram
cells, purchases in `Kg`, `Kilogramme` or `Gram` give one local median.
Including purchases in packages whose labels explicitly state a mass
gives four. All four agree with market peers within a factor of two.
The hypothetical kg rate agrees with both references in two cases,
up from one under the narrower definition. This reproduces the Malawi
household counts in #2652 without changing market eligibility, treating
volumes as masses or estimating package weights.

### Foods in the linked comparison

- **Ethiopia** — Salt, Onion, Sugar, Potato, Coffee, Maize, Teff, Wheat,
  Horsebeans, Tomato, Lentils, Banana, Field Pea, Sorghum, Chick Pea, Barley.
- **Malawi** — Sugar, Tea, Rice, Salt, Beef, Maize Ufa Mgaiwa (Normal Flour),
  Bread, Maize Grain (Not As Ufa), Chicken.
- **Tanzania** — Salt, Rice (husked), Sugar, Tea (dry), Maize (flour), Beef,
  Irish Potatoes, Maize (grain), Groundnuts, Ripe Bananas, Bread,
  Plantains, Goat Meat, Sweet Potatoes.
