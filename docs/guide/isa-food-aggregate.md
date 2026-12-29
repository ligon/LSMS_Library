# Aggregate food labels in the eight ISA panels

Use `labels='Aggregate'` to ask for the country grouping. Read the same table
without that argument to retain the Preferred food names. Grouping changes
the product identifier and combines expenditures at the resulting keys.
It preserves the underlying answers and their measurement periods.

```python
import lsms_library as ll

panels = [
    'Burkina_Faso', 'Ethiopia', 'Malawi', 'Mali',
    'Niger', 'Nigeria', 'Tanzania', 'Uganda',
]
food = ll.Feature('food_expenditures')(panels, labels='Aggregate')
assert not food.attrs.get('labels_unavailable')
assert not food.attrs.get('labels_unmatched')
assert set(food.index.get_level_values('country')) == set(panels)
```

On the cards studied for GH #2654, this call returned 3,389,422 rows.
The strict checks covered both acquisitions and purchased expenditures.
The underlying [label contract](label-selection.md) distinguishes a missing
column from an unmatched label and an ambiguous one. A singleton can have
the same name under both views. To reconstruct the crosswalk, take the
Preferred Label and Aggregate Label columns from `harmonize_food` in each
country's `_/categorical_mapping.org`. For Burkina Faso and Niger, append
the same two columns from `food_label_supplement` in that file.

## What the names cover

The first two counts below refer to distinct names observed in
`food_acquired()`, including sources without a bill. A harvest match counts
a literal name in both Preferred acquisitions and `crop_production()`.
The numerator counts those names left unchanged by grouping. The counts
are specific to the panels and rounds examined for GH #2654.

| Country | Preferred | Aggregate | Harvest matches retained |
|---|---:|---:|---:|
| Burkina Faso | 175 | 175 | 24/24 |
| Ethiopia | 76 | 73 | 50/50 |
| Malawi | 157 | 66 | 11/25 |
| Mali | 185 | 177 | 41/41 |
| Niger | 227 | 203 | 27/27 |
| Nigeria | 121 | 117 | 40/40 |
| Tanzania | 83 | 73 | 21/21 |
| Uganda | 131 | 89 | 16/22 |

The six new or revised maps preserve every one of their 203 shared
food and crop names. Malawi and Uganda retain their reference groups.
Uganda's Rice includes a flour answer. Malawi's Irish Potato includes
crisps, and Maize Madeya & Grain includes both grain and flour.
Inspect their members before comparing them across countries.

### What happens on the crop tables

The optional label request also applies to `crop_production()` and
`plot_inputs()`. A crop outside the food dictionary keeps its name and
triggers the usual warning. Strict mode raises for that unmatched name.
The harvest matches above cover the **intersection** of food and crop
names only.
For the six new or revised dictionaries, the following counts are
unmatched rows divided by all rows in each crop table.

| Country | Crop production | Plot inputs |
|---|---:|---:|
| Burkina Faso | 29,369 / 56,580 | 152,890 / 161,056 |
| Ethiopia | 10,527 / 98,350 | 84,255 / 185,747 |
| Mali | 0 / 50,752 | 267,103 / 309,780 |
| Niger | 0 / 49,042 | 65,731 / 97,345 |
| Nigeria | 0 / 66,120 | 38,137 / 97,179 |
| Tanzania | 8,341 / 89,177 | 14,560 / 54,823 |

Every crop production name stays unchanged. The plot input tables
also keep their row and distinct name counts. Nine Niger input rows
use Petits pois in Preferred and Petit pois in Aggregate. Their values
stay unchanged. Neither spelling occurs in Niger's harvest table.
The singular matches the harvest name in Burkina Faso and Mali.

### Local harvest names

| Concept | Burkina Faso | Mali | Niger |
|---|---|---|---|
| Maize grain | Maïs and Maïs en grain | Maïs | Maïs en grain |
| Squash | Courge, Courgette | Courge, Courgette | Courge/Courgette |
| Lettuce | Salade | Salade | Salade (laitue) |
| Combined eggplant and squash answer | Aubergine, Courge | Aubergine, Courge | Aubergine, Courge/Courgette |

Use each column's exact spelling for harvest joins. A combined vegetable
answer is distinct from either individual vegetable. Maize ears, flour and
semolina stay separate from grain. The labels Riz local, Riz importé and
Riz local fumé distinguish origin or processing where the card does.
Fresh fish, dried fish, smoked fish and canned fish retain separate names.
The examples within residual groups such as Autres fruits vary by survey.
Niger's ECVMA Farines de manioc line includes attiéké, gari and tapioca.
A flour-only interpretation would be too narrow.

Burkina Faso's literal 11 and 15 and the historic names 11.0 and 15.0
remain separate. Niger's 166 remains opaque because the household
dictionary and card stop at 165. Six names in Burkina Faso and 49 in Niger
come from outside the main food dictionary. Each country's
`food_label_supplement` in `categorical_mapping.org` maps these served
Preferred names to Aggregate when relabelling the output. This keeps
missing crop answers out of the lookup and preserves the original keys.

In English, Tanzania reuses Goat, Wheat (flour), Maize (cobs),
Macaroni/Spaghetti, Butter, etc., Soda and Poultry from existing panels.
Keep Tanzania's Maize (grain), Cassava Fresh and Rice (paddy) for harvest
joins. Rice (husked) has a separate meaning. Cassava Dry/Flour does not
distinguish pieces from flour. Ethiopia uses Pasta and Cooking Oil and
keeps Kocho, Bula and Injera separate. The first Ethiopian card's joint
Kocho/Bula answer already resolves to Kocho in the Preferred view.

The English names below identify terms to compare in the delivered
acquisition records. A dash means there is no separate name for this
entry. Check the local question and any qualifiers before pooling.

| Concept | Ethiopia | Malawi | Nigeria | Tanzania | Uganda |
|---|---|---|---|---|---|
| Maize grain | Maize | Maize, Whole | Maize | Maize (grain) | Maize |
| Maize flour | — | See separate forms | Maize flour | Maize (flour) | Maize (flour) |
| Cassava root | Cassava | Cassava Tubers | Cassava--roots | Cassava Fresh | Cassava |
| Pasta | Pasta | Pasta | — | Macaroni/Spaghetti | Macaroni/Spaghetti |
| Onion | Onion | Onion | Onions | Onions | Onions |
| Tomato | Tomato | Tomato | Tomatoes | Tomatoes | Tomatoes |
| Fresh fish | — | Fresh Fish | Fish--fresh | Fish (fresh) | Fish (fresh) |
| Dried fish | — | Sun Dried Fish | Fish--dried | Fish (dried) | Fish (dried) |

Nigeria's shelled and unshelled maize forms, Malawi's premium fish
and Tanzania's named fresh fish remain distinct from the entries above.
Ethiopia's Fish has no fresh or dried qualifier. In the West African
panels, compare Burkina Faso's two condensed milk lines with the single
Lait concentré in Mali and Niger. Burkina Faso also distinguishes Autre
poisson fumé from Poisson fumé.

## How to read a spread test

The study fits fine foods jointly in each country on pooled **training**
households. The reported ratio divides the range of loadings by 1.348
times their smallest positive bootstrap standard error. All loadings for
one ratio come from the same fit. A ratio below one clears the test.
The method cannot test a pair without estimates for both members.
Source-documented families can include such pairs if processing agrees
and every estimable pooled comparison clears the test. A comparison in
one wave is a sensitivity check.

### Tanzania's two 2020–21 questionnaires

J1 reports a bundle where J1A reports separate items. No household answers
both forms. Parent–child pairs therefore have zero joint support. The
estimable comparisons below concern siblings. The J1 column gives the
questionnaire number. The J1A column gives the 23 new row codes in
`harmonize_food`
(GH #1972). Each figure is the largest ratio from the indicated
procedure. A dash indicates no jointly estimated pair.

| J1 | J1A | Family | Pooled | Other references | 2020–21 | Grouping |
|---|---|---|---:|---:|---:|---|
| 110 | 82–83 | Buns, cakes and biscuits | — | 0.834 | 1.228 | Together |
| 401 | 61–63 | Pulses | — | 2.125 | 0.556 | Separate |
| 601 | 64–66 | Fresh vegetables | 2.028 | 2.443 | 1.870 | Separate |
| 602 | 67–69 | Leafy greens | 0.880 | 1.963 | 1.007 | Together |
| 702 | 70–72 | Citrus | 0.637 | 0.226 | 0.717 | Together |
| 703 | 73–75 | Other fruits | — | 3.218 | 2.333 | Separate |
| 804 | 76–77 | Poultry | — | — | — | Together on card evidence |
| 808 | 78–81 | Fresh fish | — | 1.941 | 2.397 | Separate |

The primary analysis starts with a pooled fine fit and then tries unresolved
subsets with the dense references in
[ghana_gate.py](https://github.com/ligon/LSMS_Library/blob/60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee/SkunkWorks/aggregation/ghana_gate.py).
For Tanzania,
the alternative uses the same pooled training sample and begins with Salt.
For each candidate subset, order other foods by decreasing positive purchase
count with complete controls, then by food name. Exclude the entire family.
Take the first eight whose overlaps reach 30 with every target, Salt and
every earlier reference. If the targets themselves lack 30 joint purchases
per pair, or eight references cannot be found, leave the comparison untested.
Use this procedure to fill gaps in the primary pooled evidence. A primary
estimate takes precedence where both exist. Leafy greens illustrates
sensitivity to that choice. The two poultry siblings never co-occurred in
training. Two citrus sibling pairs had only 11 and 8 joint purchases.

In the nested training sample, the primary procedure returned no
joint estimate for any of the eight families. The alternative still
rejected 401, 601, 602 and 808. For 703 only one comparison remained
estimable, with a ratio of 0.209. The original pooled failure still
governs that family.

### Other questionnaire families

Ethiopia's early question 18 asks for Meat. Later cards split beef,
goat and mutton, camel meat, poultry and fish. The Meat group includes
beef, the joint goat and mutton answer, and camel meat. Only the beef
and goat/mutton pair is jointly estimated
among the six possible pairs, at 0.370 pooled and 3.287 in 2018–19.
Including poultry fails the pooled test at 4.427. The 2015–16 column has
56 nonblank rows but two Greens spellings resolve to the same Preferred
name, leaving 55 foods.

Mali has two tested families out of six. Imported rice clears the pooled
test at 0.906 but reaches 1.081 in a nested training sample. Numbered
local leaves clear at 0.809 and reach 1.141 for 2018–19 alone. In Niger,
only the three prepared cereal-and-leaf dishes have jointly estimated
comparisons among 19 families. Their maximum ratio is 0.237. Most other
families reconcile wording, punctuation or examples on successive cards.

### Burkina Faso uses seven one-to-one names

| Preferred | Aggregate |
|---|---|
| Attiéke | Attiéké |
| Autres feuilles | Autres légumes en feuilles |
| Caramel, bonbons, confiseries | Confiserie |
| Oeufs | Œufs |
| Petit mil | Mil |
| Viande de boeuf | Viande de bœuf |
| arachide | Arachide |

Every other name stays as written. The two case variants of Piment,
the two smoked fish lines and the sweetened and unsweetened condensed
milk lines stay separate. Those three pairs had 0, 3 and 11 joint
purchases with controls respectively. None could be tested. Merging
all three would have lost one scored observation at the one-good
threshold and 17 net at the default, and raised mean conditional
variance by 8.65%. Prediction error fell slightly in that trial, from
0.27279 to 0.27115. The seven one-to-one changes preserve both score
masks and all 24 harvest matches.

### Nigeria keeps Demand unchanged

The earlier Aggregate groups Fish, Okra, Rice and Gari failed at 3.722,
2.187, 1.373 and 1.010. Groundnuts cleared on an estimable subset at
0.859 and failed in 2018Q3 at 1.794. The revised column separates those
foods by form or variety and keeps the distinct maize, melon, root and
leaf names needed for harvest matches. It groups Goat with Mutton at
0.724 and Bottled water with Sachet water at 0.986. Water is sensitive
to the training sample (1.733) and to the quarter (up to 2.979).
Aliases for shelled maize, pepper, cowpea and Semovita have no joint
test. In particular, the inherited Fresh Pepper group contains an
unspecified Pepper answer. Demand names that group more broadly.

Of 127 Preferred names on numeric codes below 1000, the revised column
gives 125 names, the earlier Aggregate gave 115 and Demand gives 119.
These counts include items outside the acquisition records. The same
Aggregate map also supplies Nigeria's legacy `food_quantities.py` and
`unitvalues.py` scripts.

### How much of each grouping could be tested?

Count families with two or more distinct Preferred names in the whole
dictionary. A partial pass leaves one or more pairs untested. A failure
means that at least one eligible joint comparison rejected the group.
The last two rows describe the two unchanged reference maps.

| Country | All pairs tested and passed | Partial pass | No pair tested | Failed | Untested pairs / all |
|---|---:|---:|---:|---:|---:|
| Burkina Faso | 0 | 0 | 0 | 0 | 0/0 |
| Ethiopia | 0 | 1 | 0 | 0 | 5/6 |
| Mali | 1 | 1 | 4 | 0 | 9/11 |
| Niger | 1 | 0 | 18 | 0 | 28/31 |
| Nigeria | 2 | 0 | 4 | 0 | 4/6 |
| Tanzania | 0 | 3 | 1 | 0 | 13/18 |
| Malawi | 4 | 2 | 3 | 23 | 124/224 |
| Uganda | 1 | 0 | 23 | 5 | 150/170 |

## Performance on held-out validation households

The comparison uses `food_expenditures(market='Region', basis='purchased')`,
the delivered survey periods, 15 household roster controls and CFEDemands
0.10.0. The underlying sources are those at `60ea6d4430`. It assigns each
household once by first observed Region and Rural status with seed 20260916,
using 60% for training, 20% for validation and reserving 20% for a separate
test. All waves of a household stay together. The nested check draws 80%
of the training households by stratum with seed 20260917. The fit uses
`min_obs=30`, `min_prop_items=0.1` and `alltm=False`. The fit excludes
tobacco and other nonfood lines and omits Niger’s opaque 166. The
observation threshold applies to pooled support. A low count within one
period and Region alone does not disqualify a food.

Grouping changes which foods the model can estimate. Count a Preferred
name as covered when its group has a fitted loading. This extends coverage
to 2 additional source names in Ethiopia, 5 in Mali, 10 in Niger, 2 in
Nigeria and 10 in Tanzania. Burkina Faso has no change. The two reference
maps add 70 in Malawi and 40 in Uganda, where one name also loses coverage.
Those counts include indirect changes to joint support outside each family.
A covered name still may lack its own fine estimate.

Each arrow runs from Preferred to Aggregate. Counts cover all sampled
household-periods assigned to validation, including those without a score.
The first rule permits a single good. The default requires more than
10% of the fitted goods, so the threshold can change as groups change.
Correlation uses observations scored under both one-good fits. Variance
is the percentage change in mean training `w_var(e, beta, cov='hc0')`
on paired cells after scaling by the squared Salt or Sel loading.
Lower values indicate greater conditional precision. Loading uncertainty
is outside this variance.

| Country | Sample | One good | Default | Default gained / lost | Correlation | Variance |
|---|---:|---:|---:|---:|---:|---:|
| Burkina Faso | 5615 | 5509 → 5509 | 4860 → 4860 | 0 / 0 | 1.0000 | 0.00% |
| Ethiopia | 5175 | 4994 → 4994 | 3828 → 3870 | 43 / 1 | 0.9937 | -0.76% |
| Malawi | 14382 | 14302 → 14310 | 8695 → 10868 | 2173 / 0 | 0.9300 | -4.96% |
| Mali | 5007 | 3205 → 3205 | 2732 → 2737 | 5 / 0 | 0.9983 | -4.50% |
| Niger | 4043 | 3986 → 3987 | 2870 → 2904 | 34 / 0 | 0.9961 | -1.26% |
| Nigeria | 9654 | 9293 → 9293 | 7748 → 7835 | 87 / 0 | 0.9946 | +1.18% |
| Tanzania | 4362 | 4167 → 4168 | 3236 → 3347 | 111 / 0 | 0.9620 | -12.44% |
| Uganda | 4998 | 4836 → 4844 | 3805 → 4049 | 245 / 1 | 0.9239 | -0.06% |

Tanzania uses the largest eligible Salt-positive training market for
centering throughout. Two alternative partitions left a training reference
unscored under the full reference population. A stricter policy that
groups only 702 scores 4171 observations at one good and 3526 at the
default. It loses 126 default scores and gains 416. Its correlation
falls to 0.8374, conditional variance falls 28.94% and prediction error
rises to 0.74128. Mali's 2017–18 sample includes 8390 households with
no food table. That period stays in the denominator.

### Nonfood prediction

For each country, fit a weighted regression of log nonfood outlay on
roster controls, period-by-Region indicators and a food score. In Tanzania
the indicators also distinguish totals with and without rent and durables.
Use the same training rows and compare weighted mean squared
error on the same positive, identifiable validation observations with
a reported Salt or Sel purchase, complete controls and a positive
weight. The prediction target never enters the food fit or the spread
test. The last column compares the two food scores. The controls-only
model provides a benchmark.

| Country | Target | Validation observations | Controls only | Preferred → Aggregate |
|---|---|---:|---:|---:|
| Burkina Faso | Published dnal | 2263 | 0.32521 | 0.27279 → 0.27279 |
| Ethiopia | Published nonfood_cons_ann | 4641 | 0.99348 | 0.94491 → 0.94459 |
| Malawi | rexpnfd or rexpagg less rexp_cat01 | 12231 | 0.57223 | 0.44091 → 0.43598 |
| Mali | Published dnal | 1482 | 0.37982 | 0.33766 → 0.33829 |
| Niger | Published dnali or dnal | 3391 | 0.36840 | 0.31813 → 0.31784 |
| Nigeria | 30-day section, proxy | 4093 | 1.21939 | 1.11325 → 1.11133 |
| Tanzania | expm less foodIN and foodOUT | 1841 | 0.79329 | 0.72246 → 0.72566 |
| Uganda | 30-day section, proxy | 4502 | 0.65019 | 0.57946 → 0.56994 |

A lower prediction error need not accompany wider score coverage.
In Mali and Tanzania the error rises. Nigeria gains default scores
while conditional variance rises. Its earlier Aggregate scored 7882 at
the default, with 148 gains and 14 losses relative to Preferred. Its
variance increased 4.82% and its proxy prediction error was 1.11042.
The revised groups recover the literal harvest joins while retaining
fewer default scores than that earlier grouping.

The 30-day sections in Nigeria and Uganda cover only part of nonfood
spending. The Nigeria proxy excludes Water and Palm Kernel Oil to avoid
overlap with the food basket. Burkina Faso and Mali supply a matched
positive target only for the two EHCVM periods. Tanzania supplies one
for 2014–15, 2019–20 and 2020–21. Compare results within a country.
Nigeria’s later food waves record the last purchase event within 30 days.
EHCVM 2018–19 and 2021–22
each measure seven-day purchased consumption using a compatible unit
price from the last purchase within 30 days. Burkina Faso's EMC sums
four passages, Mali's EACI and Niger's ECVMA each have two. No common
recall or currency conversion is imposed here. The Malawi check uses the
recorded purchase bills without converting to kilograms or imputing
a value for own production.
