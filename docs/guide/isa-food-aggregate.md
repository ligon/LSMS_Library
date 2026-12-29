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

The underlying [label contract](label-selection.md) distinguishes a missing
column from an unmatched label and an ambiguous one. A singleton can have
the same name under both views. The exact crosswalk lives in each country's
`_/categorical_mapping.org`, table `harmonize_food`.

## What the names cover

The first two counts below refer to distinct names observed in
`food_acquired()`, including sources without a bill. A harvest match counts
a literal name in both Preferred acquisitions and `crop_production()`.
The numerator counts those names left unchanged by grouping. The counts
are specific to the panels and rounds examined for GH #2654.

| Country | Preferred | Aggregate | Harvest matches retained |
|---|---:|---:|---:|
| Burkina Faso | 175 | 172 | 24/24 |
| Ethiopia | 76 | 73 | 50/50 |
| Malawi | 157 | 66 | 11/25 |
| Mali | 185 | 177 | 41/41 |
| Niger | 227 | 203 | 27/27 |
| Nigeria | 121 | 106 | 29/40 |
| Tanzania | 83 | 73 | 21/21 |
| Uganda | 131 | 89 | 16/22 |

Malawi, Nigeria and Uganda have existing groupings with different aims.
Check their members before making cross-country comparisons. Nigeria's
`labels='Demand'` keeps the separate fish and okra forms and names the
pepper group more broadly. Its contract is unchanged. Uganda's Rice
includes a flour answer. Malawi's Irish Potato includes crisps, and
Maize Madeya & Grain includes both grain and flour.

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
dictionary and card stop at 165. Blank Original cells supply a crosswalk
for already served names without adding a new raw key.

In English, Tanzania reuses Goat, Wheat (flour), Maize (cobs),
Macaroni/Spaghetti, Butter, etc., Soda and Poultry from existing panels.
Keep Tanzania's Maize (grain), Cassava Fresh and Rice (paddy) for harvest
joins. Rice (husked) has a separate meaning. Cassava Dry/Flour does not
distinguish pieces from flour. Ethiopia uses Pasta and Cooking Oil and
keeps Kocho, Bula and Injera separate. The first Ethiopian card's joint
Kocho/Bula answer already resolves to Kocho in the Preferred view.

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
estimable comparisons below concern siblings. The table shows the largest
ratio from each procedure. A dash indicates no jointly estimated pair.

| J1 | Family | Pooled | Other references | 2020–21 | Grouping |
|---|---|---:|---:|---:|---|
| 110 | Buns, cakes and biscuits | — | 0.834 | 1.228 | Together |
| 401 | Pulses | — | 2.125 | 0.556 | Separate |
| 601 | Fresh vegetables | 2.028 | 2.443 | 1.870 | Separate |
| 602 | Leafy greens | 0.880 | 1.963 | 1.007 | Together |
| 702 | Citrus | 0.637 | 0.226 | 0.717 | Together |
| 703 | Other fruits | — | 3.218 | 2.333 | Separate |
| 804 | Poultry | — | — | — | Together on card evidence |
| 808 | Fresh fish | — | 1.941 | 2.397 | Separate |

The primary analysis starts with a pooled fine fit and then tries unresolved
subsets with the dense references in
[ghana_gate.py](../../SkunkWorks/aggregation/ghana_gate.py). For Tanzania,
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

### Other questionnaire families

Ethiopia's early question 18 asks for Meat. Later cards split beef,
goat and mutton, camel meat, poultry and fish. The Meat group takes the
first three lines. Only the beef and goat/mutton pair is jointly estimated
among the six possible pairs, at 0.370 pooled and 3.287 in 2018–19.
Including poultry fails the pooled test at 4.427. The 2015–16 column has
56 nonblank rows but two Greens spellings resolve to the same Preferred
name, leaving 55 foods.

Burkina Faso's three families rely on wording alone. They reconcile the
case variants of Piment, smoked fish lines, and sweetened and unsweetened
condensed milk. All three comparisons lack joint estimates. Mali has two
tested families out of six. Imported rice clears the pooled test at 0.906
but reaches 1.081 in a nested training sample. Numbered local leaves
clear at 0.809 and reach 1.141 for 2018–19 alone. In Niger, only the three
prepared cereal-and-leaf dishes have jointly estimated comparisons among
19 families. Their maximum ratio is 0.237. Most other families reconcile
different words, punctuation, or examples on successive cards.

The retained reference groupings have exceptions under this pooled design.
Nigeria's Fish, Okra, Rice and Gari fail. Uganda has five groups and Malawi
23 groups with at least one failure. Do not read the existence of a column
as evidence that every pair was tested or that grouping improves precision.
